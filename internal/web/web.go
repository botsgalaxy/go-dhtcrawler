// Package web is the HTTP frontend: search, browse recent/top torrents,
// stats, and per-torrent detail pages.
package web

import (
	"context"
	"embed"
	"fmt"
	"html/template"
	"log"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/botsgalaxy/go-dhtcrawler/internal/store"
)

//go:embed templates/*.html
var templatesFS embed.FS

const (
	resultsPerPage = 20
	maxPageNav     = 10
)

// Server is the HTTP frontend.
type Server struct {
	st  *store.Store
	tpl map[string]*template.Template
}

// NewServer prepares templates and returns a Server. The Server is
// http.Handler-compatible.
func NewServer(st *store.Store) (*Server, error) {
	srv := &Server{st: st}
	if err := srv.loadTemplates(); err != nil {
		return nil, err
	}
	return srv, nil
}

func (s *Server) loadTemplates() error {
	funcs := template.FuncMap{
		"formatSize": formatSize,
		"formatTime": formatTime,
		"formatN":    formatN,
	}
	// Each page = layout + body; we parse them as named template sets.
	pages := map[string][]string{
		"list": {"templates/layout.html", "templates/list.html"},
		"view": {"templates/layout.html", "templates/view.html"},
	}
	s.tpl = make(map[string]*template.Template)
	for name, files := range pages {
		t := template.New("layout").Funcs(funcs)
		var err error
		t, err = t.ParseFS(templatesFS, files...)
		if err != nil {
			return fmt.Errorf("parse %s: %w", name, err)
		}
		s.tpl[name] = t
	}
	return nil
}

// Handler returns an http.Handler for all routes.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/", s.handleIndex)
	mux.HandleFunc("/search", s.handleSearch)
	mux.HandleFunc("/recent", s.handleRecent)
	mux.HandleFunc("/top", s.handleTop)
	mux.HandleFunc("/stats", s.handleStats)
	mux.HandleFunc("/view/", s.handleView)
	return logging(mux)
}

// Run starts the server, blocks until ctx is cancelled.
func (s *Server) Run(ctx context.Context, addr string) error {
	srv := &http.Server{
		Addr:              addr,
		Handler:           s.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		<-ctx.Done()
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutCtx)
	}()
	log.Printf("http: listening on %s", addr)
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		return err
	}
	return nil
}

// pageData is the shared template payload.
type pageData struct {
	Title      string
	Heading    string
	Query      string
	Results    []store.Torrent
	Torrent    *store.Torrent
	Stats      *store.Stats
	Total      int
	Pagination *pagination
	// HideEmpty suppresses the "no results" empty-state block. Set on
	// pages like /stats that are not result lists.
	HideEmpty bool
}

type pagination struct {
	Page    int
	Prev    int
	Next    int
	HasPrev bool
	HasNext bool
	Pages   []pageLink
}

type pageLink struct {
	P       int
	Num     int
	Current bool
}

func makePagination(page, total, perPage int) *pagination {
	if total <= perPage {
		return nil
	}
	totalPages := (total + perPage - 1) / perPage
	p := &pagination{Page: page}
	p.HasPrev = page > 0
	p.Prev = page - 1
	p.HasNext = page < totalPages-1
	p.Next = page + 1
	start := page - maxPageNav/2
	if start < 0 {
		start = 0
	}
	end := start + maxPageNav
	if end > totalPages {
		end = totalPages
	}
	for i := start; i < end; i++ {
		p.Pages = append(p.Pages, pageLink{P: i, Num: i + 1, Current: i == page})
	}
	return p
}

func (s *Server) render(w http.ResponseWriter, page string, data pageData) {
	t, ok := s.tpl[page]
	if !ok {
		http.Error(w, "template "+page+" not found", 500)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	if err := t.ExecuteTemplate(w, "layout", data); err != nil {
		log.Printf("render %s: %v", page, err)
	}
}

func (s *Server) handleIndex(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" {
		http.NotFound(w, r)
		return
	}
	st, _ := s.st.Stats(r.Context())
	results, _ := s.st.Recent(r.Context(), resultsPerPage)
	s.render(w, "list", pageData{
		Title:   "home",
		Heading: "Most recent torrents",
		Stats:   &st,
		Results: results,
	})
}

func (s *Server) handleSearch(w http.ResponseWriter, r *http.Request) {
	q := strings.TrimSpace(r.URL.Query().Get("q"))
	page, _ := strconv.Atoi(r.URL.Query().Get("p"))
	if page < 0 {
		page = 0
	}
	if q == "" {
		http.Redirect(w, r, "/", http.StatusFound)
		return
	}
	results, total, err := s.st.Search(r.Context(), q, resultsPerPage, page*resultsPerPage)
	if err != nil {
		log.Printf("search error: %v", err)
		http.Error(w, "search error", 500)
		return
	}
	// Convert []SearchResult to []Torrent for the template.
	tors := make([]store.Torrent, len(results))
	for i, r := range results {
		tors[i] = r.Torrent
	}
	s.render(w, "list", pageData{
		Title:      "search " + q,
		Query:      q,
		Results:    tors,
		Total:      total,
		Pagination: makePagination(page, total, resultsPerPage),
	})
}

func (s *Server) handleRecent(w http.ResponseWriter, r *http.Request) {
	results, err := s.st.Recent(r.Context(), 100)
	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	s.render(w, "list", pageData{
		Title:   "recent",
		Heading: "Recent torrents",
		Results: results,
	})
}

func (s *Server) handleTop(w http.ResponseWriter, r *http.Request) {
	results, err := s.st.Top(r.Context(), 100)
	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	s.render(w, "list", pageData{
		Title:   "top",
		Heading: "Most-announced torrents",
		Results: results,
	})
}

func (s *Server) handleStats(w http.ResponseWriter, r *http.Request) {
	st, err := s.st.Stats(r.Context())
	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	s.render(w, "list", pageData{
		Title:     "stats",
		Heading:   "Database statistics",
		Stats:     &st,
		HideEmpty: true,
	})
}

func (s *Server) handleView(w http.ResponseWriter, r *http.Request) {
	infohash := strings.TrimPrefix(r.URL.Path, "/view/")
	infohash = strings.ToLower(strings.TrimSpace(infohash))
	if len(infohash) != 40 {
		http.Error(w, "bad infohash", 400)
		return
	}
	t, err := s.st.GetTorrent(r.Context(), infohash)
	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	s.render(w, "view", pageData{
		Title:   "torrent",
		Torrent: t,
	})
}

// formatSize renders bytes as KB/MB/GB.
func formatSize(n int64) string {
	const k = 1024
	switch {
	case n < k:
		return fmt.Sprintf("%d B", n)
	case n < k*k:
		return fmt.Sprintf("%.1f KB", float64(n)/float64(k))
	case n < k*k*k:
		return fmt.Sprintf("%.1f MB", float64(n)/float64(k*k))
	case n < k*k*k*k:
		return fmt.Sprintf("%.2f GB", float64(n)/float64(k*k*k))
	default:
		return fmt.Sprintf("%.2f TB", float64(n)/float64(k*k*k*k))
	}
}

// formatTime renders a unix timestamp as YYYY-MM-DD HH:MM.
func formatTime(t int64) string {
	return time.Unix(t, 0).Format("2006-01-02 15:04")
}

// formatN renders an integer with thousands separators. Accepts any
// signed integer type so templates can pass int (from store.Search) or
// int64 (from store.Stats) without the caller needing to convert.
func formatN(v any) string {
	var n int64
	switch x := v.(type) {
	case int:
		n = int64(x)
	case int32:
		n = int64(x)
	case int64:
		n = x
	case uint:
		n = int64(x)
	case uint32:
		n = int64(x)
	case uint64:
		n = int64(x)
	default:
		return fmt.Sprintf("%v", v)
	}
	if n < 0 {
		return "-" + formatN(-n)
	}
	s := strconv.FormatInt(n, 10)
	if len(s) <= 3 {
		return s
	}
	out := make([]byte, 0, len(s)+len(s)/3)
	pre := len(s) % 3
	if pre > 0 {
		out = append(out, s[:pre]...)
		if len(s) > pre {
			out = append(out, ',')
		}
	}
	for i := pre; i < len(s); i += 3 {
		out = append(out, s[i:i+3]...)
		if i+3 < len(s) {
			out = append(out, ',')
		}
	}
	return string(out)
}

// logging is a simple access log middleware.
func logging(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, status: 200}
		next.ServeHTTP(rec, r)
		log.Printf("http %s %s %d %s",
			r.Method, r.URL.RequestURI(), rec.status, time.Since(start))
	})
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(code int) {
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}
