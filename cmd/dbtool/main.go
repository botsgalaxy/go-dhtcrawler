// dbtool: inspect an existing dhtcrawler.db to debug search problems.
//
// Usage:
//   go run ./cmd/dbtool -db dhtcrawler.db
//   go run ./cmd/dbtool -db dhtcrawler.db -q "your search term"
package main

import (
	"database/sql"
	"flag"
	"fmt"
	"log"
	"strings"
	"unicode"

	_ "modernc.org/sqlite"
)

func main() {
	dbPath := flag.String("db", "dhtcrawler.db", "path to dhtcrawler db")
	q := flag.String("q", "", "test a search query")
	flag.Parse()

	db, err := sql.Open("sqlite", *dbPath)
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	fmt.Println("=== row counts ===")
	count(db, "torrents")
	count(db, "torrents_fts")
	count(db, "files")
	count(db, "hashes")

	fmt.Println("\n=== sample torrent names (first 15) ===")
	rows, _ := db.Query(`SELECT name FROM torrents LIMIT 15`)
	for rows.Next() {
		var n string
		rows.Scan(&n)
		fmt.Printf("  %s    [%s]\n", n, charClass(n))
	}
	rows.Close()

	fmt.Println("\n=== character class breakdown of all torrent names ===")
	classBreakdown(db)

	fmt.Println("\n=== FTS5 sanity: are FTS rows aligned with torrents? ===")
	var tCnt, fCnt int
	db.QueryRow(`SELECT count(*) FROM torrents`).Scan(&tCnt)
	db.QueryRow(`SELECT count(*) FROM torrents_fts`).Scan(&fCnt)
	fmt.Printf("  torrents=%d  torrents_fts=%d  ", tCnt, fCnt)
	switch {
	case fCnt == 0 && tCnt > 0:
		fmt.Println("❌ FTS EMPTY but torrents present — BUG: FTS not populated.")
	case fCnt == tCnt:
		fmt.Println("✅ aligned 1:1")
	case fCnt > tCnt:
		fmt.Printf("⚠️  FTS has %d duplicate rows (announce-bug: single-file torrents reinsert)\n",
			fCnt-tCnt)
	default:
		fmt.Println("⚠️  FTS has fewer rows than torrents — some torrents not searchable.")
	}

	fmt.Println("\n=== test simple FTS queries ===")
	for _, term := range []string{"a", "the", "1080p", "x264", "mp4", "iso", "linux", "android", "windows"} {
		var n int
		err := db.QueryRow(`SELECT count(*) FROM torrents_fts WHERE torrents_fts MATCH ?`,
			fmt.Sprintf(`"%s"`, term)).Scan(&n)
		if err != nil {
			fmt.Printf("  %-10q error: %v\n", term, err)
			continue
		}
		fmt.Printf("  %-10q matches %d row(s)\n", term, n)
	}

	if *q != "" {
		fmt.Printf("\n=== your search: %q ===\n", *q)
		// Mimic Search() exactly
		fields := strings.Fields(*q)
		parts := []string{}
		for _, f := range fields {
			parts = append(parts, `"`+strings.ReplaceAll(f, `"`, `""`)+`"`)
		}
		ftsQ := strings.Join(parts, " ")
		fmt.Printf("FTS5 query string: %s\n", ftsQ)

		rows, err := db.Query(
			`SELECT t.name FROM torrents_fts f JOIN torrents t ON t.infohash = f.infohash
			 WHERE f.torrents_fts MATCH ? LIMIT 10`, ftsQ)
		if err != nil {
			fmt.Printf("query error: %v\n", err)
			return
		}
		defer rows.Close()
		var n int
		for rows.Next() {
			var name string
			rows.Scan(&name)
			fmt.Printf("  • %s\n", name)
			n++
		}
		fmt.Printf("→ %d results\n", n)

		if n == 0 {
			fmt.Println("\nDIAGNOSIS:")
			fmt.Println("  1. Check 'character class breakdown' above. If ≥50% of your torrents are CJK/Cyrillic,")
			fmt.Println("     unicode61 can't tokenize them by spaces and English search won't match.")
			fmt.Println("  2. Try a 1-word search using a literal word from the 'sample torrent names' list above.")
			fmt.Println("  3. If you can find a name in the list but searching its words returns 0,")
			fmt.Println("     report the exact name + the term you tried.")
		}
	}
}

func count(db *sql.DB, table string) {
	var n int
	err := db.QueryRow(`SELECT count(*) FROM ` + table).Scan(&n)
	if err != nil {
		fmt.Printf("  %s: error %v\n", table, err)
		return
	}
	fmt.Printf("  %s: %d\n", table, n)
}

func charClass(s string) string {
	classes := map[string]int{}
	for _, r := range s {
		switch {
		case unicode.Is(unicode.Han, r):
			classes["CJK-Han"]++
		case unicode.Is(unicode.Hiragana, r) || unicode.Is(unicode.Katakana, r):
			classes["JP-kana"]++
		case unicode.Is(unicode.Hangul, r):
			classes["Korean"]++
		case unicode.Is(unicode.Cyrillic, r):
			classes["Cyrillic"]++
		case unicode.Is(unicode.Arabic, r):
			classes["Arabic"]++
		case r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z':
			classes["ASCII"]++
		case r >= '0' && r <= '9':
			classes["digit"]++
		}
	}
	parts := []string{}
	for k, v := range classes {
		parts = append(parts, fmt.Sprintf("%s:%d", k, v))
	}
	return strings.Join(parts, ",")
}

func classBreakdown(db *sql.DB) {
	rows, err := db.Query(`SELECT name FROM torrents`)
	if err != nil {
		return
	}
	defer rows.Close()
	totals := map[string]int{}
	tot := 0
	for rows.Next() {
		var n string
		rows.Scan(&n)
		seen := map[string]bool{}
		for _, r := range n {
			var c string
			switch {
			case unicode.Is(unicode.Han, r):
				c = "CJK-Han"
			case unicode.Is(unicode.Hiragana, r) || unicode.Is(unicode.Katakana, r):
				c = "JP-kana"
			case unicode.Is(unicode.Hangul, r):
				c = "Korean"
			case unicode.Is(unicode.Cyrillic, r):
				c = "Cyrillic"
			case unicode.Is(unicode.Arabic, r):
				c = "Arabic"
			case r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z':
				c = "ASCII"
			}
			if c != "" && !seen[c] {
				seen[c] = true
			}
		}
		for c := range seen {
			totals[c]++
		}
		tot++
	}
	if tot == 0 {
		fmt.Println("  (empty)")
		return
	}
	for k, v := range totals {
		fmt.Printf("  %-10s %4d torrents (%.1f%%)\n", k, v, float64(v)*100/float64(tot))
	}
	fmt.Printf("  total:     %4d\n", tot)
}
