// Package store wraps a SQLite database holding observed torrent
// metadata, with FTS5 full-text search for filenames.
//
// We use modernc.org/sqlite (pure Go, no CGO). FTS5 is built in.
//
// Schema:
//
//	torrents     - one row per known infohash, populated when metadata fetched
//	hashes       - one row per observed infohash (queue + req-count)
//	files        - one row per file inside a multi-file torrent
//	torrents_fts - virtual FTS5 table mirroring torrent name/file list
package store

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"sync"
	"time"

	_ "modernc.org/sqlite" // pure-Go SQLite driver
)

// Store is a thread-safe SQLite-backed torrent metadata store.
type Store struct {
	db *sql.DB

	// Writes are serialised through a single mutex. SQLite handles
	// concurrent reads on its own; serialising writes avoids lock
	// contention errors and gives predictable batching.
	wmu sync.Mutex
}

// Open opens or creates the database at path and applies the schema.
func Open(path string) (*Store, error) {
	// SQLite tuning via DSN: WAL mode + busy timeout + foreign keys.
	dsn := path + "?_pragma=journal_mode(WAL)&_pragma=busy_timeout(10000)" +
		"&_pragma=foreign_keys(1)&_pragma=synchronous(NORMAL)"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	// Single writer is recommended for SQLite; we'll use an in-process
	// mutex anyway, but also constrain the pool.
	db.SetMaxOpenConns(8)
	db.SetMaxIdleConns(4)

	s := &Store{db: db}
	if err := s.applySchema(); err != nil {
		_ = db.Close()
		return nil, err
	}
	return s, nil
}

// Close closes the database.
func (s *Store) Close() error { return s.db.Close() }

const schemaSQL = `
-- Observed infohashes that haven't yet been resolved to metadata.
-- "req_cnt" tracks how many times we've seen this hash announced -
-- popularity hint that helps prioritise downloads.
CREATE TABLE IF NOT EXISTS hashes (
	infohash    TEXT PRIMARY KEY,
	first_seen  INTEGER NOT NULL,
	last_seen   INTEGER NOT NULL,
	req_cnt     INTEGER NOT NULL DEFAULT 1,
	-- 0 = pending, 1 = downloaded ok, 2 = permanently failed
	state       INTEGER NOT NULL DEFAULT 0,
	last_try    INTEGER NOT NULL DEFAULT 0,
	tries       INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_hashes_state ON hashes(state, req_cnt DESC, last_try);

-- Resolved torrents.
CREATE TABLE IF NOT EXISTS torrents (
	infohash    TEXT PRIMARY KEY,
	name        TEXT NOT NULL,
	length      INTEGER NOT NULL,
	file_count  INTEGER NOT NULL,
	created_at  INTEGER NOT NULL,
	announce    INTEGER NOT NULL DEFAULT 1
);
CREATE INDEX IF NOT EXISTS idx_torrents_created ON torrents(created_at DESC);
CREATE INDEX IF NOT EXISTS idx_torrents_announce ON torrents(announce DESC);

-- Files inside multi-file torrents.
CREATE TABLE IF NOT EXISTS files (
	id          INTEGER PRIMARY KEY AUTOINCREMENT,
	infohash    TEXT NOT NULL,
	path        TEXT NOT NULL,
	length      INTEGER NOT NULL,
	FOREIGN KEY(infohash) REFERENCES torrents(infohash) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_files_infohash ON files(infohash);

-- Full-text search index. Contains both the torrent name and concatenated
-- file paths so a search hits either.
--
-- Tokenizer choice: FTS5's "trigram" tokenizer indexes every 3-character
-- substring. This is the only built-in tokenizer that works for ALL
-- scripts: Latin, CJK, Cyrillic, Arabic, etc. Standard tokenizers like
-- unicode61 split on whitespace and punctuation, which fails for Chinese
-- and Japanese names where the entire title is one giant token.
-- Trigram also makes substring search work naturally ("buntu" matches
-- "ubuntu") which is what users expect from a search box.
CREATE VIRTUAL TABLE IF NOT EXISTS torrents_fts USING fts5(
	infohash UNINDEXED,
	name,
	files,
	tokenize='trigram case_sensitive 0'
);

-- Counters / system stats.
CREATE TABLE IF NOT EXISTS stats (
	key   TEXT PRIMARY KEY,
	value INTEGER NOT NULL
);
`

func (s *Store) applySchema() error {
	for _, stmt := range splitStatements(schemaSQL) {
		if strings.TrimSpace(stmt) == "" {
			continue
		}
		if _, err := s.db.Exec(stmt); err != nil {
			return fmt.Errorf("schema: %s: %w", firstLine(stmt), err)
		}
	}
	return nil
}

func splitStatements(s string) []string {
	// naive splitter; our schema has no embedded ';'
	return strings.Split(s, ";")
}

func firstLine(s string) string {
	s = strings.TrimSpace(s)
	if i := strings.IndexByte(s, '\n'); i >= 0 {
		return s[:i]
	}
	return s
}

// SeenHash records (or refreshes) an observed infohash. If new, it goes
// into the queue with req_cnt=1; if existing, req_cnt and last_seen
// are bumped.
func (s *Store) SeenHash(ctx context.Context, infohash string) error {
	s.wmu.Lock()
	defer s.wmu.Unlock()
	now := time.Now().Unix()
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO hashes(infohash, first_seen, last_seen, req_cnt)
		VALUES (?, ?, ?, 1)
		ON CONFLICT(infohash) DO UPDATE SET
			last_seen = excluded.last_seen,
			req_cnt   = req_cnt + 1
	`, infohash, now, now)
	return err
}

// SeenHashBatch records many infohashes in a single transaction.
func (s *Store) SeenHashBatch(ctx context.Context, infohashes []string) error {
	if len(infohashes) == 0 {
		return nil
	}
	s.wmu.Lock()
	defer s.wmu.Unlock()
	now := time.Now().Unix()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	stmt, err := tx.PrepareContext(ctx, `
		INSERT INTO hashes(infohash, first_seen, last_seen, req_cnt)
		VALUES (?, ?, ?, 1)
		ON CONFLICT(infohash) DO UPDATE SET
			last_seen = excluded.last_seen,
			req_cnt   = req_cnt + 1
	`)
	if err != nil {
		return err
	}
	defer stmt.Close()
	for _, h := range infohashes {
		if _, err := stmt.ExecContext(ctx, h, now, now); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// PendingHash returns up to limit infohashes that need metadata
// download, ordered by req_cnt desc (most popular first), excluding
// any tried recently.
func (s *Store) PendingHashes(ctx context.Context, limit int, retryAfter time.Duration) ([]string, error) {
	cutoff := time.Now().Add(-retryAfter).Unix()
	rows, err := s.db.QueryContext(ctx, `
		SELECT infohash FROM hashes
		WHERE state = 0 AND last_try < ?
		ORDER BY req_cnt DESC, last_seen DESC
		LIMIT ?
	`, cutoff, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var h string
		if err := rows.Scan(&h); err != nil {
			return nil, err
		}
		out = append(out, h)
	}
	return out, rows.Err()
}

// MarkTry updates the try-counter for a hash.
func (s *Store) MarkTry(ctx context.Context, infohash string) error {
	s.wmu.Lock()
	defer s.wmu.Unlock()
	_, err := s.db.ExecContext(ctx, `
		UPDATE hashes SET last_try = ?, tries = tries + 1
		WHERE infohash = ?
	`, time.Now().Unix(), infohash)
	return err
}

// MarkFailed marks a hash as permanently failed after too many tries.
func (s *Store) MarkFailed(ctx context.Context, infohash string, maxTries int) error {
	s.wmu.Lock()
	defer s.wmu.Unlock()
	_, err := s.db.ExecContext(ctx, `
		UPDATE hashes SET state = 2
		WHERE infohash = ? AND tries >= ?
	`, infohash, maxTries)
	return err
}

// Torrent is a stored torrent record.
type Torrent struct {
	InfoHash  string
	Name      string
	Length    int64
	FileCount int
	CreatedAt int64
	Announce  int64
	Files     []File
}

// File is a single entry inside a torrent.
type File struct {
	Path   string
	Length int64
}

// SaveTorrent stores resolved torrent metadata. If the torrent already
// exists, its announce counter is incremented but other fields (and the
// FTS row) are left alone.
func (s *Store) SaveTorrent(ctx context.Context, t *Torrent) error {
	s.wmu.Lock()
	defer s.wmu.Unlock()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	// Was this torrent already in the DB before this transaction?
	// We need this to decide whether to do the one-time work (insert
	// files, populate FTS) or just bump announce. Checking files-count
	// breaks for single-file torrents (always 0 files), so check the
	// torrents table directly.
	var alreadyExisted int
	err = tx.QueryRowContext(ctx,
		`SELECT 1 FROM torrents WHERE infohash = ?`, t.InfoHash,
	).Scan(&alreadyExisted)
	isNew := err == sql.ErrNoRows
	if err != nil && !isNew {
		return err
	}

	// Upsert the torrent row. On conflict just bump announce.
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO torrents(infohash, name, length, file_count, created_at, announce)
		VALUES (?, ?, ?, ?, ?, 1)
		ON CONFLICT(infohash) DO UPDATE SET announce = announce + 1
	`, t.InfoHash, t.Name, t.Length, t.FileCount, t.CreatedAt); err != nil {
		return err
	}

	// One-time work: insert files + populate FTS5. Skip entirely on
	// re-announce so we don't accumulate duplicate rows.
	if isNew {
		if len(t.Files) > 0 {
			fstmt, err := tx.PrepareContext(ctx,
				`INSERT INTO files(infohash, path, length) VALUES (?, ?, ?)`)
			if err != nil {
				return err
			}
			for _, f := range t.Files {
				if _, err := fstmt.ExecContext(ctx, t.InfoHash, f.Path, f.Length); err != nil {
					fstmt.Close()
					return err
				}
			}
			fstmt.Close()
		}

		// Populate FTS. As a paranoia measure also delete any prior
		// row for this infohash first - this is a no-op for fresh
		// installs but heals databases that have duplicate rows from
		// the pre-fix version of this code.
		if _, err := tx.ExecContext(ctx,
			`DELETE FROM torrents_fts WHERE infohash = ?`, t.InfoHash); err != nil {
			return err
		}
		filesStr := concatFilePaths(t.Files)
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO torrents_fts(infohash, name, files)
			VALUES (?, ?, ?)
		`, t.InfoHash, t.Name, filesStr); err != nil {
			return err
		}
	}

	// Mark hash as resolved.
	if _, err := tx.ExecContext(ctx,
		`UPDATE hashes SET state = 1 WHERE infohash = ?`, t.InfoHash); err != nil {
		return err
	}

	return tx.Commit()
}

func concatFilePaths(files []File) string {
	if len(files) == 0 {
		return ""
	}
	var b strings.Builder
	for i, f := range files {
		if i > 0 {
			b.WriteByte(' ')
		}
		// Replace path separators with spaces so each path component
		// becomes its own searchable token.
		b.WriteString(strings.ReplaceAll(f.Path, "/", " "))
	}
	return b.String()
}

// GetTorrent fetches one torrent by infohash, with its files.
func (s *Store) GetTorrent(ctx context.Context, infohash string) (*Torrent, error) {
	t := &Torrent{}
	err := s.db.QueryRowContext(ctx, `
		SELECT infohash, name, length, file_count, created_at, announce
		FROM torrents WHERE infohash = ?
	`, infohash).Scan(&t.InfoHash, &t.Name, &t.Length, &t.FileCount, &t.CreatedAt, &t.Announce)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx,
		`SELECT path, length FROM files WHERE infohash = ? ORDER BY id`, infohash)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var f File
		if err := rows.Scan(&f.Path, &f.Length); err != nil {
			return nil, err
		}
		t.Files = append(t.Files, f)
	}
	return t, rows.Err()
}

// SearchResult is one row of a search result.
type SearchResult struct {
	Torrent
	// Score is FTS5's rank; lower is better. (We expose it for debugging
	// but the UI just relies on result order.)
	Score float64
}

// Search runs a full-text search against name+files. limit caps results,
// offset is for paging.
//
// We use trigram tokenization, so any term with at least 3 characters
// becomes a substring search. For shorter terms (1-2 chars) trigram
// can't help, so we fall back to a LIKE on the torrent name only.
func (s *Store) Search(ctx context.Context, query string, limit, offset int) ([]SearchResult, int, error) {
	q := strings.TrimSpace(query)
	if q == "" {
		return nil, 0, nil
	}

	// Decide path: do all terms have ≥3 chars? Then use FTS.
	useFTS := true
	for _, w := range strings.Fields(q) {
		if len([]rune(w)) < 3 {
			useFTS = false
			break
		}
	}

	if !useFTS {
		return s.searchLike(ctx, q, limit, offset)
	}

	ftsQuery := buildFTSQuery(q)

	// Total count.
	var total int
	err := s.db.QueryRowContext(ctx,
		`SELECT count(*) FROM torrents_fts WHERE torrents_fts MATCH ?`,
		ftsQuery,
	).Scan(&total)
	if err != nil {
		return nil, 0, err
	}

	rows, err := s.db.QueryContext(ctx, `
		SELECT t.infohash, t.name, t.length, t.file_count, t.created_at, t.announce, rank
		FROM torrents_fts f JOIN torrents t ON t.infohash = f.infohash
		WHERE f.torrents_fts MATCH ?
		ORDER BY rank
		LIMIT ? OFFSET ?
	`, ftsQuery, limit, offset)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	var out []SearchResult
	for rows.Next() {
		var r SearchResult
		if err := rows.Scan(&r.InfoHash, &r.Name, &r.Length, &r.FileCount,
			&r.CreatedAt, &r.Announce, &r.Score); err != nil {
			return nil, 0, err
		}
		out = append(out, r)
	}
	return out, total, rows.Err()
}

// searchLike is the fallback for short queries that the trigram tokenizer
// can't handle. Slower (full table scan), but correct for queries like
// "v8" or "Pi" that are too short to trigram-index.
func (s *Store) searchLike(ctx context.Context, q string, limit, offset int) ([]SearchResult, int, error) {
	pat := "%" + escapeLike(q) + "%"
	var total int
	err := s.db.QueryRowContext(ctx,
		`SELECT count(*) FROM torrents WHERE name LIKE ? ESCAPE '\'`, pat,
	).Scan(&total)
	if err != nil {
		return nil, 0, err
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT infohash, name, length, file_count, created_at, announce
		FROM torrents WHERE name LIKE ? ESCAPE '\'
		ORDER BY announce DESC
		LIMIT ? OFFSET ?
	`, pat, limit, offset)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	var out []SearchResult
	for rows.Next() {
		var r SearchResult
		if err := rows.Scan(&r.InfoHash, &r.Name, &r.Length, &r.FileCount,
			&r.CreatedAt, &r.Announce); err != nil {
			return nil, 0, err
		}
		out = append(out, r)
	}
	return out, total, rows.Err()
}

func escapeLike(s string) string {
	r := strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`)
	return r.Replace(s)
}

// buildFTSQuery sanitises a user query into FTS5 syntax. We escape quotes
// and wrap each term so that arbitrary punctuation doesn't blow up the
// parser.
func buildFTSQuery(q string) string {
	// FTS5 has special chars: " ( ) NEAR AND OR NOT
	// Simple safe transformation: split on whitespace, wrap each token
	// in double-quotes (escaping internal quotes), then AND them.
	fields := strings.Fields(q)
	if len(fields) == 0 {
		return ""
	}
	parts := make([]string, 0, len(fields))
	for _, f := range fields {
		f = strings.ReplaceAll(f, `"`, `""`)
		parts = append(parts, `"`+f+`"`)
	}
	return strings.Join(parts, " ")
}

// Recent returns the N most recently added torrents.
func (s *Store) Recent(ctx context.Context, limit int) ([]Torrent, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT infohash, name, length, file_count, created_at, announce
		FROM torrents ORDER BY created_at DESC LIMIT ?
	`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Torrent
	for rows.Next() {
		var t Torrent
		if err := rows.Scan(&t.InfoHash, &t.Name, &t.Length, &t.FileCount,
			&t.CreatedAt, &t.Announce); err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	return out, rows.Err()
}

// Top returns the N most-announced torrents.
func (s *Store) Top(ctx context.Context, limit int) ([]Torrent, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT infohash, name, length, file_count, created_at, announce
		FROM torrents ORDER BY announce DESC LIMIT ?
	`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Torrent
	for rows.Next() {
		var t Torrent
		if err := rows.Scan(&t.InfoHash, &t.Name, &t.Length, &t.FileCount,
			&t.CreatedAt, &t.Announce); err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	return out, rows.Err()
}

// Stats is a snapshot of database counters.
type Stats struct {
	Torrents     int64
	PendingHash  int64
	ResolvedHash int64
	FailedHash   int64
}

// Stats returns DB row counters.
func (s *Store) Stats(ctx context.Context) (Stats, error) {
	var st Stats
	err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM torrents`).Scan(&st.Torrents)
	if err != nil {
		return st, err
	}
	err = s.db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM hashes WHERE state = 0`).Scan(&st.PendingHash)
	if err != nil {
		return st, err
	}
	err = s.db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM hashes WHERE state = 1`).Scan(&st.ResolvedHash)
	if err != nil {
		return st, err
	}
	err = s.db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM hashes WHERE state = 2`).Scan(&st.FailedHash)
	return st, err
}
