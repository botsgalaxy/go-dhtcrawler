// Package config loads runtime configuration from a JSON file or
// command-line flags.
package config

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
)

// Config is the full runtime configuration.
type Config struct {
	// DHT
	DHTListenAddr   string `json:"dht_listen_addr"`
	DHTFindNodeRate int    `json:"dht_find_node_rate"`
	DHTQueueSize    int    `json:"dht_queue_size"`

	// Metadata fetcher
	MetaWorkers     int `json:"meta_workers"`
	MetaMaxTries    int `json:"meta_max_tries"`
	MetaRetryHours  int `json:"meta_retry_hours"`
	MetaTimeoutSecs int `json:"meta_timeout_secs"`

	// HTTP frontend
	HTTPListenAddr string `json:"http_listen_addr"`

	// Storage
	DBPath string `json:"db_path"`

	// Optional torrent file output dir; empty = don't save
	TorrentDir string `json:"torrent_dir"`
}

// Default returns a Config with sensible defaults.
func Default() Config {
	return Config{
		DHTListenAddr:   "0.0.0.0:6881",
		DHTFindNodeRate: 200,
		DHTQueueSize:    10000,
		MetaWorkers:     20,
		MetaMaxTries:    5,
		MetaRetryHours:  6,
		MetaTimeoutSecs: 15,
		HTTPListenAddr:  "127.0.0.1:8000",
		DBPath:          "dhtcrawler.db",
		TorrentDir:      "",
	}
}

// LoadFromFlags reads configuration from command-line flags. If
// -config <file> is given, JSON values are loaded first, then flags
// override them.
func LoadFromFlags() (Config, error) {
	cfg := Default()

	configFile := flag.String("config", "", "JSON config file (optional)")
	flag.StringVar(&cfg.DHTListenAddr, "dht-addr", cfg.DHTListenAddr, "UDP address for DHT")
	flag.IntVar(&cfg.DHTFindNodeRate, "dht-rate", cfg.DHTFindNodeRate, "find_node sends per second")
	flag.IntVar(&cfg.DHTQueueSize, "dht-queue", cfg.DHTQueueSize, "DHT queue size")
	flag.IntVar(&cfg.MetaWorkers, "meta-workers", cfg.MetaWorkers, "metadata fetch workers")
	flag.IntVar(&cfg.MetaMaxTries, "meta-tries", cfg.MetaMaxTries, "max metadata tries before giving up")
	flag.IntVar(&cfg.MetaRetryHours, "meta-retry-hours", cfg.MetaRetryHours, "retry interval (hours)")
	flag.IntVar(&cfg.MetaTimeoutSecs, "meta-timeout", cfg.MetaTimeoutSecs, "metadata fetch timeout (s)")
	flag.StringVar(&cfg.HTTPListenAddr, "http-addr", cfg.HTTPListenAddr, "HTTP listen address")
	flag.StringVar(&cfg.DBPath, "db", cfg.DBPath, "SQLite database path")
	flag.StringVar(&cfg.TorrentDir, "torrent-dir", cfg.TorrentDir, "save .torrent files here (optional)")

	flag.Parse()

	if *configFile != "" {
		raw, err := os.ReadFile(*configFile)
		if err != nil {
			return cfg, fmt.Errorf("read config: %w", err)
		}
		// File values overlay defaults...
		if err := json.Unmarshal(raw, &cfg); err != nil {
			return cfg, fmt.Errorf("parse config: %w", err)
		}
		// ...then flags re-overlay the file. (Redo flag parse.)
		flag.Parse()
	}

	return cfg, nil
}
