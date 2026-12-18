// Package config reads small environment-driven settings shared by the Go
// commands. Keeping it dependency-free makes the services easy to run both on
// the host and inside Compose.
package config

import (
	"os"
	"strconv"
	"strings"
	"time"
)

// String returns key or def when the variable is unset or empty.
func String(key, def string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return def
}

// CSV splits a comma-separated variable, trimming spaces and dropping empty
// elements. def is used as a single-element list when the variable is unset.
func CSV(key, def string) []string {
	raw := String(key, def)
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

// Int returns key parsed as int, or def when unset or invalid.
func Int(key string, def int) int {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return def
	}
	v, err := strconv.Atoi(raw)
	if err != nil {
		return def
	}
	return v
}

// Duration returns key parsed with time.ParseDuration, or def when unset or
// invalid.
func Duration(key string, def time.Duration) time.Duration {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return def
	}
	v, err := time.ParseDuration(raw)
	if err != nil {
		return def
	}
	return v
}

// DurationSeconds returns key interpreted as seconds, or def when invalid.
func DurationSeconds(key string, def time.Duration) time.Duration {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return def
	}
	v, err := strconv.Atoi(raw)
	if err != nil {
		return def
	}
	return time.Duration(v) * time.Second
}
