// Package logger provides a structured, JSON-format logger backed by Go's
// standard log/slog package. All log lines include timestamps and are written
// to a shared file handle opened once at startup — no per-write open/close overhead.
//
// Copyright (c) 2026 Aryan. All rights reserved.
// Project: Queviewd
package logger

import (
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
)

var (
	once   sync.Once
	shared *slog.Logger
)

// Init opens the log file and configures the package-level logger.
// It is safe to call from multiple goroutines; initialization happens only once.
func Init(logFilePath string) error {
	var initErr error
	once.Do(func() {
		if err := os.MkdirAll(filepath.Dir(logFilePath), 0o755); err != nil {
			initErr = err
			return
		}
		f, err := os.OpenFile(logFilePath, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
		if err != nil {
			initErr = err
			return
		}

		// Fan-out: write JSON logs to file AND plaintext to stdout.
		multi := io.MultiWriter(f, os.Stdout)
		handler := slog.NewJSONHandler(multi, &slog.HandlerOptions{
			Level:     slog.LevelDebug,
			AddSource: false,
		})
		shared = slog.New(handler)
		slog.SetDefault(shared)
	})
	return initErr
}

// get returns the shared logger, falling back to the default if Init was not called.
func get() *slog.Logger {
	if shared != nil {
		return shared
	}
	return slog.Default()
}

// Info logs a message at INFO level. Additional key-value pairs are added as
// structured fields. Example: logger.Info("job done", "job_id", id, "ms", 42)
func Info(msg string, args ...any) { get().Info(msg, args...) }

// Error logs a message at ERROR level.
func Error(msg string, args ...any) { get().Error(msg, args...) }

// Warn logs a message at WARN level.
func Warn(msg string, args ...any) { get().Warn(msg, args...) }

// Debug logs a message at DEBUG level.
func Debug(msg string, args ...any) { get().Debug(msg, args...) }
