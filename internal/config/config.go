// Package config loads all Queviewd configuration from environment variables
// and a .env file, providing typed access with sensible defaults.
//
// Copyright (c) 2026 Aryan. All rights reserved.
// Project: Queviewd
package config

import (
	"log"
	"os"
	"strconv"
	"time"

	"github.com/joho/godotenv"
)

// Config holds all runtime configuration for Queviewd services.
type Config struct {
	// Redis connection URL (e.g. redis://localhost:6379)
	RedisURL string
	// ProducerPort is the port the producer HTTP server binds to (e.g. ":8080")
	ProducerPort string
	// WorkerPort is the port the worker metrics HTTP server binds to (e.g. ":8081")
	WorkerPort string
	// WorkerConcurrency is the number of parallel goroutines processing jobs
	WorkerConcurrency int
	// MaxRetries is the default number of times a failing job is retried
	MaxRetries int
	// BackoffBase is the base duration for exponential retry backoff
	BackoffBase time.Duration
	// APIKey is the secret required in the X-Api-Key header. Empty = no auth.
	APIKey string
	// LogFilePath is where structured JSON logs are written
	LogFilePath string
	// SchedulerInterval controls how often the scheduler promotes delayed jobs
	SchedulerInterval time.Duration
}

// Load reads configuration from a .env file (if present) and environment variables.
// Environment variables always take precedence over .env file values.
func Load() *Config {
	if err := godotenv.Load(); err != nil {
		log.Println("[queviewd/config] no .env file found, relying on environment variables")
	}

	return &Config{
		RedisURL:          getEnv("REDIS_URL", "redis://localhost:6379"),
		ProducerPort:      ":" + getEnv("PRODUCER_PORT", "8080"),
		WorkerPort:        ":" + getEnv("WORKER_PORT", "8081"),
		WorkerConcurrency: getEnvInt("WORKER_CONCURRENCY", 5),
		MaxRetries:        getEnvInt("MAX_RETRIES", 3),
		BackoffBase:       time.Duration(getEnvInt("BACKOFF_BASE_SECONDS", 5)) * time.Second,
		APIKey:            getEnv("API_KEY", ""),
		LogFilePath:       getEnv("LOG_FILE_PATH", "logs/queviewd.log"),
		SchedulerInterval: time.Duration(getEnvInt("SCHEDULER_INTERVAL_MS", 1000)) * time.Millisecond,
	}
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func getEnvInt(key string, fallback int) int {
	if v := os.Getenv(key); v != "" {
		if i, err := strconv.Atoi(v); err == nil {
			return i
		}
		log.Printf("[queviewd/config] invalid integer for %s, using default %d", key, fallback)
	}
	return fallback
}
