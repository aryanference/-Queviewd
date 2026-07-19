// Queviewd Producer Service
// Accepts job submissions over HTTP and places them on the Redis queue.
//
// Endpoints:
//
//	POST /enqueue  — submit an immediate job
//	POST /schedule — submit a delayed/scheduled job
//	GET  /health   — check producer + Redis connectivity
//
// Copyright (c) 2026 Aryan. All rights reserved.
// Project: Queviewd
package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"

	"queviewd/internal/config"
	"queviewd/internal/job"
	"queviewd/internal/logger"
	"queviewd/internal/middleware"
	"queviewd/internal/queue"

	// Blank import triggers init() in each handler file, registering them.
	// The producer uses the registry only to list known types in /health;
	// actual execution happens in the worker.
	_ "queviewd/internal/registry/handlers"
)

func main() {
	cfg := config.Load()

	if err := logger.Init(cfg.LogFilePath); err != nil {
		slog.Error("failed to initialise logger", "error", err)
		os.Exit(1)
	}

	// --- Redis connection ---
	opt, err := redis.ParseURL(cfg.RedisURL)
	if err != nil {
		logger.Error("invalid REDIS_URL", "error", err)
		os.Exit(1)
	}
	rdb := redis.NewClient(opt)
	ctx := context.Background()

	if err := rdb.Ping(ctx).Err(); err != nil {
		logger.Error("cannot reach Redis — is it running?", "url", cfg.RedisURL, "error", err)
		os.Exit(1)
	}
	logger.Info("queviewd producer starting", "port", cfg.ProducerPort, "redis", cfg.RedisURL)
	if cfg.APIKey == "" {
		logger.Warn("API_KEY is not set — the /enqueue and /schedule endpoints are open to everyone")
	}

	q := queue.New(rdb)

	// --- HTTP routing ---
	mux := http.NewServeMux()
	mux.HandleFunc("/health", healthHandler(rdb))
	mux.HandleFunc("/enqueue", middleware.APIKeyAuth(cfg.APIKey, enqueueHandler(q, cfg)))
	mux.HandleFunc("/schedule", middleware.APIKeyAuth(cfg.APIKey, scheduleHandler(q, cfg)))

	srv := &http.Server{
		Addr:         cfg.ProducerPort,
		Handler:      mux,
		ReadTimeout:  15 * time.Second,
		WriteTimeout: 15 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	// --- Graceful shutdown ---
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("HTTP server error", "error", err)
			os.Exit(1)
		}
	}()
	logger.Info("producer ready", "addr", "http://localhost"+cfg.ProducerPort)

	<-quit
	logger.Info("producer shutting down...")
	shutCtx, shutCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer shutCancel()
	if err := srv.Shutdown(shutCtx); err != nil {
		logger.Error("graceful shutdown failed", "error", err)
	}
	logger.Info("producer stopped cleanly")
}

// -------------------------------------------------------------------
// Handlers
// -------------------------------------------------------------------

func healthHandler(rdb *redis.Client) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		status := "ok"
		code := http.StatusOK
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()

		if err := rdb.Ping(ctx).Err(); err != nil {
			status = "degraded — cannot reach Redis"
			code = http.StatusServiceUnavailable
		}
		w.WriteHeader(code)
		writeJSON(w, map[string]string{
			"status":  status,
			"service": "queviewd-producer",
		})
	}
}

func enqueueHandler(q *queue.Queue, cfg *config.Config) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeError(w, "only POST is accepted", http.StatusMethodNotAllowed)
			return
		}

		var req job.EnqueueRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeError(w, "invalid JSON: "+err.Error(), http.StatusBadRequest)
			return
		}
		if req.Type == "" {
			writeError(w, "field 'type' is required", http.StatusBadRequest)
			return
		}
		if req.Payload == nil {
			req.Payload = map[string]interface{}{}
		}
		if req.MaxRetries <= 0 {
			req.MaxRetries = cfg.MaxRetries
		}

		// Determine priority: explicit override → type default → normal
		priority := job.PriorityNormal
		if req.Priority != nil {
			priority = *req.Priority
		} else if p, ok := job.PriorityFromType[req.Type]; ok {
			priority = p
		}

		now := time.Now().UTC()
		j := job.Job{
			ID:         uuid.New().String(),
			Type:       req.Type,
			Payload:    req.Payload,
			Priority:   priority,
			MaxRetries: req.MaxRetries,
			Attempt:    0,
			NextRunAt:  now,
			EnqueuedAt: now,
		}

		if err := q.Enqueue(r.Context(), j); err != nil {
			logger.Error("enqueue failed", "job_id", j.ID, "type", j.Type, "error", err)
			writeError(w, "failed to enqueue job — Redis error", http.StatusInternalServerError)
			return
		}

		logger.Info("job enqueued",
			"job_id", j.ID,
			"type", j.Type,
			"priority", priority.String(),
			"max_retries", j.MaxRetries,
		)

		w.WriteHeader(http.StatusAccepted)
		writeJSON(w, job.EnqueueResponse{
			JobID:    j.ID,
			Type:     j.Type,
			Priority: priority.String(),
			QueuedAt: now,
			Message:  "job enqueued successfully — a worker will pick it up shortly",
		})
	}
}

func scheduleHandler(q *queue.Queue, cfg *config.Config) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeError(w, "only POST is accepted", http.StatusMethodNotAllowed)
			return
		}

		var req job.EnqueueRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeError(w, "invalid JSON: "+err.Error(), http.StatusBadRequest)
			return
		}
		if req.Type == "" {
			writeError(w, "field 'type' is required", http.StatusBadRequest)
			return
		}
		if req.RunAt == nil {
			writeError(w, "field 'run_at' is required for /schedule (ISO 8601, e.g. \"2026-07-20T10:00:00Z\")", http.StatusBadRequest)
			return
		}
		runAt := req.RunAt.UTC()
		if runAt.Before(time.Now()) {
			writeError(w, "'run_at' must be in the future", http.StatusBadRequest)
			return
		}
		if req.Payload == nil {
			req.Payload = map[string]interface{}{}
		}
		if req.MaxRetries <= 0 {
			req.MaxRetries = cfg.MaxRetries
		}

		priority := job.PriorityNormal
		if req.Priority != nil {
			priority = *req.Priority
		} else if p, ok := job.PriorityFromType[req.Type]; ok {
			priority = p
		}

		now := time.Now().UTC()
		j := job.Job{
			ID:         uuid.New().String(),
			Type:       req.Type,
			Payload:    req.Payload,
			Priority:   priority,
			MaxRetries: req.MaxRetries,
			Attempt:    0,
			NextRunAt:  runAt,
			EnqueuedAt: now,
		}

		if err := q.EnqueueScheduled(r.Context(), j, runAt); err != nil {
			logger.Error("schedule failed", "job_id", j.ID, "type", j.Type, "error", err)
			writeError(w, "failed to schedule job — Redis error", http.StatusInternalServerError)
			return
		}

		logger.Info("job scheduled",
			"job_id", j.ID,
			"type", j.Type,
			"run_at", runAt.Format(time.RFC3339),
			"in", time.Until(runAt).Round(time.Second).String(),
		)

		w.WriteHeader(http.StatusAccepted)
		writeJSON(w, job.EnqueueResponse{
			JobID:        j.ID,
			Type:         j.Type,
			Priority:     priority.String(),
			QueuedAt:     now,
			ScheduledFor: &runAt,
			Message:      "job scheduled successfully — the worker scheduler will pick it up at run_at",
		})
	}
}

// -------------------------------------------------------------------
// HTTP helpers
// -------------------------------------------------------------------

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, msg string, code int) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(map[string]string{"error": msg})
}
