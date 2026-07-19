// Queviewd Worker Service
// Reliably dequeues and processes jobs with priority, backoff retries,
// crash recovery, scheduled-job promotion, and observable metrics.
//
// Endpoints:
//
//	GET /metrics — real-time queue depths, counters, uptime
//	GET /health  — liveness check
//
// Copyright (c) 2026 Aryan. All rights reserved.
// Project: Queviewd
package main

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"math"
	"math/rand/v2"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"

	"queviewd/internal/config"
	"queviewd/internal/job"
	"queviewd/internal/logger"
	"queviewd/internal/metrics"
	"queviewd/internal/queue"
	"queviewd/internal/registry"

	// Blank import: runs init() in every handler file, registering all task types.
	// To add a new task type, create a new file in this package and register it there.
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

	// Use a cancellable root context so all goroutines shut down together.
	rootCtx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := rdb.Ping(rootCtx).Err(); err != nil {
		logger.Error("cannot reach Redis — is it running?", "url", cfg.RedisURL, "error", err)
		os.Exit(1)
	}
	logger.Info("queviewd worker starting",
		"concurrency", cfg.WorkerConcurrency,
		"redis", cfg.RedisURL,
		"registered_handlers", registry.RegisteredTypes(),
	)

	q := queue.New(rdb)

	// --- Crash recovery: re-enqueue any jobs stuck from the previous run ---
	reclaimed, err := q.ReclaimStuck(rootCtx)
	if err != nil {
		logger.Warn("could not run crash recovery", "error", err)
	} else if reclaimed > 0 {
		logger.Info("crash recovery: re-enqueued stuck jobs", "count", reclaimed)
	}

	col := metrics.New()
	startTime := time.Now()

	var wg sync.WaitGroup

	// --- Launch worker goroutines ---
	for i := 0; i < cfg.WorkerConcurrency; i++ {
		wg.Add(1)
		go runWorker(rootCtx, i, q, col, cfg, &wg)
	}

	// --- Launch scheduler goroutine ---
	wg.Add(1)
	go runScheduler(rootCtx, q, cfg, &wg)

	// --- Metrics HTTP server ---
	mux := http.NewServeMux()
	mux.HandleFunc("/metrics", metricsHandler(rootCtx, q, col, startTime))
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, map[string]string{"status": "ok", "service": "queviewd-worker"})
	})

	srv := &http.Server{
		Addr:         cfg.WorkerPort,
		Handler:      mux,
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 10 * time.Second,
	}
	go func() {
		logger.Info("metrics server ready", "addr", "http://localhost"+cfg.WorkerPort+"/metrics")
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("metrics server error", "error", err)
		}
	}()

	// --- Wait for SIGINT / SIGTERM ---
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	logger.Info("worker shutting down — waiting for in-flight jobs to finish (up to 30s)...")
	cancel() // signal all goroutines

	// Shut down HTTP server
	shutCtx, shutCancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer shutCancel()
	srv.Shutdown(shutCtx) //nolint:errcheck

	// Wait for all goroutines
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		logger.Info("all goroutines stopped — shutdown complete",
			"jobs_done", col.JobsDone.Load(),
			"jobs_failed", col.JobsFailed.Load(),
		)
	case <-shutCtx.Done():
		logger.Warn("shutdown timed out — some in-flight jobs remain in the processing hash and will be reclaimed on next startup")
	}
}

// -------------------------------------------------------------------
// Worker goroutine
// -------------------------------------------------------------------

func runWorker(ctx context.Context, id int, q *queue.Queue, col *metrics.Collector, cfg *config.Config, wg *sync.WaitGroup) {
	defer wg.Done()
	logger.Info("worker goroutine started", "worker_id", id)

	for {
		// Check for shutdown before blocking
		select {
		case <-ctx.Done():
			logger.Info("worker goroutine stopping", "worker_id", id)
			return
		default:
		}

		j, err := q.Dequeue(ctx, 3*time.Second)
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				logger.Info("worker goroutine stopping (context cancelled)", "worker_id", id)
				return
			}
			logger.Error("dequeue error", "worker_id", id, "error", err)
			// Brief back-off before retrying to avoid hammering a broken Redis
			select {
			case <-time.After(2 * time.Second):
			case <-ctx.Done():
				return
			}
			continue
		}
		if j == nil {
			// BLPop timed out with no jobs — loop back
			continue
		}

		processJob(ctx, id, j, q, col, cfg)
	}
}

func processJob(ctx context.Context, workerID int, j *job.Job, q *queue.Queue, col *metrics.Collector, cfg *config.Config) {
	logger.Info("job started",
		"worker_id", workerID,
		"job_id", j.ID,
		"type", j.Type,
		"attempt", j.Attempt+1,
		"max_retries", j.MaxRetries,
		"priority", j.Priority.String(),
	)
	start := time.Now()

	execErr := registry.Execute(ctx, *j)
	elapsed := time.Since(start)

	if execErr == nil {
		// --- Success ---
		col.JobsDone.Add(1)
		q.Acknowledge(ctx, j.ID) //nolint:errcheck
		logger.Info("job completed",
			"worker_id", workerID,
			"job_id", j.ID,
			"type", j.Type,
			"duration_ms", elapsed.Milliseconds(),
		)
		return
	}

	// --- Failure ---
	j.LastError = execErr.Error()
	j.Attempt++

	if j.Attempt < j.MaxRetries {
		// Retry with exponential backoff + jitter
		backoff := calculateBackoff(j.Attempt, cfg.BackoffBase)
		j.NextRunAt = time.Now().Add(backoff)
		col.JobsRetried.Add(1)

		logger.Warn("job failed — scheduling retry",
			"worker_id", workerID,
			"job_id", j.ID,
			"type", j.Type,
			"attempt", j.Attempt,
			"max_retries", j.MaxRetries,
			"retry_in", backoff.Round(time.Millisecond).String(),
			"error", execErr.Error(),
		)
		q.RequeueWithBackoff(ctx, *j) //nolint:errcheck
	} else {
		// Exhausted all retries → Dead Letter Queue
		col.JobsFailed.Add(1)

		logger.Error("job failed permanently — moving to DLQ",
			"worker_id", workerID,
			"job_id", j.ID,
			"type", j.Type,
			"total_attempts", j.Attempt,
			"last_error", execErr.Error(),
		)
		q.MoveToDLQ(ctx, *j) //nolint:errcheck
	}
}

// -------------------------------------------------------------------
// Scheduler goroutine
// -------------------------------------------------------------------

// runScheduler periodically promotes jobs from the scheduled sorted-set to the
// appropriate priority queues when their run_at time has arrived.
func runScheduler(ctx context.Context, q *queue.Queue, cfg *config.Config, wg *sync.WaitGroup) {
	defer wg.Done()
	ticker := time.NewTicker(cfg.SchedulerInterval)
	defer ticker.Stop()
	logger.Info("scheduler goroutine started", "check_interval", cfg.SchedulerInterval)

	for {
		select {
		case <-ctx.Done():
			logger.Info("scheduler goroutine stopping")
			return
		case <-ticker.C:
			promoted, err := q.PromoteScheduled(ctx)
			if err != nil {
				if !errors.Is(err, context.Canceled) {
					logger.Error("scheduler promotion error", "error", err)
				}
				continue
			}
			if promoted > 0 {
				logger.Info("scheduler promoted jobs to active queues", "count", promoted)
			}
		}
	}
}

// -------------------------------------------------------------------
// Metrics endpoint
// -------------------------------------------------------------------

func metricsHandler(ctx context.Context, q *queue.Queue, col *metrics.Collector, startTime time.Time) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			writeError(w, "only GET is accepted", http.StatusMethodNotAllowed)
			return
		}

		high, normal, low, processing, scheduled, dead := q.Lengths(ctx)
		writeJSON(w, job.Metrics{
			QueueDepthHigh:   high,
			QueueDepthNormal: normal,
			QueueDepthLow:    low,
			ProcessingCount:  processing,
			ScheduledCount:   scheduled,
			DeadLetterCount:  dead,
			JobsDone:         col.JobsDone.Load(),
			JobsFailed:       col.JobsFailed.Load(),
			JobsRetried:      col.JobsRetried.Load(),
			UptimeSeconds:    int64(time.Since(startTime).Seconds()),
			RegisteredTypes:  registry.RegisteredTypes(),
		})
	}
}

// -------------------------------------------------------------------
// Backoff
// -------------------------------------------------------------------

// calculateBackoff returns the delay before the next retry attempt.
// Formula: base * 2^(attempt-1) + jitter(0..base), capped at 5 minutes.
func calculateBackoff(attempt int, base time.Duration) time.Duration {
	exp := math.Pow(2, float64(attempt-1))
	backoff := time.Duration(float64(base) * exp)
	if backoff > 5*time.Minute {
		backoff = 5 * time.Minute
	}
	// Add jitter: random duration in [0, base)
	jitter := time.Duration(rand.Int64N(int64(base)))
	return backoff + jitter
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
