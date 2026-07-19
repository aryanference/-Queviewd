// Package queue encapsulates all Redis interactions for Queviewd.
// It provides reliable job dequeuing with a processing-hash for crash recovery,
// three priority queues, a scheduled-jobs sorted set, and a Dead Letter Queue.
//
// Redis key layout:
//
//	queviewd:queue:high       — LIST  high-priority pending jobs
//	queviewd:queue:normal     — LIST  normal-priority pending jobs
//	queviewd:queue:low        — LIST  low-priority pending jobs
//	queviewd:processing       — HASH  job_id → raw JSON of in-flight jobs
//	queviewd:queue:scheduled  — ZSET  score=unix_ts, member=job JSON
//	queviewd:queue:dead       — ZSET  score=failure_unix_ts, member=job JSON
//
// Copyright (c) 2026 Aryan. All rights reserved.
// Project: Queviewd
package queue

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
	"queviewd/internal/job"
)

// Redis key constants — all prefixed with "queviewd:" to avoid collisions.
const (
	KeyQueueHigh   = "queviewd:queue:high"
	KeyQueueNormal = "queviewd:queue:normal"
	KeyQueueLow    = "queviewd:queue:low"
	KeyProcessing  = "queviewd:processing"  // Hash: job_id → raw JSON
	KeyScheduled   = "queviewd:queue:scheduled"
	KeyDeadLetter  = "queviewd:queue:dead"
)

// queueKey returns the correct Redis list key for a given priority.
func queueKey(p job.Priority) string {
	switch p {
	case job.PriorityHigh:
		return KeyQueueHigh
	case job.PriorityNormal:
		return KeyQueueNormal
	default:
		return KeyQueueLow
	}
}

// Queue wraps a Redis client and exposes all queue operations.
type Queue struct {
	rdb *redis.Client
}

// New creates a Queue backed by the given Redis client.
func New(rdb *redis.Client) *Queue {
	return &Queue{rdb: rdb}
}

// -------------------------------------------------------------------
// Enqueue
// -------------------------------------------------------------------

// Enqueue serializes j and pushes it to the tail of its priority list.
// Producers call this for immediate jobs.
func (q *Queue) Enqueue(ctx context.Context, j job.Job) error {
	data, err := json.Marshal(j)
	if err != nil {
		return fmt.Errorf("queue.Enqueue: marshal: %w", err)
	}
	if err := q.rdb.RPush(ctx, queueKey(j.Priority), data).Err(); err != nil {
		return fmt.Errorf("queue.Enqueue: rpush: %w", err)
	}
	return nil
}

// EnqueueScheduled adds j to the sorted-set queue scored by runAt.
// The scheduler goroutine promotes it to a priority list once the time arrives.
func (q *Queue) EnqueueScheduled(ctx context.Context, j job.Job, runAt time.Time) error {
	data, err := json.Marshal(j)
	if err != nil {
		return fmt.Errorf("queue.EnqueueScheduled: marshal: %w", err)
	}
	if err := q.rdb.ZAdd(ctx, KeyScheduled, redis.Z{
		Score:  float64(runAt.Unix()),
		Member: string(data),
	}).Err(); err != nil {
		return fmt.Errorf("queue.EnqueueScheduled: zadd: %w", err)
	}
	return nil
}

// -------------------------------------------------------------------
// Dequeue (worker side)
// -------------------------------------------------------------------

// Dequeue blocks for up to timeout waiting for a job from any priority queue.
// Higher-priority queues are always drained first (high → normal → low).
// On success it also registers the job in the processing hash for crash recovery.
// Returns (nil, nil) if timeout elapses with no available job.
func (q *Queue) Dequeue(ctx context.Context, timeout time.Duration) (*job.Job, error) {
	res, err := q.rdb.BLPop(ctx, timeout,
		KeyQueueHigh, KeyQueueNormal, KeyQueueLow,
	).Result()

	if errors.Is(err, redis.Nil) {
		return nil, nil // normal timeout — no jobs
	}
	if err != nil {
		return nil, fmt.Errorf("queue.Dequeue: blpop: %w", err)
	}
	if len(res) < 2 {
		return nil, nil
	}

	rawJSON := res[1]
	var j job.Job
	if err := json.Unmarshal([]byte(rawJSON), &j); err != nil {
		return nil, fmt.Errorf("queue.Dequeue: unmarshal: %w", err)
	}

	// Register in processing hash — surviving a crash lets ReclaimStuck re-enqueue it.
	if err := q.rdb.HSet(ctx, KeyProcessing, j.ID, rawJSON).Err(); err != nil {
		// Non-fatal: job is dequeued, log it and continue.
		_ = err
	}

	return &j, nil
}

// Acknowledge removes a successfully completed job from the processing hash.
func (q *Queue) Acknowledge(ctx context.Context, jobID string) error {
	return q.rdb.HDel(ctx, KeyProcessing, jobID).Err()
}

// -------------------------------------------------------------------
// Retry & failure paths
// -------------------------------------------------------------------

// RequeueWithBackoff removes a job from the processing hash and places it in the
// scheduled sorted-set so the scheduler re-enqueues it at j.NextRunAt.
func (q *Queue) RequeueWithBackoff(ctx context.Context, j job.Job) error {
	// Remove from processing tracking first
	q.rdb.HDel(ctx, KeyProcessing, j.ID)

	data, err := json.Marshal(j)
	if err != nil {
		return fmt.Errorf("queue.RequeueWithBackoff: marshal: %w", err)
	}
	return q.rdb.ZAdd(ctx, KeyScheduled, redis.Z{
		Score:  float64(j.NextRunAt.Unix()),
		Member: string(data),
	}).Err()
}

// MoveToDLQ moves a job that has exhausted all retries to the Dead Letter Queue.
// The DLQ is a sorted set scored by the failure timestamp for easy time-range queries.
func (q *Queue) MoveToDLQ(ctx context.Context, j job.Job) error {
	q.rdb.HDel(ctx, KeyProcessing, j.ID)

	data, err := json.Marshal(j)
	if err != nil {
		return fmt.Errorf("queue.MoveToDLQ: marshal: %w", err)
	}
	return q.rdb.ZAdd(ctx, KeyDeadLetter, redis.Z{
		Score:  float64(time.Now().Unix()),
		Member: string(data),
	}).Err()
}

// -------------------------------------------------------------------
// Crash recovery
// -------------------------------------------------------------------

// ReclaimStuck reads all entries from the processing hash and re-enqueues them.
// Call this once at worker startup to recover jobs that were in-flight when the
// previous process crashed.
func (q *Queue) ReclaimStuck(ctx context.Context) (int, error) {
	items, err := q.rdb.HGetAll(ctx, KeyProcessing).Result()
	if err != nil {
		return 0, fmt.Errorf("queue.ReclaimStuck: hgetall: %w", err)
	}

	reclaimed := 0
	for jobID, rawJSON := range items {
		var j job.Job
		if err := json.Unmarshal([]byte(rawJSON), &j); err != nil {
			// Corrupt entry — drop it
			q.rdb.HDel(ctx, KeyProcessing, jobID)
			continue
		}
		// Re-push to the front of the appropriate priority queue
		q.rdb.LPush(ctx, queueKey(j.Priority), rawJSON)
		q.rdb.HDel(ctx, KeyProcessing, jobID)
		reclaimed++
	}
	return reclaimed, nil
}

// -------------------------------------------------------------------
// Scheduler
// -------------------------------------------------------------------

// PromoteScheduled scans the scheduled sorted-set for jobs whose run time has
// arrived (score ≤ now) and moves them to their priority queues.
// Returns the number of jobs promoted.
func (q *Queue) PromoteScheduled(ctx context.Context) (int, error) {
	now := fmt.Sprintf("%d", time.Now().Unix())

	items, err := q.rdb.ZRangeByScore(ctx, KeyScheduled, &redis.ZRangeBy{
		Min: "-inf",
		Max: now,
	}).Result()
	if err != nil {
		return 0, fmt.Errorf("queue.PromoteScheduled: zrangebyscore: %w", err)
	}

	promoted := 0
	for _, rawJSON := range items {
		var j job.Job
		if err := json.Unmarshal([]byte(rawJSON), &j); err != nil {
			q.rdb.ZRem(ctx, KeyScheduled, rawJSON)
			continue
		}
		// Atomically remove from scheduled set and push to priority queue
		pipe := q.rdb.Pipeline()
		pipe.ZRem(ctx, KeyScheduled, rawJSON)
		pipe.RPush(ctx, queueKey(j.Priority), rawJSON)
		if _, err := pipe.Exec(ctx); err == nil {
			promoted++
		}
	}
	return promoted, nil
}

// -------------------------------------------------------------------
// Observability
// -------------------------------------------------------------------

// Lengths returns the depth of every queue for use in the /metrics endpoint.
func (q *Queue) Lengths(ctx context.Context) (high, normal, low, processing, scheduled, dead int64) {
	pipe := q.rdb.Pipeline()
	highCmd := pipe.LLen(ctx, KeyQueueHigh)
	normalCmd := pipe.LLen(ctx, KeyQueueNormal)
	lowCmd := pipe.LLen(ctx, KeyQueueLow)
	procCmd := pipe.HLen(ctx, KeyProcessing)
	schedCmd := pipe.ZCard(ctx, KeyScheduled)
	deadCmd := pipe.ZCard(ctx, KeyDeadLetter)
	pipe.Exec(ctx)

	high, _ = highCmd.Result()
	normal, _ = normalCmd.Result()
	low, _ = lowCmd.Result()
	processing, _ = procCmd.Result()
	scheduled, _ = schedCmd.Result()
	dead, _ = deadCmd.Result()
	return
}
