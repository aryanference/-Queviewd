// Package metrics provides lock-free atomic counters for tracking job outcomes.
// All fields use sync/atomic types so concurrent worker goroutines can update
// them without locks or race conditions.
//
// Copyright (c) 2026 Aryan. All rights reserved.
// Project: Queviewd
package metrics

import (
	"sync/atomic"
	"time"
)

// Collector holds all runtime counters for the worker service.
type Collector struct {
	// JobsDone is the total number of jobs that completed successfully.
	JobsDone atomic.Int64
	// JobsFailed is the number of jobs that exhausted all retries and were
	// moved to the Dead Letter Queue.
	JobsFailed atomic.Int64
	// JobsRetried is the cumulative count of retry attempts across all jobs.
	JobsRetried atomic.Int64

	startTime time.Time
}

// New creates a new Collector and records the startup time for uptime tracking.
func New() *Collector {
	return &Collector{startTime: time.Now()}
}

// UptimeSeconds returns how many seconds the worker has been running.
func (c *Collector) UptimeSeconds() int64 {
	return int64(time.Since(c.startTime).Seconds())
}
