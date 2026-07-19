// Package job defines the core data types used throughout Queviewd.
//
// Copyright (c) 2026 Aryan. All rights reserved.
// Project: Queviewd
package job

import "time"

// Priority controls which queue a job lands in and how quickly it is processed.
// Workers always drain the high-priority queue before lower ones.
type Priority int

const (
	PriorityHigh   Priority = 3 // e.g. send_email — user is waiting
	PriorityNormal Priority = 2 // e.g. resize_image — user-facing but not urgent
	PriorityLow    Priority = 1 // e.g. generate_pdf — background work
)

// String returns a human-readable name for a Priority level.
func (p Priority) String() string {
	switch p {
	case PriorityHigh:
		return "high"
	case PriorityNormal:
		return "normal"
	case PriorityLow:
		return "low"
	default:
		return "unknown"
	}
}

// PriorityFromType maps known task types to their default priority.
// These can always be overridden per-request via the EnqueueRequest.Priority field.
var PriorityFromType = map[string]Priority{
	"send_email":   PriorityHigh,
	"resize_image": PriorityNormal,
	"generate_pdf": PriorityLow,
}

// Job is the core unit of work in Queviewd. It carries everything the worker
// needs to execute the task, track retries, and log the outcome.
type Job struct {
	// ID is a UUID assigned at enqueue time. Every log line includes this.
	ID string `json:"id"`
	// Type identifies which handler will process this job (e.g. "send_email").
	Type string `json:"type"`
	// Payload is the free-form data the handler needs to do its work.
	Payload map[string]interface{} `json:"payload"`
	// Priority determines which Redis queue this job lands in.
	Priority Priority `json:"priority"`
	// MaxRetries is the maximum number of execution attempts before the job
	// is moved to the Dead Letter Queue.
	MaxRetries int `json:"max_retries"`
	// Attempt is the zero-indexed count of how many times we have tried this job.
	Attempt int `json:"attempt"`
	// NextRunAt is the earliest time this job may be dequeued. Used for backoff.
	NextRunAt time.Time `json:"next_run_at"`
	// EnqueuedAt is when the job was first submitted.
	EnqueuedAt time.Time `json:"enqueued_at"`
	// LastError stores the most recent failure message for DLQ diagnostics.
	LastError string `json:"last_error,omitempty"`
}

// -------------------------------------------------------------------
// HTTP request/response types
// -------------------------------------------------------------------

// EnqueueRequest is the JSON body accepted by POST /enqueue and POST /schedule.
type EnqueueRequest struct {
	// Type is required and must match a registered handler.
	Type string `json:"type"`
	// Payload is the handler-specific data.
	Payload map[string]interface{} `json:"payload"`
	// MaxRetries overrides the server default. 0 means use the default.
	MaxRetries int `json:"max_retries,omitempty"`
	// Priority optionally overrides the default priority for this task type.
	// 1 = low, 2 = normal, 3 = high.
	Priority *Priority `json:"priority,omitempty"`
	// RunAt schedules the job for a future time (ISO 8601). Required for /schedule.
	RunAt *time.Time `json:"run_at,omitempty"`
}

// EnqueueResponse is returned after a successful enqueue or schedule.
type EnqueueResponse struct {
	JobID        string     `json:"job_id"`
	Type         string     `json:"type"`
	Priority     string     `json:"priority"`
	QueuedAt     time.Time  `json:"queued_at"`
	ScheduledFor *time.Time `json:"scheduled_for,omitempty"`
	Message      string     `json:"message"`
}

// Metrics is returned by GET /metrics on the worker service.
type Metrics struct {
	QueueDepthHigh   int64  `json:"queue_depth_high"`
	QueueDepthNormal int64  `json:"queue_depth_normal"`
	QueueDepthLow    int64  `json:"queue_depth_low"`
	ProcessingCount  int64  `json:"processing_count"`
	ScheduledCount   int64  `json:"scheduled_count"`
	DeadLetterCount  int64  `json:"dead_letter_count"`
	JobsDone         int64  `json:"jobs_done"`
	JobsFailed       int64  `json:"jobs_failed"`
	JobsRetried      int64  `json:"jobs_retried"`
	UptimeSeconds    int64  `json:"uptime_seconds"`
	RegisteredTypes  []string `json:"registered_task_types"`
}
