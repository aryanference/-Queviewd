// Package registry is the handler registration system for Queviewd.
// Instead of a switch-case that must be edited to add a new task type,
// handlers self-register by calling Register in their init() functions.
// Adding a new task type is as simple as creating one new file.
//
// Copyright (c) 2026 Aryan. All rights reserved.
// Project: Queviewd
package registry

import (
	"context"
	"fmt"
	"sort"

	"queviewd/internal/job"
)

// HandlerFunc is the contract every task handler must satisfy.
// ctx carries cancellation (e.g. on graceful shutdown).
// payload is the free-form map from the Job — handlers should type-assert the
// fields they need and return a descriptive error if they are missing or invalid.
type HandlerFunc func(ctx context.Context, payload map[string]interface{}) error

var handlers = map[string]HandlerFunc{}

// Register associates taskType with handler h.
// Call this in the init() function of each handler file so that
// importing the handlers package with _ is all that is needed.
// Panics if the same type is registered twice (catches copy-paste mistakes).
func Register(taskType string, h HandlerFunc) {
	if _, exists := handlers[taskType]; exists {
		panic(fmt.Sprintf("queviewd/registry: duplicate registration for task type %q", taskType))
	}
	handlers[taskType] = h
}

// Execute looks up and runs the handler for j.Type.
// Returns an error if no handler is registered or if the handler itself fails.
func Execute(ctx context.Context, j job.Job) error {
	h, ok := handlers[j.Type]
	if !ok {
		return fmt.Errorf("no handler registered for task type %q — did you import the handlers package?", j.Type)
	}
	if j.Payload == nil {
		return fmt.Errorf("job %s has nil payload", j.ID)
	}
	return h(ctx, j.Payload)
}

// RegisteredTypes returns an alphabetically sorted list of all registered task types.
// Used by the /metrics endpoint so you can see what the worker knows about.
func RegisteredTypes() []string {
	names := make([]string, 0, len(handlers))
	for k := range handlers {
		names = append(names, k)
	}
	sort.Strings(names)
	return names
}
