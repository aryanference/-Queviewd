// resize_image handler — registered at NORMAL priority.
// Simulates resizing an image to specified dimensions.
// Normal priority: user-facing but not blocking the current request.
//
// Copyright (c) 2026 Aryan. All rights reserved.
// Project: Queviewd
package handlers

import (
	"context"
	"fmt"
	"time"

	"queviewd/internal/registry"
)

func init() {
	registry.Register("resize_image", handleResizeImage)
}

func handleResizeImage(ctx context.Context, payload map[string]interface{}) error {
	// --- Validate required fields ---
	// Dimensions may come in as float64 from JSON unmarshaling.
	newX, errX := toPositiveFloat(payload, "new_x")
	newY, errY := toPositiveFloat(payload, "new_y")
	if errX != nil {
		return fmt.Errorf("resize_image: %w", errX)
	}
	if errY != nil {
		return fmt.Errorf("resize_image: %w", errY)
	}

	src, _ := payload["src"].(string)
	format, _ := payload["format"].(string)
	if format == "" {
		format = "jpeg"
	}

	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
	}

	// Simulate image processing (150ms — faster than PDF generation)
	time.Sleep(150 * time.Millisecond)

	fmt.Printf(
		"[resize_image] 🖼  src=%q  target=%dx%d  format=%s\n",
		src, int(newX), int(newY), format,
	)
	return nil
}

// toPositiveFloat extracts a positive number from a JSON payload field.
// JSON numbers unmarshal as float64, so we accept float64 and int alike.
func toPositiveFloat(payload map[string]interface{}, key string) (float64, error) {
	v, ok := payload[key]
	if !ok || v == nil {
		return 0, fmt.Errorf("missing required field %q", key)
	}
	switch n := v.(type) {
	case float64:
		if n <= 0 {
			return 0, fmt.Errorf("field %q must be a positive number, got %v", key, n)
		}
		return n, nil
	case int:
		if n <= 0 {
			return 0, fmt.Errorf("field %q must be a positive number, got %v", key, n)
		}
		return float64(n), nil
	default:
		return 0, fmt.Errorf("field %q must be a number, got %T", key, v)
	}
}
