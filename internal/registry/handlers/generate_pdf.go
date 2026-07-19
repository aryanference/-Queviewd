// generate_pdf handler — registered at LOW priority.
// Simulates generating a PDF document (reports, invoices, exports).
// Low priority: purely background work with no immediate user dependency.
//
// Copyright (c) 2026 Aryan. All rights reserved.
// Project: Queviewd
package handlers

import (
	"context"
	"fmt"
	"strings"
	"time"

	"queviewd/internal/registry"
)

func init() {
	registry.Register("generate_pdf", handleGeneratePDF)
}

func handleGeneratePDF(ctx context.Context, payload map[string]interface{}) error {
	// --- Validate ---
	template, _ := payload["template"].(string)
	if strings.TrimSpace(template) == "" {
		// Not fatal — use a default template
		template = "default"
	}

	outputPath, _ := payload["output_path"].(string)
	if strings.TrimSpace(outputPath) == "" {
		return fmt.Errorf("generate_pdf: payload missing required field 'output_path' (string)")
	}

	// Optional: data map passed to the template engine
	data, _ := payload["data"].(map[string]interface{})

	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
	}

	// Simulate PDF rendering — typically the heaviest of the three tasks (300ms)
	time.Sleep(300 * time.Millisecond)

	fmt.Printf(
		"[generate_pdf] 📄  template=%q  output=%q  data_keys=%d\n",
		template, outputPath, len(data),
	)
	return nil
}
