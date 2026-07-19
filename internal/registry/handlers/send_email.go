// send_email handler — registered at HIGH priority.
// Simulates sending a transactional email (welcome email, password reset, etc.)
// This is marked high-priority because the user is actively waiting for it.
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
	registry.Register("send_email", handleSendEmail)
}

func handleSendEmail(ctx context.Context, payload map[string]interface{}) error {
	// --- Validate required fields ---
	to, ok := payload["to"].(string)
	if !ok || strings.TrimSpace(to) == "" {
		return fmt.Errorf("send_email: payload missing required field 'to' (string)")
	}
	if !strings.Contains(to, "@") {
		return fmt.Errorf("send_email: 'to' field %q does not look like an email address", to)
	}

	subject, _ := payload["subject"].(string)
	if strings.TrimSpace(subject) == "" {
		subject = "(no subject)"
	}

	body, _ := payload["body"].(string)

	// --- Guard against context cancellation (e.g. graceful shutdown) ---
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
	}

	// --- Simulate SMTP call (200ms) ---
	time.Sleep(200 * time.Millisecond)

	fmt.Printf(
		"[send_email] ✉  to=%q  subject=%q  body_len=%d\n",
		to, subject, len(body),
	)
	return nil
}
