// Package middleware provides HTTP middleware for the Queviewd producer service.
//
// Copyright (c) 2026 Aryan. All rights reserved.
// Project: Queviewd
package middleware

import (
	"encoding/json"
	"net/http"
)

// APIKeyAuth wraps an http.HandlerFunc with X-Api-Key authentication.
// If apiKey is empty (not configured), authentication is skipped entirely —
// useful for local development without needing to set a key.
func APIKeyAuth(apiKey string, next http.HandlerFunc) http.HandlerFunc {
	if apiKey == "" {
		// Auth not configured — pass through (log a hint at startup)
		return next
	}
	return func(w http.ResponseWriter, r *http.Request) {
		provided := r.Header.Get("X-Api-Key")
		if provided == "" {
			writeError(w, "missing X-Api-Key header", http.StatusUnauthorized)
			return
		}
		if provided != apiKey {
			writeError(w, "invalid API key", http.StatusForbidden)
			return
		}
		next(w, r)
	}
}

func writeError(w http.ResponseWriter, msg string, code int) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(map[string]string{"error": msg})
}
