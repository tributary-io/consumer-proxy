package main

import (
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"sync/atomic"
)

// Message represents a received webhook message
type Message struct {
	Topic     string            `json:"topic"`
	Partition int32             `json:"partition"`
	Offset    int64             `json:"offset"`
	Key       string            `json:"key,omitempty"`
	Value     json.RawMessage   `json:"value"`
	Headers   map[string]string `json:"headers,omitempty"`
	Timestamp int64             `json:"timestamp"`
}

var (
	messageCount int64
	successCount int64
	failCount    int64
)

func main() {
	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}

	http.HandleFunc("/webhook", webhookHandler)
	http.HandleFunc("/health", healthHandler)
	http.HandleFunc("/stats", statsHandler)

	log.Printf("Test webhook server starting on port %s", port)
	log.Printf("Endpoints:")
	log.Printf("  POST /webhook  - Receive webhook messages")
	log.Printf("  GET  /health   - Health check")
	log.Printf("  GET  /stats    - Message statistics")

	if err := http.ListenAndServe(":"+port, nil); err != nil {
		log.Fatalf("Server failed: %v", err)
	}
}

func webhookHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	body, err := io.ReadAll(r.Body)
	if err != nil {
		atomic.AddInt64(&failCount, 1)
		http.Error(w, "Failed to read body", http.StatusBadRequest)
		return
	}
	defer r.Body.Close()

	// Try to parse as single message
	var msg Message
	if err := json.Unmarshal(body, &msg); err == nil && msg.Topic != "" {
		atomic.AddInt64(&messageCount, 1)
		atomic.AddInt64(&successCount, 1)
		
		log.Printf("[WEBHOOK] Received message: topic=%s, partition=%d, offset=%d, key=%s",
			msg.Topic, msg.Partition, msg.Offset, msg.Key)
		
		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(map[string]string{
			"status": "received",
			"type":   "single",
		})
		return
	}

	// Try to parse as batch
	var msgs []Message
	if err := json.Unmarshal(body, &msgs); err == nil {
		atomic.AddInt64(&messageCount, int64(len(msgs)))
		atomic.AddInt64(&successCount, int64(len(msgs)))
		
		log.Printf("[WEBHOOK] Received batch of %d messages", len(msgs))
		
		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(map[string]interface{}{
			"status":       "received",
			"type":         "batch",
			"messageCount": len(msgs),
		})
		return
	}

	// Could not parse
	atomic.AddInt64(&failCount, 1)
	log.Printf("[WEBHOOK] Failed to parse message: %s", string(body))
	http.Error(w, "Invalid message format", http.StatusBadRequest)
}

func healthHandler(w http.ResponseWriter, r *http.Request) {
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(map[string]string{
		"status": "healthy",
	})
}

func statsHandler(w http.ResponseWriter, r *http.Request) {
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(map[string]interface{}{
		"totalMessages": atomic.LoadInt64(&messageCount),
		"successCount":  atomic.LoadInt64(&successCount),
		"failCount":     atomic.LoadInt64(&failCount),
	})
}
