// Package handlers wires HTTP endpoints to the storage and publisher
// interfaces. Handlers take their dependencies via the Server struct so they
// are fully testable with fakes - no real Elasticsearch or Kafka needed.
package handlers

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"time"

	"portfolio-rebalancer/internal/models"
	"portfolio-rebalancer/internal/storage"
)

// Publisher is the minimum surface handlers need from the Kafka producer.
type Publisher interface {
	Publish(ctx context.Context, key string, payload []byte) error
}

// Server groups HTTP handlers with their dependencies so they can be injected
// in tests.
type Server struct {
	Store storage.Store
	Pub   Publisher
	Now   func() time.Time // swappable for deterministic tests
}

// NewServer builds a Server with safe defaults.
func NewServer(store storage.Store, pub Publisher) *Server {
	return &Server{Store: store, Pub: pub, Now: func() time.Time { return time.Now().UTC() }}
}

// Routes registers the API endpoints on the given mux.
func (s *Server) Routes(mux *http.ServeMux) {
	mux.HandleFunc("/portfolio", s.handlePortfolio)
	mux.HandleFunc("/rebalance", s.handleRebalance)
	mux.HandleFunc("/healthz", s.handleHealth)
}

func (s *Server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(`{"status":"ok"}`))
}

// handlePortfolio serves both GET (fetch by user_id) and POST (create/update)
// so the API is self-contained for evaluation.
func (s *Server) handlePortfolio(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodPost:
		s.createPortfolio(w, r)
	case http.MethodGet:
		s.getPortfolio(w, r)
	default:
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
	}
}

// createPortfolio is upsert-safe: a re-POST for an existing user preserves
// the stored OriginalAllocation (the immutable target) and only updates the
// current Allocation + UpdatedAt. This prevents clients from silently
// redefining their rebalance target by re-sending the request.
func (s *Server) createPortfolio(w http.ResponseWriter, r *http.Request) {
	var p models.Portfolio
	if err := json.NewDecoder(r.Body).Decode(&p); err != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid JSON: %v", err))
		return
	}
	if err := p.Validate(); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	existing, err := s.Store.GetPortfolio(r.Context(), p.UserID)
	if err != nil && !errors.Is(err, storage.ErrNotFound) {
		log.Printf("lookup portfolio failed: %v", err)
		writeError(w, http.StatusInternalServerError, "failed to check existing portfolio")
		return
	}

	now := s.Now()
	status := http.StatusCreated
	if existing != nil {
		// Preserve immutable target and created_at across updates.
		p.OriginalAllocation = existing.OriginalAllocation
		p.CreatedAt = existing.CreatedAt
		status = http.StatusOK
	} else {
		p.OriginalAllocation = cloneAllocation(p.Allocation)
		p.CreatedAt = now
	}
	p.UpdatedAt = now

	if err := s.Store.SavePortfolio(r.Context(), p); err != nil {
		log.Printf("save portfolio failed: %v", err)
		writeError(w, http.StatusInternalServerError, "failed to save portfolio")
		return
	}
	writeJSON(w, status, p)
}

func (s *Server) getPortfolio(w http.ResponseWriter, r *http.Request) {
	userID := r.URL.Query().Get("user_id")
	if userID == "" {
		writeError(w, http.StatusBadRequest, "user_id query param required")
		return
	}
	p, err := s.Store.GetPortfolio(r.Context(), userID)
	if err != nil {
		if errors.Is(err, storage.ErrNotFound) {
			writeError(w, http.StatusNotFound, "portfolio not found")
			return
		}
		log.Printf("get portfolio failed: %v", err)
		writeError(w, http.StatusInternalServerError, "failed to fetch portfolio")
		return
	}
	writeJSON(w, http.StatusOK, p)
}

// handleRebalance accepts a drifted allocation from the upstream provider,
// enqueues the job on Kafka, and returns 202. The actual transaction
// generation happens asynchronously in the consumer so a burst of provider
// calls doesn't overwhelm Elasticsearch.
func (s *Server) handleRebalance(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	var req models.UpdatedPortfolio
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid JSON: %v", err))
		return
	}
	if err := req.Validate(); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	requestID, err := newRequestID()
	if err != nil {
		log.Printf("generate request id: %v", err)
		writeError(w, http.StatusInternalServerError, "failed to generate request id")
		return
	}
	envelope := models.RebalanceRequest{
		RequestID:     requestID,
		UserID:        req.UserID,
		NewAllocation: req.NewAllocation,
		EnqueuedAt:    s.Now(),
	}
	payload, marshalErr := json.Marshal(envelope)
	if marshalErr != nil {
		writeError(w, http.StatusInternalServerError, "failed to encode request")
		return
	}

	if s.Pub == nil {
		writeError(w, http.StatusServiceUnavailable, "publisher not available")
		return
	}
	if err := s.Pub.Publish(r.Context(), req.UserID, payload); err != nil {
		log.Printf("publish rebalance failed: %v", err)
		writeError(w, http.StatusServiceUnavailable, "failed to enqueue rebalance")
		return
	}

	writeJSON(w, http.StatusAccepted, map[string]string{
		"request_id": requestID,
		"status":     "queued",
	})
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

func cloneAllocation(a map[string]float64) map[string]float64 {
	out := make(map[string]float64, len(a))
	for k, v := range a {
		out[k] = v
	}
	return out
}

// newRequestID returns a 128-bit random hex string. crypto/rand gives us
// collision resistance without a uuid dependency.
func newRequestID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}
