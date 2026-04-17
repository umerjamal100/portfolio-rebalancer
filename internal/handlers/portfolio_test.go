package handlers

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"portfolio-rebalancer/internal/models"
	"portfolio-rebalancer/internal/storage"
)

// fakeStore is an in-memory Store used to test handlers without Elasticsearch.
type fakeStore struct {
	portfolios   map[string]models.Portfolio
	savedTxs     [][]models.RebalanceTransaction
	failOnSave   bool
	failOnGet    bool
	notFoundUser string
}

func newFakeStore() *fakeStore {
	return &fakeStore{portfolios: map[string]models.Portfolio{}}
}

func (f *fakeStore) SavePortfolio(_ context.Context, p models.Portfolio) error {
	if f.failOnSave {
		return fmt.Errorf("boom")
	}
	f.portfolios[p.UserID] = p
	return nil
}

func (f *fakeStore) GetPortfolio(_ context.Context, userID string) (*models.Portfolio, error) {
	if f.failOnGet {
		return nil, fmt.Errorf("boom")
	}
	if userID == f.notFoundUser {
		return nil, storage.ErrNotFound
	}
	p, ok := f.portfolios[userID]
	if !ok {
		return nil, storage.ErrNotFound
	}
	return &p, nil
}

func (f *fakeStore) SaveRebalanceTransactions(_ context.Context, txs []models.RebalanceTransaction) error {
	f.savedTxs = append(f.savedTxs, txs)
	return nil
}

// fakePublisher records what was published and can be forced to fail.
type fakePublisher struct {
	messages []publishedMessage
	fail     bool
}

type publishedMessage struct {
	Key     string
	Payload []byte
}

func (f *fakePublisher) Publish(_ context.Context, key string, payload []byte) error {
	if f.fail {
		return fmt.Errorf("kafka down")
	}
	f.messages = append(f.messages, publishedMessage{Key: key, Payload: append([]byte(nil), payload...)})
	return nil
}

func newTestServer(store storage.Store, pub Publisher) *Server {
	return &Server{
		Store: store,
		Pub:   pub,
		Now:   func() time.Time { return time.Date(2025, 1, 1, 12, 0, 0, 0, time.UTC) },
	}
}

func TestCreatePortfolio_HappyPath(t *testing.T) {
	store := newFakeStore()
	srv := newTestServer(store, &fakePublisher{})

	body := `{"user_id":"1","allocation":{"stocks":60,"bonds":30,"gold":10}}`
	req := httptest.NewRequest(http.MethodPost, "/portfolio", strings.NewReader(body))
	rr := httptest.NewRecorder()
	srv.handlePortfolio(rr, req)

	if rr.Code != http.StatusCreated {
		t.Fatalf("status=%d body=%s", rr.Code, rr.Body.String())
	}
	stored, ok := store.portfolios["1"]
	if !ok {
		t.Fatal("portfolio was not persisted")
	}
	if stored.OriginalAllocation["stocks"] != 60 {
		t.Errorf("original allocation not captured: %+v", stored.OriginalAllocation)
	}
	if stored.CreatedAt.IsZero() || stored.UpdatedAt.IsZero() {
		t.Errorf("timestamps not set")
	}
}

func TestCreatePortfolio_RePostPreservesOriginal(t *testing.T) {
	// Regression test: re-POSTing must NOT silently reset OriginalAllocation.
	store := newFakeStore()
	srv := newTestServer(store, &fakePublisher{})

	first := httptest.NewRequest(http.MethodPost, "/portfolio",
		strings.NewReader(`{"user_id":"1","allocation":{"stocks":60,"bonds":30,"gold":10}}`))
	srv.handlePortfolio(httptest.NewRecorder(), first)

	// Simulate a subsequent /rebalance run: the current allocation has drifted.
	stored := store.portfolios["1"]
	stored.Allocation = map[string]float64{"stocks": 70, "bonds": 20, "gold": 10}
	store.portfolios["1"] = stored

	// User re-POSTs without original_allocation. This must not clobber the target.
	second := httptest.NewRequest(http.MethodPost, "/portfolio",
		strings.NewReader(`{"user_id":"1","allocation":{"stocks":50,"bonds":30,"gold":20}}`))
	rr := httptest.NewRecorder()
	srv.handlePortfolio(rr, second)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200 on update, got %d: %s", rr.Code, rr.Body.String())
	}
	after := store.portfolios["1"]
	if after.OriginalAllocation["stocks"] != 60 || after.OriginalAllocation["bonds"] != 30 || after.OriginalAllocation["gold"] != 10 {
		t.Errorf("OriginalAllocation was reset; got %+v", after.OriginalAllocation)
	}
	if after.Allocation["stocks"] != 50 {
		t.Errorf("current Allocation was not updated; got %+v", after.Allocation)
	}
	if !after.CreatedAt.Equal(stored.CreatedAt) {
		t.Errorf("CreatedAt should be preserved across updates")
	}
}

func TestCreatePortfolio_BadJSON(t *testing.T) {
	srv := newTestServer(newFakeStore(), &fakePublisher{})
	req := httptest.NewRequest(http.MethodPost, "/portfolio", strings.NewReader("not-json"))
	rr := httptest.NewRecorder()
	srv.handlePortfolio(rr, req)
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d: %s", rr.Code, rr.Body.String())
	}
}

func TestCreatePortfolio_ValidationFailures(t *testing.T) {
	cases := []struct {
		name string
		body string
	}{
		{"missing user_id", `{"allocation":{"stocks":100}}`},
		{"empty allocation", `{"user_id":"1","allocation":{}}`},
		{"sum not 100", `{"user_id":"1","allocation":{"stocks":50,"bonds":30}}`},
		{"negative pct", `{"user_id":"1","allocation":{"stocks":110,"bonds":-10}}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := newTestServer(newFakeStore(), &fakePublisher{})
			req := httptest.NewRequest(http.MethodPost, "/portfolio", strings.NewReader(tc.body))
			rr := httptest.NewRecorder()
			srv.handlePortfolio(rr, req)
			if rr.Code != http.StatusBadRequest {
				t.Fatalf("expected 400, got %d body=%s", rr.Code, rr.Body.String())
			}
		})
	}
}

func TestCreatePortfolio_StoreError(t *testing.T) {
	store := newFakeStore()
	store.failOnSave = true
	srv := newTestServer(store, &fakePublisher{})
	req := httptest.NewRequest(http.MethodPost, "/portfolio",
		strings.NewReader(`{"user_id":"1","allocation":{"stocks":100}}`))
	rr := httptest.NewRecorder()
	srv.handlePortfolio(rr, req)
	if rr.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500, got %d", rr.Code)
	}
}

func TestGetPortfolio(t *testing.T) {
	store := newFakeStore()
	store.portfolios["1"] = models.Portfolio{UserID: "1", Allocation: map[string]float64{"stocks": 100}}
	srv := newTestServer(store, &fakePublisher{})

	req := httptest.NewRequest(http.MethodGet, "/portfolio?user_id=1", nil)
	rr := httptest.NewRecorder()
	srv.handlePortfolio(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", rr.Code, rr.Body.String())
	}

	req = httptest.NewRequest(http.MethodGet, "/portfolio", nil)
	rr = httptest.NewRecorder()
	srv.handlePortfolio(rr, req)
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for missing user_id, got %d", rr.Code)
	}

	req = httptest.NewRequest(http.MethodGet, "/portfolio?user_id=unknown", nil)
	rr = httptest.NewRecorder()
	srv.handlePortfolio(rr, req)
	if rr.Code != http.StatusNotFound {
		t.Fatalf("expected 404, got %d", rr.Code)
	}
}

func TestHandlePortfolio_MethodNotAllowed(t *testing.T) {
	srv := newTestServer(newFakeStore(), &fakePublisher{})
	req := httptest.NewRequest(http.MethodDelete, "/portfolio", nil)
	rr := httptest.NewRecorder()
	srv.handlePortfolio(rr, req)
	if rr.Code != http.StatusMethodNotAllowed {
		t.Fatalf("expected 405, got %d", rr.Code)
	}
}

func TestRebalance_Publishes202(t *testing.T) {
	pub := &fakePublisher{}
	srv := newTestServer(newFakeStore(), pub)

	body := `{"user_id":"1","new_allocation":{"stocks":70,"bonds":20,"gold":10}}`
	req := httptest.NewRequest(http.MethodPost, "/rebalance", strings.NewReader(body))
	rr := httptest.NewRecorder()
	srv.handleRebalance(rr, req)

	if rr.Code != http.StatusAccepted {
		t.Fatalf("status=%d body=%s", rr.Code, rr.Body.String())
	}
	if len(pub.messages) != 1 {
		t.Fatalf("expected 1 message, got %d", len(pub.messages))
	}
	if pub.messages[0].Key != "1" {
		t.Errorf("expected key=1 (user), got %q", pub.messages[0].Key)
	}
	var envelope models.RebalanceRequest
	if err := json.Unmarshal(pub.messages[0].Payload, &envelope); err != nil {
		t.Fatalf("payload not valid envelope: %v", err)
	}
	if envelope.UserID != "1" || envelope.RequestID == "" {
		t.Errorf("bad envelope: %+v", envelope)
	}
	if len(envelope.RequestID) != 32 {
		// 16 random bytes, hex-encoded.
		t.Errorf("request id should be 32 hex chars, got %q", envelope.RequestID)
	}
	if envelope.NewAllocation["stocks"] != 70 {
		t.Errorf("allocation not forwarded: %+v", envelope.NewAllocation)
	}
}

func TestRebalance_PublisherFailure(t *testing.T) {
	pub := &fakePublisher{fail: true}
	srv := newTestServer(newFakeStore(), pub)

	body := `{"user_id":"1","new_allocation":{"stocks":100}}`
	req := httptest.NewRequest(http.MethodPost, "/rebalance", strings.NewReader(body))
	rr := httptest.NewRecorder()
	srv.handleRebalance(rr, req)
	if rr.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503, got %d", rr.Code)
	}
}

func TestRebalance_Validation(t *testing.T) {
	srv := newTestServer(newFakeStore(), &fakePublisher{})
	req := httptest.NewRequest(http.MethodPost, "/rebalance",
		strings.NewReader(`{"user_id":"","new_allocation":{"stocks":100}}`))
	rr := httptest.NewRecorder()
	srv.handleRebalance(rr, req)
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", rr.Code)
	}
}
