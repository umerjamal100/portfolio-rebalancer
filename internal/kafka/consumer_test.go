package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"portfolio-rebalancer/internal/models"
	"portfolio-rebalancer/internal/storage"

	segkafka "github.com/segmentio/kafka-go"
)

// fakeStore is an in-memory Store implementation for testing the consumer
// without needing a real Elasticsearch instance.
type fakeStore struct {
	portfolios map[string]models.Portfolio
	savedTxs   [][]models.RebalanceTransaction

	saveTxErr       error
	transientGetErr error // return this on next GetPortfolio then clear
	missingUser     string
}

func newFakeStore() *fakeStore {
	return &fakeStore{portfolios: map[string]models.Portfolio{}}
}

func (f *fakeStore) SavePortfolio(_ context.Context, p models.Portfolio) error {
	f.portfolios[p.UserID] = p
	return nil
}

func (f *fakeStore) GetPortfolio(_ context.Context, userID string) (*models.Portfolio, error) {
	if f.transientGetErr != nil {
		err := f.transientGetErr
		f.transientGetErr = nil
		return nil, err
	}
	if userID == f.missingUser {
		return nil, storage.ErrNotFound
	}
	p, ok := f.portfolios[userID]
	if !ok {
		return nil, storage.ErrNotFound
	}
	return &p, nil
}

func (f *fakeStore) SaveRebalanceTransactions(_ context.Context, txs []models.RebalanceTransaction) error {
	if f.saveTxErr != nil {
		return f.saveTxErr
	}
	cp := make([]models.RebalanceTransaction, len(txs))
	copy(cp, txs)
	f.savedTxs = append(f.savedTxs, cp)
	return nil
}

func newTestConsumer(store storage.Store) *Consumer {
	return &Consumer{
		store:     store,
		maxRetry:  3,
		baseDelay: time.Millisecond, // fast tests
	}
}

func msgFor(t *testing.T, req models.RebalanceRequest) segkafka.Message {
	t.Helper()
	b, err := json.Marshal(req)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	return segkafka.Message{Key: []byte(req.UserID), Value: b}
}

func TestHandleMessage_HappyPath(t *testing.T) {
	store := newFakeStore()
	store.portfolios["1"] = models.Portfolio{
		UserID:             "1",
		OriginalAllocation: map[string]float64{"stocks": 60, "bonds": 30, "gold": 10},
		Allocation:         map[string]float64{"stocks": 60, "bonds": 30, "gold": 10},
	}
	c := newTestConsumer(store)

	req := models.RebalanceRequest{
		RequestID:     "req-1",
		UserID:        "1",
		NewAllocation: map[string]float64{"stocks": 70, "bonds": 20, "gold": 10},
	}
	if err := c.handleMessage(context.Background(), msgFor(t, req)); err != nil {
		t.Fatalf("handle: %v", err)
	}

	if len(store.savedTxs) != 1 || len(store.savedTxs[0]) != 2 {
		t.Fatalf("expected 1 batch of 2 transactions, got %+v", store.savedTxs)
	}

	stored := store.portfolios["1"]
	if stored.Allocation["stocks"] != 70 {
		t.Errorf("portfolio.Allocation not updated to drifted values, got %+v", stored.Allocation)
	}
	if stored.OriginalAllocation["stocks"] != 60 {
		t.Errorf("OriginalAllocation was mutated! got %+v", stored.OriginalAllocation)
	}
}

func TestHandleMessage_NoDriftProducesNoTxs(t *testing.T) {
	store := newFakeStore()
	alloc := map[string]float64{"stocks": 60, "bonds": 40}
	store.portfolios["1"] = models.Portfolio{UserID: "1", OriginalAllocation: alloc, Allocation: alloc}
	c := newTestConsumer(store)

	req := models.RebalanceRequest{RequestID: "r", UserID: "1", NewAllocation: alloc}
	if err := c.handleMessage(context.Background(), msgFor(t, req)); err != nil {
		t.Fatalf("handle: %v", err)
	}
	if len(store.savedTxs) != 0 {
		t.Errorf("expected no tx batches, got %+v", store.savedTxs)
	}
}

func TestHandleMessage_PermanentErrors(t *testing.T) {
	cases := []struct {
		name    string
		msg     segkafka.Message
		wantSub string
		setup   func(*fakeStore)
	}{
		{
			name:    "invalid json",
			msg:     segkafka.Message{Value: []byte("not-json")},
			wantSub: "decode",
		},
		{
			name:    "missing user_id",
			msg:     mustMarshal(t, models.RebalanceRequest{RequestID: "x", NewAllocation: map[string]float64{"s": 100}}),
			wantSub: "user_id",
		},
		{
			name:    "missing new_allocation",
			msg:     mustMarshal(t, models.RebalanceRequest{RequestID: "x", UserID: "1"}),
			wantSub: "new_allocation",
		},
		{
			name:    "user not found",
			msg:     mustMarshal(t, models.RebalanceRequest{RequestID: "x", UserID: "ghost", NewAllocation: map[string]float64{"s": 100}}),
			wantSub: "no portfolio",
			setup:   func(f *fakeStore) { f.missingUser = "ghost" },
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := newFakeStore()
			if tc.setup != nil {
				tc.setup(store)
			}
			c := newTestConsumer(store)
			err := c.handleMessage(context.Background(), tc.msg)
			if err == nil {
				t.Fatalf("expected error")
			}
			if !errors.Is(err, ErrPermanent) {
				t.Errorf("expected ErrPermanent, got %v", err)
			}
			if !strings.Contains(err.Error(), tc.wantSub) {
				t.Errorf("error %q missing substring %q", err, tc.wantSub)
			}
		})
	}
}

func TestProcessWithRetry_PermanentSkipsRetries(t *testing.T) {
	store := newFakeStore()
	c := newTestConsumer(store)

	msg := segkafka.Message{Value: []byte("not-json")}
	start := time.Now()
	err := c.processWithRetry(context.Background(), msg)
	elapsed := time.Since(start)

	if err == nil || !errors.Is(err, ErrPermanent) {
		t.Fatalf("expected permanent err, got %v", err)
	}
	// With maxRetry=3 and baseDelay=1ms, retrying would take ~3ms.
	// Permanent should return in <1ms, so assert well under the worst case.
	if elapsed > 50*time.Millisecond {
		t.Errorf("permanent error took too long (%v), retries not skipped", elapsed)
	}
}

func TestProcessWithRetry_TransientRecovers(t *testing.T) {
	store := newFakeStore()
	store.portfolios["1"] = models.Portfolio{
		UserID:             "1",
		OriginalAllocation: map[string]float64{"stocks": 100},
		Allocation:         map[string]float64{"stocks": 100},
	}
	// First call fails with a transient (not permanent) error, second succeeds.
	store.transientGetErr = fmt.Errorf("temporary network blip")
	c := newTestConsumer(store)

	req := models.RebalanceRequest{RequestID: "r", UserID: "1", NewAllocation: map[string]float64{"stocks": 100}}
	if err := c.processWithRetry(context.Background(), msgFor(t, req)); err != nil {
		t.Fatalf("expected recovery, got %v", err)
	}
}

func mustMarshal(t *testing.T, req models.RebalanceRequest) segkafka.Message {
	t.Helper()
	b, err := json.Marshal(req)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	return segkafka.Message{Value: b, Key: []byte(req.UserID)}
}
