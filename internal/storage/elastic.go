// Package storage wraps the Elasticsearch client used to persist portfolios
// and rebalance transactions. The Store interface lets callers (handlers,
// consumer) depend on behaviour rather than the concrete ES client, which
// keeps them trivially unit-testable with fakes.
package storage

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"strings"
	"time"

	"portfolio-rebalancer/internal/models"

	"github.com/elastic/go-elasticsearch/v8"
	"github.com/elastic/go-elasticsearch/v8/esapi"
)

const (
	IndexPortfolios            = "portfolios"
	IndexRebalanceTransactions = "rebalance_transactions"
)

// Store is the persistence surface the rest of the app depends on.
type Store interface {
	SavePortfolio(ctx context.Context, p models.Portfolio) error
	GetPortfolio(ctx context.Context, userID string) (*models.Portfolio, error)
	SaveRebalanceTransactions(ctx context.Context, txs []models.RebalanceTransaction) error
}

// ESStore is the Elasticsearch-backed implementation of Store.
type ESStore struct {
	client *elasticsearch.Client
}

// NewESStore dials Elasticsearch with retries. The retry loop keeps the API
// boot-up resilient to the order containers come online in docker compose.
func NewESStore(ctx context.Context, url string) (*ESStore, error) {
	cfg := elasticsearch.Config{Addresses: []string{url}}

	var lastErr error
	for i := 1; i <= 10; i++ {
		client, err := elasticsearch.NewClient(cfg)
		if err != nil {
			lastErr = err
		} else if _, err := client.Info(); err != nil {
			lastErr = err
		} else {
			log.Println("Connected to Elasticsearch")
			return &ESStore{client: client}, nil
		}
		log.Printf("Elasticsearch not ready (%d/10): %v", i, lastErr)
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(3 * time.Second):
		}
	}
	return nil, fmt.Errorf("elasticsearch unavailable: %w", lastErr)
}

// EnsureIndices is idempotent: it creates the portfolios and
// rebalance_transactions indices with basic mappings if they don't exist.
func (s *ESStore) EnsureIndices(ctx context.Context) error {
	indices := map[string]string{
		IndexPortfolios: `{
			"mappings": {
				"properties": {
					"user_id":              {"type":"keyword"},
					"allocation":           {"type":"object", "dynamic": true},
					"original_allocation":  {"type":"object", "dynamic": true},
					"created_at":           {"type":"date"},
					"updated_at":           {"type":"date"}
				}
			}
		}`,
		IndexRebalanceTransactions: `{
			"mappings": {
				"properties": {
					"id":                {"type":"keyword"},
					"user_id":           {"type":"keyword"},
					"request_id":        {"type":"keyword"},
					"action":            {"type":"keyword"},
					"asset":             {"type":"keyword"},
					"rebalance_percent": {"type":"double"},
					"created_at":        {"type":"date"}
				}
			}
		}`,
	}
	for name, body := range indices {
		if err := s.ensureIndex(ctx, name, body); err != nil {
			return err
		}
	}
	return nil
}

func (s *ESStore) ensureIndex(ctx context.Context, name, body string) error {
	existsReq := esapi.IndicesExistsRequest{Index: []string{name}}
	res, err := existsReq.Do(ctx, s.client)
	if err != nil {
		return fmt.Errorf("check index %s: %w", name, err)
	}
	res.Body.Close()
	if res.StatusCode == 200 {
		return nil
	}

	createReq := esapi.IndicesCreateRequest{
		Index: name,
		Body:  strings.NewReader(body),
	}
	createRes, err := createReq.Do(ctx, s.client)
	if err != nil {
		return fmt.Errorf("create index %s: %w", name, err)
	}
	defer createRes.Body.Close()
	if createRes.IsError() {
		return fmt.Errorf("create index %s: %s", name, createRes.String())
	}
	log.Printf("Created index %s", name)
	return nil
}

// SavePortfolio indexes a portfolio document keyed by user id so repeated
// writes for the same user naturally upsert.
func (s *ESStore) SavePortfolio(ctx context.Context, p models.Portfolio) error {
	body, err := json.Marshal(p)
	if err != nil {
		return err
	}
	req := esapi.IndexRequest{
		Index:      IndexPortfolios,
		DocumentID: p.UserID,
		Body:       bytes.NewReader(body),
		Refresh:    "false",
	}
	res, err := req.Do(ctx, s.client)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.IsError() {
		return fmt.Errorf("save portfolio: %s", res.String())
	}
	return nil
}

// GetPortfolio fetches a portfolio document. Returns ErrNotFound if the
// document does not exist so callers can distinguish "missing" from
// "transport error".
func (s *ESStore) GetPortfolio(ctx context.Context, userID string) (*models.Portfolio, error) {
	req := esapi.GetRequest{Index: IndexPortfolios, DocumentID: userID}
	res, err := req.Do(ctx, s.client)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	if res.StatusCode == 404 {
		return nil, ErrNotFound
	}
	if res.IsError() {
		return nil, fmt.Errorf("get portfolio: %s", res.String())
	}
	var esResp struct {
		Source models.Portfolio `json:"_source"`
	}
	if err := json.NewDecoder(res.Body).Decode(&esResp); err != nil {
		return nil, err
	}
	return &esResp.Source, nil
}

// SaveRebalanceTransactions bulk-indexes transactions in a single round
// trip. Deterministic doc IDs make bulk re-tries safe.
func (s *ESStore) SaveRebalanceTransactions(ctx context.Context, txs []models.RebalanceTransaction) error {
	if len(txs) == 0 {
		return nil
	}
	var buf bytes.Buffer
	for _, tx := range txs {
		meta := map[string]any{
			"index": map[string]string{
				"_index": IndexRebalanceTransactions,
				"_id":    tx.ID,
			},
		}
		metaBytes, err := json.Marshal(meta)
		if err != nil {
			return err
		}
		docBytes, err := json.Marshal(tx)
		if err != nil {
			return err
		}
		buf.Write(metaBytes)
		buf.WriteByte('\n')
		buf.Write(docBytes)
		buf.WriteByte('\n')
	}
	req := esapi.BulkRequest{Body: &buf, Refresh: "false"}
	res, err := req.Do(ctx, s.client)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.IsError() {
		body, _ := io.ReadAll(res.Body)
		return fmt.Errorf("bulk index transactions: %s", string(body))
	}
	var bulkResp struct {
		Errors bool `json:"errors"`
		Items  []map[string]struct {
			Status int             `json:"status"`
			Error  json.RawMessage `json:"error,omitempty"`
		} `json:"items"`
	}
	if err := json.NewDecoder(res.Body).Decode(&bulkResp); err != nil {
		return err
	}
	if bulkResp.Errors {
		for _, item := range bulkResp.Items {
			for _, v := range item {
				if v.Status >= 300 {
					return fmt.Errorf("bulk item error: status=%d err=%s", v.Status, string(v.Error))
				}
			}
		}
	}
	return nil
}

// ErrNotFound is returned by GetPortfolio when the user has no portfolio.
var ErrNotFound = fmt.Errorf("portfolio not found")
