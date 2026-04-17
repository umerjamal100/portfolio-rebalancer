package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"time"

	"portfolio-rebalancer/internal/models"
	"portfolio-rebalancer/internal/services"
	"portfolio-rebalancer/internal/storage"

	"github.com/segmentio/kafka-go"
)

// Consumer drains the rebalance topic and persists the resulting
// transactions. It is designed to be run as a long-lived goroutine.
type Consumer struct {
	reader    *kafka.Reader
	dlq       *kafka.Writer
	store     storage.Store
	maxRetry  int
	baseDelay time.Duration
}

// ConsumerConfig groups the bits needed to build a Consumer.
type ConsumerConfig struct {
	Broker   string
	Topic    string
	DLQTopic string
	GroupID  string
	Store    storage.Store
}

// NewConsumer wires up a consumer-group reader (enables horizontal scale via
// replicas) plus a DLQ writer for poison messages.
func NewConsumer(cfg ConsumerConfig) *Consumer {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        []string{cfg.Broker},
		Topic:          cfg.Topic,
		GroupID:        cfg.GroupID,
		MinBytes:       1,
		MaxBytes:       10e6,
		CommitInterval: 0, // commit after we're done with each message
	})
	dlq := &kafka.Writer{
		Addr:         kafka.TCP(cfg.Broker),
		Topic:        cfg.DLQTopic,
		Balancer:     &kafka.Hash{},
		RequiredAcks: kafka.RequireAll,
	}
	return &Consumer{
		reader:    reader,
		dlq:       dlq,
		store:     cfg.Store,
		maxRetry:  3,
		baseDelay: 200 * time.Millisecond,
	}
}

// Run blocks until ctx is cancelled, processing messages one at a time.
// Within a consumer group, adding replicas of the API container horizontally
// scales throughput by partitioning the work.
func (c *Consumer) Run(ctx context.Context) error {
	defer c.reader.Close()
	defer c.dlq.Close()
	log.Printf("Kafka consumer started (topic=%s, group=%s)", c.reader.Config().Topic, c.reader.Config().GroupID)

	for {
		msg, err := c.reader.FetchMessage(ctx)
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return nil
			}
			log.Printf("kafka fetch error: %v", err)
			continue
		}

		if procErr := c.processWithRetry(ctx, msg); procErr != nil {
			log.Printf("giving up on message offset=%d key=%s: %v", msg.Offset, string(msg.Key), procErr)
			if dlqErr := c.sendToDLQ(ctx, msg, procErr); dlqErr != nil {
				log.Printf("DLQ publish failed: %v (will retry fetch cycle)", dlqErr)
				continue
			}
		}

		if err := c.reader.CommitMessages(ctx, msg); err != nil {
			log.Printf("commit failed: %v", err)
		}
	}
}

// processWithRetry runs handleMessage with exponential backoff. Transient ES
// blips or race-on-startup conditions will self-heal here; only permanent
// errors reach the DLQ.
func (c *Consumer) processWithRetry(ctx context.Context, msg kafka.Message) error {
	var lastErr error
	for attempt := 1; attempt <= c.maxRetry; attempt++ {
		if err := c.handleMessage(ctx, msg); err != nil {
			lastErr = err
			log.Printf("rebalance attempt %d/%d failed (offset=%d): %v", attempt, c.maxRetry, msg.Offset, err)
			if attempt == c.maxRetry {
				break
			}
			backoff := c.baseDelay * (1 << (attempt - 1))
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(backoff):
			}
			continue
		}
		return nil
	}
	return lastErr
}

// handleMessage performs the actual rebalance work:
//  1. decode the request
//  2. load the user's original (target) allocation
//  3. compute the BUY/SELL transactions against the drifted `NewAllocation`
//  4. bulk-save the transactions
//  5. update the portfolio doc to reflect the new current allocation
//
// Step 3 is a pure function so it's exercised by unit tests, not integration.
func (c *Consumer) handleMessage(ctx context.Context, msg kafka.Message) error {
	var req models.RebalanceRequest
	if err := json.Unmarshal(msg.Value, &req); err != nil {
		return fmt.Errorf("decode request: %w (not retryable)", err)
	}
	if req.UserID == "" {
		return fmt.Errorf("missing user_id in rebalance request")
	}

	portfolio, err := c.store.GetPortfolio(ctx, req.UserID)
	if err != nil {
		return fmt.Errorf("load portfolio: %w", err)
	}

	original := portfolio.OriginalAllocation
	if original == nil {
		original = portfolio.Allocation
	}

	txs := services.CalculateRebalance(req.UserID, req.RequestID, original, req.NewAllocation)
	if len(txs) == 0 {
		log.Printf("no drift for user=%s request=%s (no transactions)", req.UserID, req.RequestID)
	} else if err := c.store.SaveRebalanceTransactions(ctx, txs); err != nil {
		return fmt.Errorf("save transactions: %w", err)
	}

	portfolio.Allocation = req.NewAllocation
	portfolio.UpdatedAt = time.Now().UTC()
	if err := c.store.SavePortfolio(ctx, *portfolio); err != nil {
		return fmt.Errorf("update portfolio: %w", err)
	}

	log.Printf("rebalanced user=%s request=%s txs=%d", req.UserID, req.RequestID, len(txs))
	return nil
}

// sendToDLQ forwards a permanently-failed message (plus the reason) so it can
// be inspected offline, then lets us commit and move on instead of
// head-of-line blocking the whole partition.
func (c *Consumer) sendToDLQ(ctx context.Context, msg kafka.Message, cause error) error {
	envelope := map[string]any{
		"original_value": json.RawMessage(msg.Value),
		"original_key":   string(msg.Key),
		"error":          cause.Error(),
		"failed_at":      time.Now().UTC(),
	}
	payload, err := json.Marshal(envelope)
	if err != nil {
		return err
	}
	return c.dlq.WriteMessages(ctx, kafka.Message{Key: msg.Key, Value: payload})
}
