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

// ErrPermanent is a sentinel marker wrapped by errors that are guaranteed to
// fail the same way on retry (bad JSON, missing user, unknown user). The
// consumer checks for it with errors.Is and routes the message straight to
// the DLQ without burning its retry budget.
var ErrPermanent = errors.New("permanent error")

// permanent wraps an error so it's recognised as non-retryable by the
// consumer retry loop.
func permanent(err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%w: %s", ErrPermanent, err.Error())
}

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
			// Block until the DLQ publish succeeds (with its own backoff) so
			// we never lose a poison message. Without this the offset would
			// advance locally but be uncommitted, and the message would only
			// reappear on consumer restart.
			if err := c.sendToDLQWithRetry(ctx, msg, procErr); err != nil {
				log.Printf("DLQ permanently unavailable, bailing out of run loop: %v", err)
				return err
			}
		}

		if err := c.reader.CommitMessages(ctx, msg); err != nil {
			log.Printf("commit failed: %v", err)
		}
	}
}

// processWithRetry runs handleMessage with exponential backoff. Transient ES
// blips or race-on-startup conditions will self-heal here; permanent errors
// (wrapped with ErrPermanent) short-circuit straight to the DLQ without
// consuming the retry budget.
func (c *Consumer) processWithRetry(ctx context.Context, msg kafka.Message) error {
	var lastErr error
	for attempt := 1; attempt <= c.maxRetry; attempt++ {
		err := c.handleMessage(ctx, msg)
		if err == nil {
			return nil
		}
		lastErr = err

		if errors.Is(err, ErrPermanent) {
			log.Printf("permanent error on offset=%d, skipping retries: %v", msg.Offset, err)
			return err
		}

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
		return permanent(fmt.Errorf("decode request: %w", err))
	}
	if req.UserID == "" {
		return permanent(errors.New("missing user_id in rebalance request"))
	}
	if len(req.NewAllocation) == 0 {
		return permanent(errors.New("missing new_allocation in rebalance request"))
	}

	portfolio, err := c.store.GetPortfolio(ctx, req.UserID)
	if err != nil {
		if errors.Is(err, storage.ErrNotFound) {
			return permanent(fmt.Errorf("user %s has no portfolio", req.UserID))
		}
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

// sendToDLQWithRetry forwards a permanently-failed message (plus the reason)
// to the DLQ. It retries with exponential backoff because losing a poison
// message would silently drop audit information. Returns an error only if
// ctx is cancelled - otherwise it keeps trying.
func (c *Consumer) sendToDLQWithRetry(ctx context.Context, msg kafka.Message, cause error) error {
	envelope := map[string]any{
		"original_value": json.RawMessage(msg.Value),
		"original_key":   string(msg.Key),
		"error":          cause.Error(),
		"failed_at":      time.Now().UTC(),
	}
	payload, err := json.Marshal(envelope)
	if err != nil {
		// Fall back to a minimal envelope rather than giving up.
		payload = []byte(fmt.Sprintf(`{"error":%q}`, cause.Error()))
	}

	delay := c.baseDelay
	for {
		writeErr := c.dlq.WriteMessages(ctx, kafka.Message{Key: msg.Key, Value: payload})
		if writeErr == nil {
			log.Printf("routed offset=%d key=%s to DLQ", msg.Offset, string(msg.Key))
			return nil
		}
		if errors.Is(writeErr, context.Canceled) || errors.Is(writeErr, context.DeadlineExceeded) {
			return writeErr
		}
		log.Printf("DLQ publish failed (will retry in %s): %v", delay, writeErr)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
		}
		if delay < 5*time.Second {
			delay *= 2
		}
	}
}
