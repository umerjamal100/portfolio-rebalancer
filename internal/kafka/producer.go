// Package kafka hosts the rebalance pipeline: a Publisher used by handlers
// to enqueue jobs, and a Consumer that processes them with retries and a
// dead-letter topic fallback.
package kafka

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/segmentio/kafka-go"
)

// Publisher is the small surface the API handlers depend on. It mirrors the
// minimum subset of a Kafka writer needed to enqueue a rebalance job.
type Publisher interface {
	Publish(ctx context.Context, key string, payload []byte) error
	Close() error
}

// KafkaPublisher is the kafka-go backed Publisher.
type KafkaPublisher struct {
	writer *kafka.Writer
}

// NewPublisher wires up a writer that waits for all in-sync replicas and
// partitions by key hash so messages for the same user land on the same
// partition, preserving per-user ordering.
func NewPublisher(broker, topic string) *KafkaPublisher {
	return &KafkaPublisher{
		writer: &kafka.Writer{
			Addr:         kafka.TCP(broker),
			Topic:        topic,
			Balancer:     &kafka.Hash{},
			RequiredAcks: kafka.RequireAll,
			Async:        false,
			BatchTimeout: 50 * time.Millisecond,
		},
	}
}

// Publish writes a single message. Key hashing keeps per-user ordering.
func (p *KafkaPublisher) Publish(ctx context.Context, key string, payload []byte) error {
	if p == nil || p.writer == nil {
		return fmt.Errorf("kafka publisher not initialized")
	}
	return p.writer.WriteMessages(ctx, kafka.Message{
		Key:   []byte(key),
		Value: payload,
		Time:  time.Now(),
	})
}

// Close flushes and shuts down the underlying writer.
func (p *KafkaPublisher) Close() error {
	if p == nil || p.writer == nil {
		return nil
	}
	return p.writer.Close()
}

// WaitForBroker blocks until the broker is reachable or ctx is cancelled.
// Unlike the previous implementation this does not write a marker message to
// the real topic, so no "ping" pollution ends up in rebalance.
func WaitForBroker(ctx context.Context, broker string) error {
	deadline := time.Now().Add(60 * time.Second)
	for {
		dialer := &kafka.Dialer{Timeout: 3 * time.Second, DualStack: true}
		conn, err := dialer.DialContext(ctx, "tcp", broker)
		if err == nil {
			_ = conn.Close()
			log.Println("Kafka broker is reachable")
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("kafka unreachable at %s: %w", broker, err)
		}
		log.Printf("Waiting for Kafka broker (%s): %v", broker, err)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(2 * time.Second):
		}
	}
}
