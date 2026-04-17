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

// EnsureTopics creates the given topics on the broker if they don't exist.
// Relying on broker-side auto-create is racy with producers: the first
// write returns "Unknown Topic Or Partition" because the producer fetches
// metadata before the broker creates the topic. Doing it explicitly on
// startup makes DLQ delivery reliable from the very first failed message.
func EnsureTopics(ctx context.Context, broker string, topics ...string) error {
	dialer := &kafka.Dialer{Timeout: 5 * time.Second, DualStack: true}
	conn, err := dialer.DialContext(ctx, "tcp", broker)
	if err != nil {
		return fmt.Errorf("dial broker: %w", err)
	}
	defer conn.Close()

	controller, err := conn.Controller()
	if err != nil {
		return fmt.Errorf("find controller: %w", err)
	}
	ctrlAddr := fmt.Sprintf("%s:%d", controller.Host, controller.Port)
	ctrlConn, err := dialer.DialContext(ctx, "tcp", ctrlAddr)
	if err != nil {
		return fmt.Errorf("dial controller: %w", err)
	}
	defer ctrlConn.Close()

	configs := make([]kafka.TopicConfig, 0, len(topics))
	for _, t := range topics {
		if t == "" {
			continue
		}
		configs = append(configs, kafka.TopicConfig{
			Topic:             t,
			NumPartitions:     1,
			ReplicationFactor: 1,
		})
	}
	if err := ctrlConn.CreateTopics(configs...); err != nil {
		return fmt.Errorf("create topics: %w", err)
	}
	log.Printf("Ensured Kafka topics: %v", topics)
	return nil
}
