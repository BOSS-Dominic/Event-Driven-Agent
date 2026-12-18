// Package broker wraps the Kafka client so the gateway and aggregator do not
// depend on kafka-go directly.
package broker

import (
	"context"
	"fmt"
	"time"

	"github.com/segmentio/kafka-go"
)

// Producer writes JSON messages to any topic. It is safe for concurrent use.
type Producer struct {
	writer *kafka.Writer
}

// NewProducer creates a producer that routes each message by its own Topic and
// hashes the message key so events with the same fingerprint land on the same
// partition (preserving per-fingerprint order).
func NewProducer(brokers []string) *Producer {
	return &Producer{
		writer: &kafka.Writer{
			Addr:         kafka.TCP(brokers...),
			Balancer:     &kafka.Hash{},
			RequiredAcks: kafka.RequireAll,
			Async:        false,
			BatchTimeout: 10 * time.Millisecond,
			ReadTimeout:  10 * time.Second,
			WriteTimeout: 10 * time.Second,
		},
	}
}

// Produce writes one message. The caller supplies the topic explicitly so a
// single writer can serve incidents and dead_letter.
func (p *Producer) Produce(ctx context.Context, topic, key string, value []byte) error {
	err := p.writer.WriteMessages(ctx, kafka.Message{
		Topic: topic,
		Key:   []byte(key),
		Value: value,
		Time:  time.Now(),
		Headers: []kafka.Header{
			{Key: "content-type", Value: []byte("application/json")},
		},
	})
	if err != nil {
		return fmt.Errorf("write kafka message to %s: %w", topic, err)
	}
	return nil
}

// Close flushes and closes the writer.
func (p *Producer) Close() error {
	return p.writer.Close()
}

// NewReader creates a consumer that commits offsets manually. In kafka-go,
// CommitInterval 0 disables the asynchronous auto-commit loop (and makes
// CommitMessages synchronous), so the aggregator commits only after the record
// has been processed (or safely dead-lettered). FetchMessage never commits.
func NewReader(brokers []string, topic, groupID string) *kafka.Reader {
	return kafka.NewReader(kafka.ReaderConfig{
		Brokers:        brokers,
		GroupID:        groupID,
		Topic:          topic,
		CommitInterval: 0,
		MinBytes:       1,
		MaxBytes:       10 << 20, // 10 MiB
		MaxWait:        500 * time.Millisecond,
		StartOffset:    kafka.FirstOffset,
	})
}
