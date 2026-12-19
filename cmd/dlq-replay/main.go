// Command dlq-replay inspects dead_letter records and re-injects them into
// raw_events as fresh events (new event_id + new occurred_at) so idempotency
// markers and aggregation windows from the original failure do not silently
// suppress the replay.
//
// By default the command is read-only (dry run): it reads the dead_letter
// backlog that exists when it starts, builds the replayed event for every
// record and reports what it would publish. Pass -requeue to actually publish
// to -raw-topic. The dead_letter topic is never modified or committed, so it
// remains an intact audit log and a replay can be repeated.
//
// The machine-readable summary is printed as one JSON object on stdout; the
// per-record slog lines go to stderr.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"sort"
	"strings"
	"syscall"
	"time"

	"github.com/segmentio/kafka-go"

	"github.com/BOSS-Dominic/Event-Driven-Agent/internal/broker"
	"github.com/BOSS-Dominic/Event-Driven-Agent/internal/config"
	"github.com/BOSS-Dominic/Event-Driven-Agent/internal/replay"
)

const (
	readTimeout     = 30 * time.Second
	maxMessageBytes = 10 << 20 // 10 MiB, same ceiling as the aggregator reader
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo})).With("service", "dlq-replay")
	if err := run(logger, os.Args[1:], os.Stdout, os.Stderr); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return
		}
		logger.Error("dlq-replay failed", "error", err)
		os.Exit(1)
	}
}

func run(logger *slog.Logger, args []string, stdout, stderr io.Writer) error {
	defaultBrokers := strings.Join(config.CSV("KAFKA_BOOTSTRAP", "localhost:29092"), ",")

	fs := flag.NewFlagSet("dlq-replay", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Usage = func() {
		fmt.Fprintf(stderr, "Usage: dlq-replay [flags]\n\n")
		fmt.Fprintf(stderr, "Read dead_letter records and replay them to raw_events as fresh events.\n")
		fmt.Fprintf(stderr, "Read-only unless -requeue is given; the dead_letter topic is never modified.\n\n")
		fmt.Fprintf(stderr, "Examples:\n")
		fmt.Fprintf(stderr, "  dlq-replay --dlq-topic dead_letter --limit 5 --dry-run\n")
		fmt.Fprintf(stderr, "  dlq-replay --dlq-topic reliability_dlq --raw-topic reliability_raw --requeue\n")
		fmt.Fprintf(stderr, "  dlq-replay --topic dead_letter --requeue --occurred-at 2026-01-01T00:00:01Z\n\n")
		fmt.Fprintf(stderr, "Flags:\n")
		fs.PrintDefaults()
	}

	brokersFlag := fs.String("brokers", defaultBrokers, "comma-separated Kafka bootstrap servers (default $KAFKA_BOOTSTRAP or localhost:29092)")
	dlqTopic := fs.String("dlq-topic", config.String("DLQ_TOPIC", "dead_letter"), "dead_letter topic to read (default $DLQ_TOPIC or dead_letter)")
	topicAlias := fs.String("topic", "", "alias for -dlq-topic (the dead_letter topic to read)")
	rawTopic := fs.String("raw-topic", config.String("RAW_TOPIC", "raw_events"), "raw_events topic to publish replayed events to (default $RAW_TOPIC or raw_events)")
	limit := fs.Int("limit", 0, "maximum number of dead_letter records to read (0 = all records present at start; counts skipped records too)")
	repair := fs.Bool("repair", true, "repair poison payloads into valid events; use -repair=false to skip unreplayable records")
	dryRun := fs.Bool("dry-run", false, "read, validate and report only; publish nothing (the default when -requeue is not set)")
	requeue := fs.Bool("requeue", false, "publish replayed events to -raw-topic")
	occurredAt := fs.String("occurred-at", "", "RFC3339 occurred_at for replayed events (default: replay time); a new occurred_at moves events into a fresh aggregation window")

	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected positional arguments: %v", fs.Args())
	}

	explicit := map[string]bool{}
	fs.Visit(func(f *flag.Flag) { explicit[f.Name] = true })
	if *topicAlias != "" {
		if explicit["dlq-topic"] && *topicAlias != *dlqTopic {
			return fmt.Errorf("-topic %q and -dlq-topic %q disagree", *topicAlias, *dlqTopic)
		}
		*dlqTopic = *topicAlias
	}

	if *dryRun && *requeue {
		return errors.New("-dry-run and -requeue are mutually exclusive")
	}
	effectiveDryRun := *dryRun || !*requeue
	if *limit < 0 {
		return fmt.Errorf("-limit must be >= 0, got %d", *limit)
	}
	if strings.TrimSpace(*dlqTopic) == "" {
		return errors.New("-dlq-topic must not be empty")
	}
	if strings.TrimSpace(*rawTopic) == "" {
		return errors.New("-raw-topic must not be empty")
	}
	brokers := parseBrokers(*brokersFlag)
	if len(brokers) == 0 {
		return errors.New("-brokers must name at least one Kafka broker")
	}
	var pinned time.Time
	if *occurredAt != "" {
		t, err := time.Parse(time.RFC3339, *occurredAt)
		if err != nil {
			return fmt.Errorf("invalid -occurred-at %q (want RFC3339, e.g. 2026-01-01T00:00:01Z): %w", *occurredAt, err)
		}
		pinned = t
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	fetcher, err := newPartitionFetcher(ctx, brokers, *dlqTopic)
	if err != nil {
		return err
	}
	defer fetcher.Close()

	mode := "dry-run"
	if !effectiveDryRun {
		mode = "requeue"
	}
	logger.Info("dlq replay starting",
		"kafka_bootstrap", brokers, "dlq_topic", *dlqTopic, "raw_topic", *rawTopic,
		"mode", mode, "limit", *limit, "repair", *repair,
		"available", fetcher.Available(), "occurred_at_pinned", !pinned.IsZero())

	// The producer is only needed for an effective requeue; a dry run never
	// opens a Kafka writer.
	var producer replay.Producer
	if !effectiveDryRun {
		p := broker.NewProducer(brokers)
		defer func() {
			if err := p.Close(); err != nil {
				logger.Warn("close kafka producer", "error", err)
			}
		}()
		producer = p
	}

	opts := replay.Options{
		DLQTopic:   *dlqTopic,
		RawTopic:   *rawTopic,
		DryRun:     effectiveDryRun,
		Repair:     *repair,
		Limit:      *limit,
		OccurredAt: pinned,
		Logger:     logger,
	}
	summary, runErr := replay.Run(ctx, fetcher, producer, opts)

	enc := json.NewEncoder(stdout)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(summary); err != nil {
		if runErr != nil {
			return fmt.Errorf("%w (and failed to write summary: %v)", runErr, err)
		}
		return fmt.Errorf("write summary: %w", err)
	}
	return runErr
}

func parseBrokers(raw string) []string {
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

// partitionFetcher reads the dead_letter backlog that exists when the command
// starts. It snapshots each partition's [first offset, high watermark) range
// and reads it directly from the partition leader. No consumer group is joined
// and no offset is committed, so the DLQ stays untouched and the same backlog
// is replayed by every invocation (bounded by -limit).
type partitionFetcher struct {
	topic string
	parts []partitionCursor
	idx   int
	total int
}

type partitionCursor struct {
	partition int
	conn      *kafka.Conn
	next      int64
	last      int64
}

func newPartitionFetcher(ctx context.Context, brokers []string, topic string) (*partitionFetcher, error) {
	ids, broker, err := listPartitions(ctx, brokers, topic)
	if err != nil {
		return nil, err
	}
	f := &partitionFetcher{topic: topic}
	for _, id := range ids {
		conn, err := kafka.DialLeader(ctx, "tcp", broker, topic, id)
		if err != nil {
			f.Close()
			return nil, fmt.Errorf("dial leader for %s[%d]: %w", topic, id, err)
		}
		first, last, err := conn.ReadOffsets()
		if err != nil {
			_ = conn.Close()
			f.Close()
			return nil, fmt.Errorf("read offsets for %s[%d]: %w", topic, id, err)
		}
		if last <= first {
			// Empty partition: nothing to replay.
			_ = conn.Close()
			continue
		}
		if _, err := conn.Seek(first, kafka.SeekAbsolute); err != nil {
			_ = conn.Close()
			f.Close()
			return nil, fmt.Errorf("seek %s[%d] to %d: %w", topic, id, first, err)
		}
		f.parts = append(f.parts, partitionCursor{partition: id, conn: conn, next: first, last: last})
		f.total += int(last - first)
	}
	return f, nil
}

// listPartitions returns the sorted partition ids of topic and the broker
// address that answered. It lists all topics (empty metadata request) so a
// mistyped topic name is reported as missing instead of being auto-created.
func listPartitions(ctx context.Context, brokers []string, topic string) ([]int, string, error) {
	var lastErr error
	for _, b := range brokers {
		conn, err := kafka.DialContext(ctx, "tcp", b)
		if err != nil {
			lastErr = err
			continue
		}
		parts, err := conn.ReadPartitions()
		_ = conn.Close()
		if err != nil {
			lastErr = err
			continue
		}
		ids := make([]int, 0)
		for _, p := range parts {
			if p.Topic == topic {
				ids = append(ids, p.ID)
			}
		}
		if len(ids) == 0 {
			return nil, "", fmt.Errorf("topic %q has no partitions on %s (does it exist?)", topic, b)
		}
		sort.Ints(ids)
		return ids, b, nil
	}
	if lastErr == nil {
		lastErr = errors.New("no brokers reachable")
	}
	return nil, "", fmt.Errorf("connect to kafka: %w", lastErr)
}

// Available reports how many records were present in the DLQ snapshot.
func (f *partitionFetcher) Available() int { return f.total }

// Next returns the next dead_letter record in partition/offset order, or
// io.EOF once the snapshot is drained.
func (f *partitionFetcher) Next(ctx context.Context) (replay.Record, error) {
	for f.idx < len(f.parts) {
		p := &f.parts[f.idx]
		if p.next >= p.last {
			_ = p.conn.Close()
			f.idx++
			continue
		}
		if err := ctx.Err(); err != nil {
			return replay.Record{}, err
		}
		msg, err := readMessage(ctx, p.conn)
		if err != nil {
			return replay.Record{}, fmt.Errorf("read partition %d at offset %d: %w", p.partition, p.next, err)
		}
		p.next = msg.Offset + 1
		return replay.Record{
			Topic:     f.topic,
			Partition: p.partition,
			Offset:    msg.Offset,
			Key:       string(msg.Key),
			Value:     msg.Value,
		}, nil
	}
	return replay.Record{}, io.EOF
}

// Close releases every open partition connection.
func (f *partitionFetcher) Close() {
	for i := range f.parts {
		if f.parts[i].conn != nil {
			_ = f.parts[i].conn.Close()
			f.parts[i].conn = nil
		}
	}
}

// readMessage reads one message with a bounded deadline. Context cancellation
// (Ctrl-C / SIGTERM) unblocks a pending read promptly.
func readMessage(ctx context.Context, conn *kafka.Conn) (kafka.Message, error) {
	deadline := time.Now().Add(readTimeout)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	if err := conn.SetReadDeadline(deadline); err != nil {
		return kafka.Message{}, err
	}
	stop := context.AfterFunc(ctx, func() {
		_ = conn.SetReadDeadline(time.Now())
	})
	defer stop()

	msg, err := conn.ReadMessage(maxMessageBytes)
	if err == nil {
		return msg, nil
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return kafka.Message{}, ctxErr
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return kafka.Message{}, fmt.Errorf("no record within %s", readTimeout)
	}
	return kafka.Message{}, err
}
