package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

const stream = "blinkut:events:v1"

var poison = errors.New("invalid event payload")

type event struct {
	ID     int64           `json:"id"`
	Kind   string          `json:"type"`
	Schema int             `json:"schema_version"`
	Key    string          `json:"aggregate_key"`
	Corr   string          `json:"correlation_id"`
	At     time.Time       `json:"occurred_at"`
	Data   json.RawMessage `json:"data"`
}

func (a *app) consume(ctx context.Context, group string, apply func(context.Context, event) error) {
	consumer := a.role + "-" + identifier()
	var reclaimAt time.Time
	cursor := "0-0"
	for ctx.Err() == nil {
		err := a.bus.XGroupCreateMkStream(ctx, stream, group, "0").Err()
		if err != nil && !strings.Contains(err.Error(), "BUSYGROUP") {
			a.report(ctx, "consumer_group_failed", err)
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Second):
			}
			continue
		}
		for ctx.Err() == nil {
			if time.Now().After(reclaimAt) {
				msgs, next, err := a.bus.XAutoClaim(ctx, &redis.XAutoClaimArgs{
					Stream: stream, Group: group, Consumer: consumer, MinIdle: 2 * time.Second, Start: cursor, Count: 128,
				}).Result()
				if err != nil && !errors.Is(err, redis.Nil) {
					a.report(ctx, "consumer_claim_failed", err)
					break
				}
				cursor = next
				if cursor == "" {
					cursor = "0-0"
				}
				a.deliverBatch(ctx, group, msgs, apply)
				if cursor == "0-0" {
					reclaimAt = time.Now().Add(time.Second)
				}
			}
			result, err := a.bus.XReadGroup(ctx, &redis.XReadGroupArgs{
				Group: group, Consumer: consumer, Streams: []string{stream, ">"}, Count: 128, Block: 400 * time.Millisecond,
			}).Result()
			if errors.Is(err, redis.Nil) {
				continue
			}
			if err != nil {
				a.report(ctx, "consumer_read_failed", err)
				break
			}
			for _, batch := range result {
				a.deliverBatch(ctx, group, batch.Messages, apply)
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(250 * time.Millisecond):
		}
	}
}

func parseEvent(raw string) (event, error) {
	var e event
	if json.Unmarshal([]byte(raw), &e) != nil || e.Schema != 1 || e.ID < 1 || e.Key == "" || !validID.MatchString(e.Corr) || e.At.IsZero() {
		return e, poison
	}
	switch e.Kind {
	case "InventoryStockChanged", "PaymentRequested", "PaymentRefundRequested", "OrderFinalized":
		return e, nil
	default:
		return e, poison
	}
}

func (a *app) deliverBatch(ctx context.Context, group string, messages []redis.XMessage, apply func(context.Context, event) error) {
	ids := make([]string, 0, len(messages))
	for _, msg := range messages {
		raw, _ := msg.Values["event"].(string)
		e, err := parseEvent(raw)
		eventCtx := ctx
		if err == nil {
			eventCtx = withTrace(ctx, e.Corr)
			err = apply(eventCtx, e)
		}
		if err != nil && !errors.Is(err, poison) && a.exhausted(ctx, group, msg.ID) {
			// A message that keeps failing would otherwise be retried forever.
			err = fmt.Errorf("%w: gave up after %d deliveries: %v", poison, deadLetterAfter(), err)
		}
		if errors.Is(err, poison) {
			_, err = a.db.Exec(eventCtx, `INSERT INTO bus.dead_letters(consumer,stream_id,payload,reason)
                VALUES($1,$2,$3,$4) ON CONFLICT DO NOTHING`, group, msg.ID, raw, err.Error())
			if err == nil {
				outcomes.WithLabelValues(a.role, "dead_letter").Inc()
				slog.Warn("event_dead_lettered", "service", a.role, "consumer", group, "stream_id", msg.ID, "correlation_id", trace(eventCtx))
			}
		}
		if err != nil {
			a.report(eventCtx, "event_delivery_retry", err)
		} else {
			ids = append(ids, msg.ID)
		}
	}
	if len(ids) == 0 {
		return
	}
	if delay := number("CHAOS_CATALOG_ACK_DELAY_MS", 0); group == "catalog" && delay > 0 {
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Duration(delay) * time.Millisecond):
		}
	}
	if err := a.bus.XAck(ctx, stream, group, ids...).Err(); err != nil {
		a.report(ctx, "event_ack_failed", err)
	}
}

func deadLetterAfter() int64 { return int64(max(1, number("DEAD_LETTER_AFTER", 5))) }

// exhausted reports whether a failing delivery has reached the attempt limit. It runs
// only on the failure path, so successful deliveries pay nothing for it.
func (a *app) exhausted(ctx context.Context, group, id string) bool {
	pending, err := a.bus.XPendingExt(ctx, &redis.XPendingExtArgs{Stream: stream, Group: group, Start: id, End: id, Count: 1}).Result()
	if err != nil || len(pending) == 0 {
		return false
	}
	return pending[0].RetryCount >= deadLetterAfter()
}

func (a *app) replayDead(ctx context.Context, group, id string) error {
	var raw string
	err := a.db.QueryRow(ctx, `SELECT payload FROM bus.dead_letters WHERE consumer=$1 AND stream_id=$2`, group, id).Scan(&raw)
	if err != nil {
		return err
	}
	if path := os.Getenv("REPLAY_EVENT_FILE"); path != "" {
		body, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		raw = string(body)
	}
	if _, err = parseEvent(raw); err != nil {
		return fmt.Errorf("supply a valid corrected envelope with REPLAY_EVENT_FILE: %w", err)
	}
	if err = a.bus.XAdd(ctx, &redis.XAddArgs{Stream: stream, Values: map[string]any{"event": raw}}).Err(); err != nil {
		return err
	}
	_, err = a.db.Exec(ctx, `UPDATE bus.dead_letters SET replayed_at=clock_timestamp() WHERE consumer=$1 AND stream_id=$2`, group, id)
	return err
}
