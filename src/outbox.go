package main

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/redis/go-redis/v9"
)

// Producer deduplication covers the window between appending to Redis and marking the outbox
// row published. Each event gets its own expiring key, so memory stays bounded. The key
// includes a replay epoch: replay-broker bumps the epoch, so it can republish on a live broker.
const (
	publishedPrefix = "blinkut:published:v2:"
	replayEpochKey  = "blinkut:replay-epoch"
	legacyPublished = "blinkut:published:v1"
)

const appendEvent = `
if redis.call('EXISTS', KEYS[2]) == 1 then return 0 end
redis.call('XADD', KEYS[1], 'MAXLEN', '~', ARGV[3], '*', 'event', ARGV[1])
redis.call('SET', KEYS[2], '1', 'EX', ARGV[2])
return 1
`

func dedupeTTL() int { return max(60, number("OUTBOX_DEDUPE_TTL_SECONDS", 86400)) }

// streamMaxLen bounds broker memory. The outbox keeps every event, so replay-broker can
// rebuild anything a very slow consumer group lost to trimming.
func streamMaxLen() int { return max(1000, number("STREAM_MAX_LEN", 250000)) }

func emit(ctx context.Context, tx pgx.Tx, kind, key string, payload any) error {
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `INSERT INTO bus.outbox(kind,aggregate_key,correlation_id,data) VALUES($1,$2,$3,$4)`, kind, key, trace(ctx), body)
	return err
}

func (a *app) relay(ctx context.Context) {
	// The v1 producer used one hash that grew forever. Its entries no longer gate anything.
	if err := a.bus.Unlink(ctx, legacyPublished).Err(); err != nil {
		a.report(ctx, "legacy_dedupe_cleanup_failed", err)
	}
	for ctx.Err() == nil {
		n, err := a.publish(ctx)
		if err != nil {
			a.report(ctx, "outbox_publish_failed", err)
		}
		if n == 128 && err == nil {
			continue
		}
		delay := 30 * time.Millisecond
		if err != nil {
			delay = 400 * time.Millisecond
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
	}
}

func (a *app) publish(ctx context.Context) (int, error) {
	count := 0
	work, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	err := transact(work, a.db, func(tx pgx.Tx) error {
		var owns bool
		if err := tx.QueryRow(work, `SELECT pg_try_advisory_xact_lock(514001)`).Scan(&owns); err != nil || !owns {
			return err
		}
		rows, err := tx.Query(work, `SELECT id,kind,aggregate_key,correlation_id,occurred_at,data FROM bus.outbox
			WHERE published_at IS NULL ORDER BY id LIMIT 128`)
		if err != nil {
			return err
		}
		items, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (event, error) {
			var e event
			e.Schema = 1
			err := r.Scan(&e.ID, &e.Kind, &e.Key, &e.Corr, &e.At, &e.Data)
			return e, err
		})
		if err != nil || len(items) == 0 {
			return err
		}
		epoch, err := a.bus.Get(work, replayEpochKey).Result()
		if errors.Is(err, redis.Nil) {
			epoch, err = "0", nil
		}
		if err != nil {
			return err
		}
		pipe := a.bus.Pipeline()
		ids := make([]int64, 0, len(items))
		for _, e := range items {
			body, err := json.Marshal(e)
			if err != nil {
				return err
			}
			dedupe := publishedPrefix + epoch + ":" + strconv.FormatInt(e.ID, 10)
			pipe.Eval(work, appendEvent, []string{stream, dedupe}, string(body), dedupeTTL(), streamMaxLen())
			ids = append(ids, e.ID)
		}
		if _, err = pipe.Exec(work); err != nil {
			return err
		}
		_, err = tx.Exec(work, `UPDATE bus.outbox SET published_at=clock_timestamp() WHERE id=ANY($1)`, ids)
		count = len(ids)
		return err
	})
	return count, err
}

// replayBroker republishes retained outbox events from fromID onward. Bumping the epoch
// first makes the relay treat them as new appends; every consumer is idempotent, so
// events they already applied are harmless duplicates.
func (a *app) replayBroker(ctx context.Context, fromID int64) error {
	epoch, err := a.bus.Incr(ctx, replayEpochKey).Result()
	if err != nil {
		return err
	}
	tag, err := a.db.Exec(ctx, `UPDATE bus.outbox SET published_at=NULL WHERE id>=$1 AND published_at IS NOT NULL`, fromID)
	if err != nil {
		return err
	}
	slog.Info("broker_replay_requested", "service", a.role, "from_id", fromID, "events", tag.RowsAffected(), "epoch", epoch)
	return nil
}
