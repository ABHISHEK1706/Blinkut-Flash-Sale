package main

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

var (
	errConflict = errors.New("state conflict")
	errNotFound = errors.New("record not found")
)

type reserveInput struct {
	Store   string `json:"store_id"`
	Product string `json:"product_id"`
	Qty     int    `json:"qty"`
}

func (r *reserveInput) UnmarshalJSON(b []byte) error {
	var raw struct {
		Store   flexID `json:"store_id"`
		Product flexID `json:"product_id"`
		Qty     int    `json:"qty"`
	}
	if err := json.Unmarshal(b, &raw); err != nil {
		return err
	}
	*r = reserveInput{Store: string(raw.Store), Product: string(raw.Product), Qty: raw.Qty}
	return nil
}

type reservationAction struct {
	Reservation string    `json:"reservation_id"`
	Order       string    `json:"order_id"`
	User        string    `json:"user_id"`
	Deadline    time.Time `json:"deadline"`
}

func (a *app) existingReservation(ctx context.Context, user, key string, input reserveInput) (string, error) {
	var id string
	var existing reserveInput
	err := a.db.QueryRow(ctx, `SELECT id,store_id,product_id,qty FROM inventory.reservations WHERE user_id=$1 AND idem_key=$2`, user, key).
		Scan(&id, &existing.Store, &existing.Product, &existing.Qty)
	if err == nil && existing != input {
		return "", errConflict
	}
	return id, err
}

func (a *app) reserve(ctx context.Context, user, key string, input reserveInput) (string, error) {
	if key != "" {
		if id, err := a.existingReservation(ctx, user, key, input); !errors.Is(err, pgx.ErrNoRows) {
			return id, err
		}
	}
	id := identifier()
	ttl := max(1, number("RESERVATION_TTL_SECONDS", 90))
	err := a.db.QueryRow(ctx, `WITH allocation AS (
		UPDATE inventory.stock SET available=available-$3,held=held+$3,version=version+1,reason='RESERVED',correlation_id=$7
		WHERE store_id=$1 AND product_id=$2 AND available >= $3 RETURNING generation
	)
	INSERT INTO inventory.reservations(id,user_id,store_id,product_id,generation,qty,expires_at,correlation_id,idem_key)
	SELECT $4,$5,$1,$2,generation,$3,clock_timestamp()+($6::int*interval '1 second'),$7,NULLIF($8,'') FROM allocation
	RETURNING id`, input.Store, input.Product, input.Qty, id, user, ttl, trace(ctx), key).Scan(&id)
	if err != nil && key != "" {
		var pg *pgconn.PgError
		if errors.As(err, &pg) && pg.Code == "23505" {
			return a.existingReservation(ctx, user, key, input)
		}
		if errors.Is(err, pgx.ErrNoRows) {
			if prior, lookup := a.existingReservation(ctx, user, key, input); !errors.Is(lookup, pgx.ErrNoRows) {
				return prior, lookup
			}
		}
	}
	return id, err
}

func (a *app) transition(ctx context.Context, action string, in reservationAction) error {
	return transact(ctx, a.db, func(tx pgx.Tx) error {
		var store, product, state, owner string
		var order *string
		var expiry time.Time
		var generation int64
		var qty int
		err := tx.QueryRow(ctx, `SELECT store_id,product_id,state,user_id,order_id,expires_at,generation,qty
			FROM inventory.reservations WHERE id=$1 FOR UPDATE`, in.Reservation).
			Scan(&store, &product, &state, &owner, &order, &expiry, &generation, &qty)
		if errors.Is(err, pgx.ErrNoRows) {
			return errNotFound
		}
		if err != nil {
			return err
		}
		var now time.Time
		if err = tx.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&now); err != nil {
			return err
		}
		if action == "expire" {
			if state != "HELD" || now.Before(expiry) {
				return nil
			}
		} else if in.User != owner {
			return errNotFound
		} else if order != nil && *order != in.Order {
			return errConflict
		}

		switch action {
		case "claim":
			if state != "HELD" || !now.Before(expiry) {
				return errConflict
			}
			if order != nil {
				return nil
			}
			if !now.Before(in.Deadline) {
				return errConflict
			}
			var current int64
			err = tx.QueryRow(ctx, `SELECT generation FROM inventory.stock WHERE store_id=$1 AND product_id=$2 FOR SHARE`, store, product).Scan(&current)
			if err != nil {
				return err
			}
			if current != generation {
				return errConflict
			}
			_, err = tx.Exec(ctx, `UPDATE inventory.reservations SET order_id=$2,expires_at=$3 WHERE id=$1`, in.Reservation, in.Order, in.Deadline.Add(15*time.Second))
			return err
		case "confirm":
			if state == "CONFIRMED" && order != nil {
				return nil
			}
			if state != "HELD" || order == nil || !now.Before(expiry) {
				return errConflict
			}
			tag, err := tx.Exec(ctx, `UPDATE inventory.stock SET held=held-$4,sold=sold+$4,version=version+1,
				reason='CONFIRMED',correlation_id=$5 WHERE store_id=$1 AND product_id=$2 AND generation=$3`,
				store, product, generation, qty, trace(ctx))
			if err != nil {
				return err
			}
			if tag.RowsAffected() != 1 {
				return errConflict
			}
			state = "CONFIRMED"
		case "release", "expire":
			if state == "RELEASED" || state == "EXPIRED" {
				return nil
			}
			if state != "HELD" {
				return errConflict
			}
			state = "RELEASED"
			if action == "expire" {
				state = "EXPIRED"
			}
			_, err = tx.Exec(ctx, `UPDATE inventory.stock SET held=held-$4,available=available+$4,version=version+1,
				reason=$5,correlation_id=$6 WHERE store_id=$1 AND product_id=$2 AND generation=$3`,
				store, product, generation, qty, state, trace(ctx))
			if err != nil {
				return err
			}
		}
		_, err = tx.Exec(ctx, `UPDATE inventory.reservations SET state=$2 WHERE id=$1`, in.Reservation, state)
		return err
	})
}

func (a *app) expire(ctx context.Context) {
	rows, err := a.db.Query(ctx, `SELECT id,correlation_id FROM inventory.reservations WHERE state='HELD' AND expires_at<=now() ORDER BY expires_at LIMIT 128`)
	if err != nil {
		a.report(ctx, "expiry_scan_failed", err)
		return
	}
	type item struct{ id, corr string }
	due, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (item, error) {
		var v item
		err := r.Scan(&v.id, &v.corr)
		return v, err
	})
	if err != nil {
		a.report(ctx, "expiry_scan_failed", err)
		return
	}
	for _, v := range due {
		eventCtx := withTrace(ctx, v.corr)
		if err := a.transition(eventCtx, "expire", reservationAction{Reservation: v.id}); err != nil {
			a.report(eventCtx, "expiry_failed", err)
		}
	}
}
