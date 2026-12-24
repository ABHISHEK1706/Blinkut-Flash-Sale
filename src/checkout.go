package main

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5"
)

type order struct {
	ID     string `json:"id"`
	Status string `json:"status"`
	Reason string `json:"reason,omitempty"`
}

func (a *app) checkout(ctx context.Context, mux *http.ServeMux) {
	rate := &rateWindow{limit: max(1, number("USER_CHECKOUT_RPS", 16))}
	slots := make(chan struct{}, max(1, number("CHECKOUT_WORKERS", 32)))
	mux.HandleFunc("POST /api/checkout", a.authenticated(func(w http.ResponseWriter, r *http.Request, user string) {
		var in struct {
			Reservation string `json:"reservation_id"`
		}
		if !decode(w, r, &in) {
			return
		}
		key := r.Header.Get("Idempotency-Key")
		if key == "" || len(key) > 128 || !validID.MatchString(in.Reservation) {
			fail(w, 400, "invalid_checkout")
			return
		}
		if !rate.allow(user) {
			shed(w, a.role, "user_rate_limit")
			return
		}
		select {
		case slots <- struct{}{}:
			defer func() { <-slots }()
		default:
			shed(w, a.role, "checkout_busy")
			return
		}
		op, cancel := context.WithTimeout(r.Context(), 800*time.Millisecond)
		defer cancel()
		o, err := a.place(op, user, key, in.Reservation)
		if errors.Is(err, errConflict) {
			fail(w, 409, "idempotency_conflict")
			return
		}
		if err != nil {
			a.unavailable(w, r, "checkout_unavailable", err)
			return
		}
		reply(w, 202, o)
	}))
	mux.HandleFunc("GET /api/orders/{id}", a.authenticated(func(w http.ResponseWriter, r *http.Request, user string) {
		var o order
		err := a.db.QueryRow(r.Context(), `SELECT id,status,reason FROM checkout.orders WHERE id=$1 AND user_id=$2`, r.PathValue("id"), user).Scan(&o.ID, &o.Status, &o.Reason)
		if errors.Is(err, pgx.ErrNoRows) {
			fail(w, 404, "order_not_found")
			return
		}
		if err != nil {
			a.unavailable(w, r, "order_unavailable", err)
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		reply(w, 200, o)
	}))
	mux.HandleFunc("POST /api/payments/webhook", a.webhook)
	for range max(1, number("SAGA_WORKERS", 8)) {
		go a.sagaLoop(ctx)
	}
}

const idempotentOrder = `SELECT i.reservation_id,o.id,o.status,o.reason FROM checkout.idempotency i
	JOIN checkout.orders o ON o.id=i.order_id WHERE i.user_id=$1 AND i.idem_key=$2`

func lookupOrder(row pgx.Row, reservation string) (order, error) {
	var o order
	var prior string
	err := row.Scan(&prior, &o.ID, &o.Status, &o.Reason)
	if err == nil && prior != reservation {
		err = errConflict
	}
	return o, err
}

func (a *app) place(ctx context.Context, user, key, reservation string) (order, error) {
	o, err := lookupOrder(a.db.QueryRow(ctx, idempotentOrder, user, key), reservation)
	if !errors.Is(err, pgx.ErrNoRows) {
		return o, err
	}
	err = transact(ctx, a.db, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1,107))`, user+":"+key)
		if err != nil {
			return err
		}
		o, err = lookupOrder(tx.QueryRow(ctx, idempotentOrder, user, key), reservation)
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		ttl := max(1, number("PAYMENT_TIMEOUT_SECONDS", 25))
		err = tx.QueryRow(ctx, `INSERT INTO checkout.orders(id,user_id,reservation_id,correlation_id,deadline)
			VALUES($1,$2,$3,$4,clock_timestamp()+($5::int*interval '1 second'))
			ON CONFLICT(user_id,reservation_id) DO UPDATE SET reservation_id=excluded.reservation_id
			RETURNING id,status,reason`, identifier(), user, reservation, trace(ctx), ttl).Scan(&o.ID, &o.Status, &o.Reason)
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `INSERT INTO checkout.idempotency(user_id,idem_key,reservation_id,order_id) VALUES($1,$2,$3,$4)`, user, key, reservation, o.ID)
		return err
	})
	return o, err
}
