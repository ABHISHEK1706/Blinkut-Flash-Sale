package main

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"log/slog"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
)

func (a *app) payment(ctx context.Context) {
	go a.consume(ctx, "payment", a.paymentEvent)
	for range max(1, number("PAYMENT_WORKERS", 8)) {
		go every(ctx, 60*time.Millisecond, func(ctx context.Context) {
			for range 8 {
				worked, err := a.sendPayment(ctx)
				if err != nil {
					a.report(ctx, "payment_delivery_failed", err)
					return
				}
				if !worked {
					return
				}
			}
		})
	}
}

// mockDelayMS is how long the mock provider waits before it sends its own signed webhook.
// With EVAL_ENABLED an external provider (the evaluator) is expected to pay, so the mock
// waits longer: an external decision lands first, and the mock still settles orders nobody
// pays before the checkout payment deadline.
func mockDelayMS() int {
	if v := number("MOCK_PAYMENT_DELAY_MS", -1); v >= 0 {
		return v
	}
	if !osEvalEnabled() {
		return 1200
	}
	deadline := max(1, number("PAYMENT_TIMEOUT_SECONDS", 25)) * 1000
	return min(10000, deadline*2/5)
}

func (a *app) paymentEvent(ctx context.Context, e event) error {
	if e.Kind != "PaymentRequested" && e.Kind != "PaymentRefundRequested" {
		return nil
	}
	p, err := parseOrderEvent(e)
	if err != nil {
		return err
	}
	if e.Kind == "PaymentRefundRequested" {
		tag, err := a.db.Exec(ctx, `INSERT INTO worker.payments(order_id,correlation_id,due_at,delivered,refunded)
			VALUES($1,$2,now(),true,true) ON CONFLICT(order_id) DO UPDATE SET refunded=true WHERE NOT payments.refunded`, p.Order, e.Corr)
		if err == nil && tag.RowsAffected() > 0 {
			outcomes.WithLabelValues(a.role, "refunded").Inc()
			slog.Info("mock_refund_applied", "service", a.role, "order_id", p.Order, "correlation_id", e.Corr)
		}
		return err
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(p.Order))
	hash := h.Sum32()
	delay := mockDelayMS() + int(hash%250)
	status := "SUCCEEDED"
	if every := number("MOCK_FAIL_EVERY", 20); every > 0 && uint64(hash)%uint64(every) == 0 {
		status = "FAILED"
	}
	_, err = a.db.Exec(ctx, `INSERT INTO worker.payments(order_id,correlation_id,outcome,due_at)
		VALUES($1,$2,$3,clock_timestamp()+($4::int*interval '1 millisecond')) ON CONFLICT DO NOTHING`, p.Order, e.Corr, status, delay)
	return err
}

func (a *app) sendPayment(ctx context.Context) (bool, error) {
	worked := false
	err := transact(ctx, a.db, func(tx pgx.Tx) error {
		var id, corr, outcome string
		err := tx.QueryRow(ctx, `SELECT order_id,correlation_id,outcome FROM worker.payments
			WHERE NOT delivered AND due_at<=now() ORDER BY due_at LIMIT 1 FOR UPDATE SKIP LOCKED`).Scan(&id, &corr, &outcome)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		worked = true
		ctx = withTrace(ctx, corr)
		notice := webhook{Event: "mock:" + id, Order: id, Status: outcome}
		req, err := requestJSON(ctx, a.checkoutURL+"/api/payments/webhook", notice)
		if err != nil {
			return err
		}
		// Sign the actual outgoing bytes, including field ordering and whitespace.
		copy, err := req.GetBody()
		if err != nil {
			return err
		}
		body, err := io.ReadAll(copy)
		_ = copy.Close()
		if err != nil {
			return err
		}
		req.Header.Set("X-Signature", webhookSignature(a.webhookKey, time.Now().Unix(), body))
		res, err := client.Do(req)
		var status int
		if err == nil {
			status = res.StatusCode
			_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, 16384))
			_ = res.Body.Close()
		}
		if status >= 200 && status < 300 {
			_, err = tx.Exec(ctx, `UPDATE worker.payments SET delivered=true WHERE order_id=$1`, id)
			return err
		}
		a.report(ctx, "payment_webhook_retry", fmt.Errorf("HTTP %s: %v", strconv.Itoa(status), err))
		_, err = tx.Exec(ctx, `UPDATE worker.payments SET due_at=clock_timestamp()+interval '1 second' WHERE order_id=$1`, id)
		return err
	})
	return worked, err
}
