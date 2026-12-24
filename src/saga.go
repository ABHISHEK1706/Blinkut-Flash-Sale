package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

type saga struct {
	order
	user, reservation, corr, phase string
	deadline                       time.Time
	paid, refunded                 bool
}

const sagaColumns = "id,status,reason,user_id,reservation_id,correlation_id,phase,deadline,paid,refund_requested"

func getSaga(row pgx.Row) (saga, error) {
	var s saga
	err := row.Scan(&s.ID, &s.Status, &s.Reason, &s.user, &s.reservation, &s.corr, &s.phase, &s.deadline, &s.paid, &s.refunded)
	return s, err
}

func (a *app) acceptPayment(ctx context.Context, in webhook) error {
	return transact(ctx, a.db, func(tx pgx.Tx) error {
		s, err := getSaga(tx.QueryRow(ctx, `SELECT `+sagaColumns+` FROM checkout.orders WHERE id=$1 FOR UPDATE`, in.Order))
		if errors.Is(err, pgx.ErrNoRows) {
			return errNotFound
		}
		if err != nil {
			return err
		}
		ctx = withTrace(ctx, s.corr)
		tag, err := tx.Exec(ctx, `INSERT INTO checkout.webhooks(event_id,order_id,outcome) VALUES($1,$2,$3) ON CONFLICT DO NOTHING`, in.Event, in.Order, in.Status)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			var prior webhook
			err = tx.QueryRow(ctx, `SELECT order_id,outcome FROM checkout.webhooks WHERE event_id=$1`, in.Event).Scan(&prior.Order, &prior.Status)
			if err == nil && (prior.Order != in.Order || prior.Status != in.Status) {
				return errConflict
			}
			return err
		}
		var now time.Time
		if err = tx.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&now); err != nil {
			return err
		}
		if in.Status == "SUCCEEDED" {
			s.paid = true
			switch s.phase {
			case "PAY":
				if now.Before(s.deadline) {
					s.phase = "CONFIRM"
				} else {
					s.phase = "RELEASE"
					s.Reason = "payment_timeout"
				}
			case "CLAIM":
				if !now.Before(s.deadline) {
					s.phase = "RELEASE"
					s.Reason = "payment_timeout"
				}
			}
			if s.Status == "CANCELLED" || s.phase == "RELEASE" {
				if err = requestRefund(ctx, tx, &s); err != nil {
					return err
				}
			}
		} else if !s.paid && (s.phase == "CLAIM" || s.phase == "PAY") {
			s.phase = "RELEASE"
			s.Reason = "payment_failed"
		}
		_, err = tx.Exec(ctx, `UPDATE checkout.orders SET phase=$2,reason=$3,paid=$4,refund_requested=$5,next_at=clock_timestamp() WHERE id=$1`, s.ID, s.phase, s.Reason, s.paid, s.refunded)
		if err == nil {
			slog.Info("payment_decision", "service", a.role, "order_id", s.ID, "outcome", in.Status, "phase", s.phase, "reason", s.Reason, "correlation_id", s.corr)
		}
		return err
	})
}

func (a *app) sagaLoop(ctx context.Context) {
	for ctx.Err() == nil {
		work, err := a.advance(ctx)
		if err != nil {
			a.report(ctx, "saga_worker_failed", err)
		}
		if work && err == nil {
			continue
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(35 * time.Millisecond):
		}
	}
}

func (a *app) advance(ctx context.Context) (bool, error) {
	worked := false
	err := transact(ctx, a.db, func(tx pgx.Tx) error {
		s, err := getSaga(tx.QueryRow(ctx, `SELECT `+sagaColumns+` FROM checkout.orders
			WHERE phase<>'DONE' AND next_at<=now() ORDER BY next_at LIMIT 1 FOR UPDATE SKIP LOCKED`))
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		worked = true
		ctx = withTrace(ctx, s.corr)
		var now time.Time
		if err = tx.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&now); err != nil {
			return err
		}
		next := now
		if (s.phase == "CLAIM" || s.phase == "PAY") && !now.Before(s.deadline) {
			s.phase = "RELEASE"
			s.Reason = "payment_timeout"
		}
		switch s.phase {
		case "PAY":
			next = s.deadline
		case "CLAIM", "CONFIRM", "RELEASE":
			phase := s.phase
			status, callErr := a.inventoryCall(ctx, s)
			switch {
			case callErr != nil || status >= 500 || status == 429:
				a.report(ctx, "inventory_rpc_retry", fmt.Errorf("%s HTTP %d: %v", phase, status, callErr))
				next = now.Add(650 * time.Millisecond)
			case phase == "CLAIM" && status == 204:
				s.phase = "CONFIRM"
				if !s.paid {
					s.phase = "PAY"
					next = s.deadline
					if err = emit(ctx, tx, "PaymentRequested", s.ID, s.payload()); err != nil {
						return err
					}
				}
			case phase == "CLAIM" && (status == 404 || status == 409):
				s.finish("CANCELLED", "reservation_unavailable")
			case phase == "CONFIRM" && status == 204:
				s.finish("CONFIRMED", "")
			case phase == "CONFIRM" && (status == 404 || status == 409):
				s.phase = "RELEASE"
				s.Reason = "reservation_unavailable"
			case phase == "RELEASE" && (status == 204 || status == 404 || status == 409):
				s.finish("CANCELLED", s.Reason)
			default:
				a.report(ctx, "inventory_rpc_unexpected", fmt.Errorf("%s HTTP %d", phase, status))
				next = now.Add(2 * time.Second)
			}
		}
		if s.paid && (s.phase == "RELEASE" || s.Status == "CANCELLED") {
			if err = requestRefund(ctx, tx, &s); err != nil {
				return err
			}
		}
		if s.phase == "DONE" {
			if err = emit(ctx, tx, "OrderFinalized", s.ID, s.payload()); err != nil {
				return err
			}
		}
		_, err = tx.Exec(ctx, `UPDATE checkout.orders SET phase=$2,status=$3,reason=$4,refund_requested=$5,next_at=$6
			WHERE id=$1`, s.ID, s.phase, s.Status, s.Reason, s.refunded, next)
		if err == nil && s.phase == "DONE" {
			outcome := s.Reason
			if outcome == "" {
				outcome = "confirmed"
			}
			outcomes.WithLabelValues(a.role, outcome).Inc()
			slog.Info("order_finalized", "service", a.role, "order_id", s.ID, "status", s.Status, "reason", s.Reason, "correlation_id", s.corr)
		}
		return err
	})
	return worked, err
}

func (s *saga) finish(status, reason string) { s.phase = "DONE"; s.Status = status; s.Reason = reason }
func (s saga) payload() orderEvent           { return orderEvent{s.ID, s.reservation, s.Status, s.Reason} }

func requestRefund(ctx context.Context, tx pgx.Tx, s *saga) error {
	if s.refunded {
		return nil
	}
	if err := emit(ctx, tx, "PaymentRefundRequested", s.ID, s.payload()); err != nil {
		return err
	}
	s.refunded = true
	return nil
}

func (a *app) inventoryCall(ctx context.Context, s saga) (int, error) {
	req, err := requestJSON(ctx, a.inventoryURL+"/internal/reservations/"+strings.ToLower(s.phase),
		reservationAction{Reservation: s.reservation, Order: s.ID, User: s.user, Deadline: s.deadline})
	if err != nil {
		return 0, err
	}
	req.Header.Set("X-Service-Token", a.serviceKey)
	res, err := client.Do(req)
	if err != nil {
		return 0, err
	}
	defer res.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, 16384))
	return res.StatusCode, nil
}
