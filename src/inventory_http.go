package main

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5"
)

func (a *app) inventory(ctx context.Context, mux *http.ServeMux) {
	admit := newPermits()
	rate := &rateWindow{limit: max(1, number("USER_RESERVE_RPS", 12))}
	mux.HandleFunc("POST /api/cart/reserve", a.authenticated(func(w http.ResponseWriter, r *http.Request, user string) {
		var input reserveInput
		if !decode(w, r, &input) {
			return
		}
		if !validID.MatchString(input.Store) || !validID.MatchString(input.Product) || input.Qty <= 0 || input.Qty > 10000 {
			fail(w, 400, "invalid_reservation")
			return
		}
		key := r.Header.Get("Idempotency-Key")
		if len(key) > 128 {
			fail(w, 400, "invalid_idempotency_key")
			return
		}
		if !rate.allow(user) {
			shed(w, a.role, "user_rate_limit")
			return
		}
		leave, ok := admit.enter(r.Context(), input.Store+"/"+input.Product)
		if !ok {
			shed(w, a.role, "waiting_room_full")
			return
		}
		defer leave()
		op, cancel := context.WithTimeout(r.Context(), 650*time.Millisecond)
		defer cancel()
		if key != "" {
			key = "reserve:" + key
		}
		id, err := a.reserve(op, user, key, input)
		switch {
		case errors.Is(err, pgx.ErrNoRows):
			fail(w, 409, "sold_out")
		case errors.Is(err, errConflict):
			fail(w, 409, "idempotency_conflict")
		case errors.Is(err, context.DeadlineExceeded):
			shed(w, a.role, "inventory_busy")
		case err != nil:
			a.unavailable(w, r, "inventory_unavailable", err)
		default:
			reply(w, 201, map[string]string{"reservation_id": id})
		}
	}))
	mux.HandleFunc("POST /api/cart/reserve-nearest", a.authenticated(a.nearestEndpoint(admit, rate)))
	if osEvalEnabled() {
		setupRate := &rateWindow{limit: max(1, number("EVAL_SETUP_RPS", 200))}
		mux.HandleFunc("POST /api/eval/setup", func(w http.ResponseWriter, r *http.Request) {
			if !setupRate.allow("setup") {
				shed(w, a.role, "setup_rate_limit")
				return
			}
			a.setup(w, r)
		})
	}
	mux.HandleFunc("POST /internal/reservations/{action}", a.internal(func(w http.ResponseWriter, r *http.Request) {
		action := r.PathValue("action")
		if action != "claim" && action != "confirm" && action != "release" {
			fail(w, 404, "not_found")
			return
		}
		var input reservationAction
		if !decode(w, r, &input) {
			return
		}
		if !validID.MatchString(input.Reservation) || !validID.MatchString(input.Order) || !validID.MatchString(input.User) {
			fail(w, 400, "invalid_action")
			return
		}
		err := a.transition(r.Context(), action, input)
		switch {
		case errors.Is(err, errNotFound):
			fail(w, 404, "reservation_not_found")
		case errors.Is(err, errConflict):
			fail(w, 409, "reservation_unavailable")
		case err != nil:
			a.unavailable(w, r, "inventory_transition_failed", err)
		default:
			w.WriteHeader(204)
		}
	}))
	go every(ctx, 200*time.Millisecond, a.expire)
}
