package main

import (
	"errors"
	"net/http"

	"github.com/jackc/pgx/v5"
)

func (a *app) nearestEndpoint(admit *permits, rate *rateWindow) func(http.ResponseWriter, *http.Request, string) {
	return func(w http.ResponseWriter, r *http.Request, user string) {
		var in struct {
			Product   flexID   `json:"product_id"`
			Qty       int      `json:"qty"`
			Latitude  *float64 `json:"latitude"`
			Longitude *float64 `json:"longitude"`
		}
		if !decode(w, r, &in) {
			return
		}
		if !validID.MatchString(string(in.Product)) || in.Qty < 1 || in.Qty > 10000 || in.Latitude == nil || in.Longitude == nil ||
			*in.Latitude < -90 || *in.Latitude > 90 || *in.Longitude < -180 || *in.Longitude > 180 {
			fail(w, 400, "invalid_location_or_product")
			return
		}
		if !rate.allow(user) {
			shed(w, a.role, "user_rate_limit")
			return
		}
		// A saturated closest store returns 429 so retrying does not skip a potentially viable store.
		leave, ok := admit.enter(r.Context(), "nearest/"+string(in.Product))
		if !ok {
			shed(w, a.role, "waiting_room_full")
			return
		}
		defer func() {
			if leave != nil {
				leave()
			}
		}()
		rows, err := a.db.Query(r.Context(), `SELECT s.id FROM inventory.stores s JOIN inventory.stock i ON i.store_id=s.id
			WHERE i.product_id=$1 AND i.available>=$2
			ORDER BY (sin(radians(s.lat-$3)/2)^2+cos(radians($3))*cos(radians(s.lat))*sin(radians(s.lon-$4)/2)^2),s.id`,
			string(in.Product), in.Qty, *in.Latitude, *in.Longitude)
		if err != nil {
			a.unavailable(w, r, "nearest_lookup_failed", err)
			return
		}
		candidates, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			a.unavailable(w, r, "nearest_lookup_failed", err)
			return
		}
		for _, store := range candidates {
			// Release the discovery permit before acquiring the shared store/product gate.
			// The previous query already bounded discovery concurrency.
			if leave != nil {
				leave()
				leave = nil
			}
			release, ok := admit.enter(r.Context(), store+"/"+string(in.Product))
			if !ok {
				shed(w, a.role, "waiting_room_full")
				return
			}
			id, err := a.reserve(r.Context(), user, "", reserveInput{store, string(in.Product), in.Qty})
			release()
			if errors.Is(err, pgx.ErrNoRows) {
				continue
			}
			if err != nil {
				a.unavailable(w, r, "nearest_reservation_failed", err)
				return
			}
			reply(w, 201, map[string]string{"store_id": store, "reservation_id": id})
			return
		}
		fail(w, 409, "sold_out")
	}
}
