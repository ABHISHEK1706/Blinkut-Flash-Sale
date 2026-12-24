package main

import (
	"net/http"

	"github.com/jackc/pgx/v5"
)

type restockSuggestion struct {
	Product      string `json:"product_id"`
	Available    int    `json:"available"`
	SoldLastHour int64  `json:"sold_last_hour"`
	Suggested    int64  `json:"suggested_qty"`
}

func (a *app) restock(w http.ResponseWriter, r *http.Request) {
	store := r.PathValue("storeId")
	if !validID.MatchString(store) {
		fail(w, 400, "invalid_store")
		return
	}
	rows, err := a.db.Query(r.Context(), `WITH demand AS (
		SELECT product_id,sum(qty) AS sold FROM catalog.sales WHERE store_id=$1 AND sold_at>=now()-interval '1 hour'
		GROUP BY product_id
	)
	SELECT p.product_id,p.available,d.sold,(d.sold*2-p.available) AS suggested
	FROM catalog.products p JOIN demand d USING(product_id)
	WHERE p.store_id=$1 AND d.sold*2>p.available ORDER BY suggested DESC,p.product_id`, store)
	if err != nil {
		a.unavailable(w, r, "restock_unavailable", err)
		return
	}
	items, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (restockSuggestion, error) {
		var item restockSuggestion
		err := row.Scan(&item.Product, &item.Available, &item.SoldLastHour, &item.Suggested)
		return item, err
	})
	if err != nil {
		a.unavailable(w, r, "restock_unavailable", err)
		return
	}
	if items == nil {
		items = []restockSuggestion{}
	}
	reply(w, 200, map[string]any{"store_id": store, "window_minutes": 60, "coverage_minutes": 120, "suggestions": items})
}
