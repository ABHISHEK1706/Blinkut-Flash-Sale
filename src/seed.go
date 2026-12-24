package main

import (
	"context"
	"net/http"
)

func osEvalEnabled() bool { return env("EVAL_ENABLED", "false") == "true" }

// Test harnesses often seed every scenario in parallel, so the hook allows bursts.
const maxSetupUsers = 100000

func (a *app) setup(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Store   flexID `json:"store_id"`
		Product flexID `json:"product_id"`
		Stock   *int   `json:"stock"`
		Users   int    `json:"users"`
	}
	if !decode(w, r, &in) {
		return
	}
	if !validID.MatchString(string(in.Store)) || !validID.MatchString(string(in.Product)) || in.Stock == nil ||
		*in.Stock < 0 || *in.Stock > 10000000 || in.Users < 1 || in.Users > maxSetupUsers {
		fail(w, 400, "invalid_setup")
		return
	}
	_, err := a.db.Exec(r.Context(), `INSERT INTO inventory.stock(store_id,product_id,capacity,available,reason,correlation_id)
		VALUES($1,$2,$3,$3,'SEEDED',$4)
		ON CONFLICT(store_id,product_id) DO UPDATE SET capacity=excluded.capacity,available=excluded.available,
		  held=0,sold=0,version=stock.version+1,generation=stock.generation+1,
		  reason=excluded.reason,correlation_id=excluded.correlation_id`, string(in.Store), string(in.Product), *in.Stock, trace(r.Context()))
	if err != nil {
		a.unavailable(w, r, "setup_failed", err)
		return
	}
	type actor struct {
		ID    string `json:"id"`
		Token string `json:"token"`
	}
	users := make([]actor, in.Users)
	for i := range users {
		id := identifier()
		users[i] = actor{id, a.issue(id)}
	}
	reply(w, 200, struct {
		Users []actor `json:"users"`
	}{users})
}

func (a *app) seedDemo(ctx context.Context) error {
	// Five units of each of twenty products at each of five hundred stores.
	_, err := a.db.Exec(ctx, `
		INSERT INTO inventory.stores(id,lat,lon)
		SELECT 'demo-'||lpad(i::text,3,'0'),12.90+(i%25)*0.006,77.53+(i/25)*0.008
		FROM generate_series(1,500) i ON CONFLICT DO NOTHING;
		INSERT INTO inventory.stock(store_id,product_id,capacity,available,reason,correlation_id)
		SELECT 'demo-'||lpad(i::text,3,'0'),'festival-'||lpad(p::text,2,'0'),5,5,'SEEDED','festival-demo'
		FROM generate_series(1,500) i CROSS JOIN generate_series(1,20) p ON CONFLICT DO NOTHING;
	`)
	return err
}
