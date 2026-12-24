package main

import (
	"context"
	"encoding/json"
	"net/http"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"golang.org/x/sync/singleflight"
)

type product struct {
	ID        string    `json:"product_id"`
	Available int       `json:"available"`
	Version   int64     `json:"version"`
	Updated   time.Time `json:"updated_at"`
}

type stockSnapshot struct {
	SoldDelta  int    `json:"sold_delta"`
	Store      string `json:"store_id"`
	Product    string `json:"product_id"`
	Capacity   int    `json:"capacity"`
	Available  int    `json:"available"`
	Held       int    `json:"held"`
	Sold       int    `json:"sold"`
	Version    int64  `json:"version"`
	Generation int64  `json:"generation"`
	Reason     string `json:"reason"`
}

type cachedStore struct {
	products []product
	at       time.Time
}

type catalogCache struct {
	mu      sync.Mutex
	entries map[string]cachedStore
	epoch   uint64
	flights singleflight.Group
}

func (a *app) catalog(ctx context.Context, mux *http.ServeMux) {
	cache := &catalogCache{entries: make(map[string]cachedStore)}
	go a.consume(ctx, "catalog", func(ctx context.Context, e event) error {
		if e.Kind != "InventoryStockChanged" {
			return nil
		}
		var p stockSnapshot
		if json.Unmarshal(e.Data, &p) != nil || p.Version < 1 || p.Generation < 1 || p.SoldDelta < 0 || p.SoldDelta > p.Sold || p.Available < 0 || p.Held < 0 || p.Sold < 0 ||
			p.Capacity != p.Available+p.Held+p.Sold || !validID.MatchString(p.Store) || !validID.MatchString(p.Product) ||
			e.Key != p.Store+"/"+p.Product {
			return poison
		}
		tag, err := a.db.Exec(ctx, `WITH sale AS (
            INSERT INTO catalog.sales(event_id,store_id,product_id,qty,sold_at)
            SELECT $7,$1,$2,$8::integer,$6 WHERE $8::integer>0 ON CONFLICT DO NOTHING
        )
        INSERT INTO catalog.products(store_id,product_id,available,version,sold,updated_at)
        VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT(store_id,product_id) DO UPDATE SET
        available=excluded.available,version=excluded.version,sold=excluded.sold,updated_at=excluded.updated_at
        WHERE products.version<excluded.version`, p.Store, p.Product, p.Available, p.Version, p.Sold, e.At, e.ID, p.SoldDelta)
		if err == nil && tag.RowsAffected() > 0 {
			cache.mu.Lock()
			cache.epoch++
			if old, ok := cache.entries[p.Store]; ok {
				// Keep the last response for stale-on-error while forcing the next read to refresh.
				old.at = time.Time{}
				cache.entries[p.Store] = old
			}
			cache.mu.Unlock()
			eventLag.WithLabelValues("catalog").Observe(time.Since(e.At).Seconds())
		}
		return err
	})
	mux.HandleFunc("GET /api/stores/{storeId}/restock", a.restock)
	mux.HandleFunc("GET /api/stores/{storeId}/products", func(w http.ResponseWriter, r *http.Request) {
		store := r.PathValue("storeId")
		if !validID.MatchString(store) {
			fail(w, 400, "invalid_store")
			return
		}
		cache.mu.Lock()
		old, hasOld := cache.entries[store]
		cache.mu.Unlock()
		if hasOld && time.Since(old.at) < time.Second {
			catalogReply(w, store, old.products, false)
			return
		}
		ch := cache.flights.DoChan(store, func() (any, error) {
			cache.mu.Lock()
			epoch := cache.epoch
			cache.mu.Unlock()
			query, cancel := context.WithTimeout(ctx, 400*time.Millisecond)
			defer cancel()
			rows, err := a.db.Query(query, `SELECT product_id,available,version,updated_at FROM catalog.products WHERE store_id=$1 ORDER BY product_id`, store)
			if err != nil {
				return nil, err
			}
			items, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (product, error) {
				var p product
				err := row.Scan(&p.ID, &p.Available, &p.Version, &p.Updated)
				return p, err
			})
			if err != nil {
				return nil, err
			}
			if items == nil {
				items = []product{}
			}
			cache.mu.Lock()
			if len(cache.entries) >= 2048 {
				clear(cache.entries)
			}
			entry := cachedStore{products: items}
			if cache.epoch == epoch {
				entry.at = time.Now()
			}
			cache.entries[store] = entry
			cache.mu.Unlock()
			return items, nil
		})
		select {
		case <-r.Context().Done():
			return
		case result := <-ch:
			if result.Err == nil {
				catalogReply(w, store, result.Val.([]product), false)
				return
			}
			if hasOld {
				outcomes.WithLabelValues(a.role, "stale_cache_served").Inc()
				catalogReply(w, store, old.products, true)
				return
			}
			a.unavailable(w, r, "catalog_unavailable", result.Err)
		}
	})
}

func catalogReply(w http.ResponseWriter, store string, items []product, stale bool) {
	w.Header().Set("Cache-Control", "no-store")
	reply(w, 200, struct {
		Store    string    `json:"store_id"`
		Products []product `json:"products"`
		Stale    bool      `json:"stale"`
	}{store, items, stale})
}

func (a *app) replayCatalog(ctx context.Context) error {
	_, err := a.db.Exec(ctx, `WITH rebuilt_sales AS (
 INSERT INTO catalog.sales(event_id,store_id,product_id,qty,sold_at)
 SELECT id,data->>'store_id',data->>'product_id',(data->>'sold_delta')::integer,occurred_at FROM bus.outbox
 WHERE kind='InventoryStockChanged' AND (data->>'sold_delta')::integer>0 ON CONFLICT DO NOTHING
 ), snapshots AS (
		SELECT DISTINCT ON (aggregate_key) data,occurred_at FROM bus.outbox
		WHERE kind='InventoryStockChanged' ORDER BY aggregate_key,(data->>'version')::bigint DESC
	)
	INSERT INTO catalog.products(store_id,product_id,available,version,sold,updated_at)
	SELECT data->>'store_id',data->>'product_id',(data->>'available')::integer,
		(data->>'version')::bigint,(data->>'sold')::integer,occurred_at FROM snapshots
	ON CONFLICT(store_id,product_id) DO UPDATE SET available=excluded.available,version=excluded.version,
		sold=excluded.sold,updated_at=excluded.updated_at WHERE products.version<excluded.version`)
	return err
}
