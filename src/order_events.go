package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"time"
)

type orderEvent struct {
	Order       string `json:"order_id"`
	Reservation string `json:"reservation_id"`
	Status      string `json:"status,omitempty"`
	Reason      string `json:"reason,omitempty"`
}

func parseOrderEvent(e event) (orderEvent, error) {
	var p orderEvent
	if json.Unmarshal(e.Data, &p) != nil || !validID.MatchString(p.Order) || p.Order != e.Key || !validID.MatchString(p.Reservation) {
		return p, poison
	}
	return p, nil
}

func (a *app) notify(ctx context.Context, e event) error {
	if e.Kind != "OrderFinalized" {
		return nil
	}
	p, err := parseOrderEvent(e)
	if err != nil {
		return err
	}
	if p.Status != "CONFIRMED" && p.Status != "CANCELLED" {
		return poison
	}
	tag, err := a.db.Exec(ctx, `INSERT INTO worker.notifications(order_id,event_id,status,reason,correlation_id)
		VALUES($1,$2,$3,$4,$5) ON CONFLICT DO NOTHING`, p.Order, e.ID, p.Status, p.Reason, e.Corr)
	if err == nil && tag.RowsAffected() > 0 {
		eventLag.WithLabelValues("notification").Observe(time.Since(e.At).Seconds())
		slog.Info("notification_delivered", "service", a.role, "order_id", p.Order, "status", p.Status, "correlation_id", e.Corr)
	}
	return err
}
