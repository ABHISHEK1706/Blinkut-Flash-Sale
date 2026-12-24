package main

import (
	"context"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	requests = promauto.NewCounterVec(prometheus.CounterOpts{Name: "blinkut_http_requests_total", Help: "Completed HTTP requests."}, []string{"service", "route", "status"})
	duration = promauto.NewHistogramVec(prometheus.HistogramOpts{Name: "blinkut_http_duration_seconds", Help: "HTTP request duration.", Buckets: []float64{.005, .01, .025, .05, .1, .2, .35, .5, .75, 1, 2, 4}}, []string{"service", "route"})
	outcomes = promauto.NewCounterVec(prometheus.CounterOpts{Name: "blinkut_outcomes_total", Help: "Domain outcomes and retryable failures."}, []string{"service", "reason"})
	eventLag = promauto.NewHistogramVec(prometheus.HistogramOpts{Name: "blinkut_event_lag_seconds", Help: "Time from outbox insertion to successful event application."}, []string{"consumer"})
)

type traceKey struct{}

func trace(ctx context.Context) string {
	if id, ok := ctx.Value(traceKey{}).(string); ok {
		return id
	}
	return "system"
}

func withTrace(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, traceKey{}, id)
}

func (a *app) unavailable(w http.ResponseWriter, r *http.Request, reason string, err error) {
	a.report(r.Context(), reason, err)
	fail(w, 503, reason)
}

func (a *app) report(ctx context.Context, reason string, err error) {
	outcomes.WithLabelValues(a.role, reason).Inc()
	slog.Warn("operation_failed", "service", a.role, "reason", reason, "correlation_id", trace(ctx), "error", err)
}

type recorder struct {
	http.ResponseWriter
	status int
}

func (r *recorder) WriteHeader(status int) {
	if r.status == 0 {
		r.status = status
		r.ResponseWriter.WriteHeader(status)
	}
}

func (r *recorder) Write(b []byte) (int, error) {
	if r.status == 0 {
		r.WriteHeader(200)
	}
	return r.ResponseWriter.Write(b)
}

func (a *app) instrument(next *http.ServeMux) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/metrics" || r.URL.Path == "/healthz" {
			next.ServeHTTP(w, r)
			return
		}
		start := time.Now()
		id := r.Header.Get("X-Correlation-ID")
		if !validID.MatchString(id) {
			id = identifier()
		}
		r.Header.Set("X-Correlation-ID", id)
		w.Header().Set("X-Correlation-ID", id)
		r = r.WithContext(withTrace(r.Context(), id))
		logged := &recorder{ResponseWriter: w}
		next.ServeHTTP(logged, r)
		status := logged.status
		if status == 0 {
			status = 200
		}
		route := r.Pattern
		if route == "" {
			route = "unmatched"
		}
		requests.WithLabelValues(a.role, route, strconv.Itoa(status)).Inc()
		duration.WithLabelValues(a.role, route).Observe(time.Since(start).Seconds())
		// Keep the hot successful and sold-out reserve paths out of the log write path.
		if status >= 500 || (a.role == "checkout" && status != 404) {
			slog.Info("http_request", "service", a.role, "route", route, "status", status, "duration_ms", time.Since(start).Milliseconds(), "correlation_id", id)
		}
	})
}
