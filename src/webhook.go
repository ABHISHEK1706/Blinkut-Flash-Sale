package main

import (
	"bytes"
	"crypto/hmac"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"
)

type webhook struct {
	Event  string `json:"event_id"`
	Order  string `json:"order_id"`
	Status string `json:"status"`
}

func webhookSignature(secret string, stamp int64, body []byte) string {
	t := strconv.FormatInt(stamp, 10)
	return "t=" + t + ",v1=" + sign(secret, t+"."+string(body))
}

// verifyWebhook accepts `t=<unix>,v1=<hex>` with fields in any order, optional spaces,
// several v1 values (key rotation) and hex in either case.
func verifyWebhook(secret, header string, body []byte, now time.Time) bool {
	var stamp string
	var candidates [][]byte
	for _, field := range strings.Split(header, ",") {
		key, value, ok := strings.Cut(strings.TrimSpace(field), "=")
		if !ok {
			continue
		}
		switch strings.TrimSpace(key) {
		case "t":
			if stamp == "" {
				stamp = strings.TrimSpace(value)
			}
		case "v1":
			if mac, err := hex.DecodeString(strings.TrimSpace(value)); err == nil && len(mac) == 32 {
				candidates = append(candidates, mac)
			}
		}
	}
	seconds, err := strconv.ParseInt(stamp, 10, 64)
	if err != nil || len(candidates) == 0 || seconds < now.Unix()-300 || seconds > now.Unix()+300 {
		return false
	}
	expected, _ := hex.DecodeString(sign(secret, stamp+"."+string(body)))
	matched := false
	for _, mac := range candidates {
		if hmac.Equal(mac, expected) {
			matched = true
		}
	}
	return matched
}

var (
	failureWords = map[string]bool{"failed": true, "failure": true, "fail": true, "declined": true, "canceled": true,
		"cancelled": true, "rejected": true, "expired": true, "error": true, "unpaid": true}
	successWords = map[string]bool{"succeeded": true, "success": true, "successful": true, "paid": true, "captured": true,
		"completed": true, "complete": true, "approved": true, "confirmed": true}
)

// paymentOutcome maps provider vocabularies such as "succeeded", "payment.succeeded",
// "payment_intent.payment_failed" or "CAPTURED" to SUCCEEDED or FAILED.
func paymentOutcome(value string) string {
	words := strings.FieldsFunc(strings.ToLower(value), func(r rune) bool {
		return r == '.' || r == '_' || r == '-' || r == ' ' || r == ':' || r == '/'
	})
	for _, word := range words {
		if failureWords[word] {
			return "FAILED"
		}
	}
	for _, word := range words {
		if successWords[word] {
			return "SUCCEEDED"
		}
	}
	return ""
}

// lookup follows a dotted path through decoded JSON and returns a string or integer as text.
func lookup(doc map[string]any, path string) (string, bool) {
	var current any = doc
	for _, part := range strings.Split(path, ".") {
		object, ok := current.(map[string]any)
		if !ok {
			return "", false
		}
		if current, ok = object[part]; !ok {
			return "", false
		}
	}
	switch v := current.(type) {
	case string:
		return v, v != ""
	case json.Number:
		return v.String(), true
	case bool:
		return strconv.FormatBool(v), true
	}
	return "", false
}

func first(doc map[string]any, paths ...string) string {
	for _, path := range paths {
		if v, ok := lookup(doc, path); ok {
			return v
		}
	}
	return ""
}

var (
	orderPaths = []string{"order_id", "orderId", "orderID", "data.order_id", "data.orderId",
		"data.object.order_id", "data.object.metadata.order_id", "metadata.order_id", "data.metadata.order_id",
		"object.order_id", "payment.order_id", "reference", "merchant_reference"}
	statusPaths = []string{"status", "payment_status", "paymentStatus", "outcome", "result", "state",
		"data.status", "data.payment_status", "data.object.status", "payment.status",
		"type", "event", "event_type", "eventType"}
	eventPaths = []string{"event_id", "eventId", "id", "data.event_id", "payment_id", "paymentId",
		"data.payment_id", "data.object.id", "payment.id"}
)

// parseWebhook understands the mock's flat {event_id, order_id, status} body and the common
// shapes of real providers: nested data/object payloads, camelCase keys and event types.
func parseWebhook(body []byte) (webhook, error) {
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.UseNumber()
	var doc map[string]any
	if err := decoder.Decode(&doc); err != nil || doc == nil {
		return webhook{}, errors.New("invalid_webhook")
	}
	in := webhook{Order: first(doc, orderPaths...)}
	if in.Order == "" {
		// Some providers put only the merchant's ID at the top level.
		if v, ok := lookup(doc, "id"); ok && first(doc, "type", "event") == "" {
			in.Order = v
		}
	}
	if !validID.MatchString(in.Order) {
		return in, errors.New("invalid_webhook")
	}
	for _, path := range statusPaths {
		if v, ok := lookup(doc, path); ok {
			if in.Status = paymentOutcome(v); in.Status != "" {
				break
			}
		}
	}
	if in.Status == "" {
		for _, path := range []string{"paid", "success", "succeeded", "data.paid", "data.success"} {
			if v, ok := lookup(doc, path); ok && (v == "true" || v == "false") {
				in.Status = map[string]string{"true": "SUCCEEDED", "false": "FAILED"}[v]
				break
			}
		}
	}
	if in.Status == "" {
		return in, errors.New("invalid_payment_status")
	}
	if in.Event = first(doc, eventPaths...); in.Event == in.Order {
		in.Event = ""
	}
	if in.Event == "" {
		// Without a provider event ID, one outcome per order is the natural deduplication key.
		in.Event = "payment:" + in.Order + ":" + in.Status
	}
	if len(in.Event) > 256 {
		return in, errors.New("invalid_event_id")
	}
	return in, nil
}

func (a *app) webhook(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 64<<10))
	if err != nil {
		fail(w, 400, "invalid_body")
		return
	}
	if !verifyWebhook(a.webhookKey, r.Header.Get("X-Signature"), body, time.Now()) {
		outcomes.WithLabelValues(a.role, "invalid_webhook_signature").Inc()
		fail(w, 401, "invalid_signature")
		return
	}
	in, err := parseWebhook(body)
	if err != nil {
		outcomes.WithLabelValues(a.role, err.Error()).Inc()
		fail(w, 400, err.Error())
		return
	}
	err = a.acceptPayment(r.Context(), in)
	switch {
	case errors.Is(err, errNotFound):
		fail(w, 404, "order_not_found")
	case errors.Is(err, errConflict):
		fail(w, 409, "webhook_event_conflict")
	case err != nil:
		a.unavailable(w, r, "webhook_unavailable", err)
	default:
		reply(w, 200, map[string]string{"status": "accepted", "order_id": in.Order, "outcome": in.Status})
	}
}
