package main

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestWebhookVerification(t *testing.T) {
	const secret = "whsec_fixture"
	now := time.Unix(1_800_000_000, 0)
	body := []byte(`{"order_id":"order:1","status":"SUCCEEDED"}`)
	good := webhookSignature(secret, now.Unix(), body)
	tests := []struct {
		name   string
		header string
		body   []byte
		want   bool
	}{
		{"exact raw body", good, body, true},
		{"whitespace changes signature", good, append([]byte(" "), body...), false},
		{"old timestamp", webhookSignature(secret, now.Unix()-301, body), body, false},
		{"future timestamp", webhookSignature(secret, now.Unix()+301, body), body, false},
		{"different secret", webhookSignature("fixture_mismatch", now.Unix(), body), body, false},
		{"missing signature", "t=1800000000", body, false},
		{"invalid timestamp", "t=oops,v1=" + strings.Repeat("0", 64), body, false},
		{"uppercase hex", "t=1800000000,v1=" + strings.ToUpper(good[strings.Index(good, "v1=")+3:]), body, true},
		{"v1 before t", "v1=" + good[strings.Index(good, "v1=")+3:] + ",t=1800000000", body, true},
		{"spaces after comma", strings.Replace(good, ",", ", ", 1), body, true},
		{"rotated secrets, second matches", "t=1800000000,v1=" + strings.Repeat("0", 64) + "," + good[strings.Index(good, "v1="):], body, true},
		{"only wrong v1 values", "t=1800000000,v1=" + strings.Repeat("0", 64) + ",v1=" + strings.Repeat("1", 64), body, false},
		{"empty header", "", body, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := verifyWebhook(secret, tc.header, tc.body, now); got != tc.want {
				t.Errorf("verifyWebhook returned %t, want %t", got, tc.want)
			}
		})
	}
}

func TestParseWebhookShapes(t *testing.T) {
	tests := []struct {
		name, body, order, status, event string
	}{
		{"mock flat", `{"event_id":"e1","order_id":"o1","status":"SUCCEEDED"}`, "o1", "SUCCEEDED", "e1"},
		{"lowercase failed", `{"order_id":"o1","status":"failed"}`, "o1", "FAILED", "payment:o1:FAILED"},
		{"camelCase", `{"orderId":"o1","status":"paid"}`, "o1", "SUCCEEDED", "payment:o1:SUCCEEDED"},
		{"captured", `{"order_id":"o1","status":"CAPTURED"}`, "o1", "SUCCEEDED", "payment:o1:SUCCEEDED"},
		{"event type nested", `{"id":"evt_1","type":"payment.succeeded","data":{"order_id":"o1"}}`, "o1", "SUCCEEDED", "evt_1"},
		{"stripe-like failure", `{"id":"evt_2","type":"payment_intent.payment_failed","data":{"object":{"id":"pi_1","status":"requires_payment_method","metadata":{"order_id":"o1"}}}}`, "o1", "FAILED", "evt_2"},
		{"payment_status", `{"order_id":"o1","payment_status":"declined","payment_id":"pay_9"}`, "o1", "FAILED", "pay_9"},
		{"boolean paid", `{"order_id":"o1","paid":true}`, "o1", "SUCCEEDED", "payment:o1:SUCCEEDED"},
		{"numeric event id", `{"order_id":"o1","status":"success","event_id":42}`, "o1", "SUCCEEDED", "42"},
		{"order id as top-level id", `{"id":"o1","status":"succeeded"}`, "o1", "SUCCEEDED", "payment:o1:SUCCEEDED"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := parseWebhook([]byte(tc.body))
			if err != nil {
				t.Fatalf("parseWebhook: %v", err)
			}
			if got.Order != tc.order || got.Status != tc.status || got.Event != tc.event {
				t.Errorf("got %+v, want order=%s status=%s event=%s", got, tc.order, tc.status, tc.event)
			}
		})
	}
	for _, bad := range []string{`{"status":"succeeded"}`, `{"order_id":"o1","status":"pending"}`, `[]`, `{`} {
		if _, err := parseWebhook([]byte(bad)); err == nil {
			t.Errorf("parseWebhook(%s) should fail", bad)
		}
	}
}

func TestFlexibleIdentifiers(t *testing.T) {
	var in reserveInput
	if err := json.Unmarshal([]byte(`{"store_id":7,"product_id":"p-1","qty":2}`), &in); err != nil {
		t.Fatal(err)
	}
	if in != (reserveInput{Store: "7", Product: "p-1", Qty: 2}) {
		t.Errorf("got %+v", in)
	}
	for _, bad := range []string{`{"store_id":1.5}`, `{"store_id":true}`, `{"store_id":{}}`} {
		if err := json.Unmarshal([]byte(bad), &in); err == nil {
			t.Errorf("%s should be rejected", bad)
		}
	}
}

func TestMockDelay(t *testing.T) {
	t.Setenv("MOCK_PAYMENT_DELAY_MS", "")
	t.Setenv("EVAL_ENABLED", "false")
	if got := mockDelayMS(); got != 1200 {
		t.Errorf("default delay %d, want 1200", got)
	}
	t.Setenv("EVAL_ENABLED", "true")
	t.Setenv("PAYMENT_TIMEOUT_SECONDS", "25")
	if got := mockDelayMS(); got != 10000 {
		t.Errorf("eval delay %d, want 10000", got)
	}
	t.Setenv("PAYMENT_TIMEOUT_SECONDS", "6")
	if got := mockDelayMS(); got != 2400 {
		t.Errorf("eval delay with short deadline %d, want 2400", got)
	}
	t.Setenv("MOCK_PAYMENT_DELAY_MS", "0")
	if got := mockDelayMS(); got != 0 {
		t.Errorf("explicit delay %d, want 0", got)
	}
}
