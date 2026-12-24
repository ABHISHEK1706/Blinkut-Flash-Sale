package main

import (
	"bytes"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"
)

var validID = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.:-]{0,95}$`)

// flexID accepts a JSON string or integer, so {"store_id": 7} behaves like {"store_id": "7"}.
type flexID string

func (f *flexID) UnmarshalJSON(b []byte) error {
	var text string
	if err := json.Unmarshal(b, &text); err == nil {
		*f = flexID(text)
		return nil
	}
	decoder := json.NewDecoder(bytes.NewReader(b))
	decoder.UseNumber()
	var n json.Number
	if err := decoder.Decode(&n); err != nil {
		return err
	}
	if _, err := n.Int64(); err != nil {
		return errors.New("identifier must be a string or an integer")
	}
	*f = flexID(n.String())
	return nil
}

func identifier() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(err)
	}
	return hex.EncodeToString(b[:])
}

func sign(secret, message string) string {
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write([]byte(message))
	return hex.EncodeToString(mac.Sum(nil))
}

func equal(a, b string) bool { return subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1 }

func (a *app) issue(user string) string {
	claims := user + "." + strconv.FormatInt(time.Now().Add(24*time.Hour).Unix(), 10)
	return claims + "." + sign(a.tokenKey, claims)
}

func (a *app) user(r *http.Request) string {
	value, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok {
		return ""
	}
	parts := strings.Split(value, ".")
	if len(parts) != 3 || !validID.MatchString(parts[0]) {
		return ""
	}
	expiry, err := strconv.ParseInt(parts[1], 10, 64)
	if err != nil || time.Now().Unix() >= expiry || !equal(parts[2], sign(a.tokenKey, parts[0]+"."+parts[1])) {
		return ""
	}
	return parts[0]
}

func (a *app) authenticated(next func(http.ResponseWriter, *http.Request, string)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		user := a.user(r)
		if user == "" {
			fail(w, 401, "unauthorized")
			return
		}
		next(w, r, user)
	}
}

func (a *app) internal(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !equal(a.serviceKey, r.Header.Get("X-Service-Token")) {
			fail(w, 401, "unauthorized")
			return
		}
		next(w, r)
	}
}
