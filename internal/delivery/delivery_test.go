package delivery

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/liqianxiong/rc_liqianxiong/internal/store"
)

func TestClassify(t *testing.T) {
	cases := []struct {
		name   string
		status int
		err    error
		want   string
	}{
		{"network error", 0, errors.New("connection refused"), OutcomeRetryable},
		{"200 ok", 200, nil, OutcomeSuccess},
		{"204 no content", 204, nil, OutcomeSuccess},
		{"408 timeout", 408, nil, OutcomeRetryable},
		{"429 rate limited", 429, nil, OutcomeRetryable},
		{"500 server error", 500, nil, OutcomeRetryable},
		{"503 unavailable", 503, nil, OutcomeRetryable},
		{"400 bad request", 400, nil, OutcomePermanent},
		{"401 unauthorized", 401, nil, OutcomePermanent},
		{"404 not found", 404, nil, OutcomePermanent},
		{"301 redirect", 301, nil, OutcomePermanent},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := Classify(c.status, c.err); got != c.want {
				t.Errorf("Classify(%d, %v) = %q, want %q", c.status, c.err, got, c.want)
			}
		})
	}
}

func TestBackoffBounds(t *testing.T) {
	schedule := []time.Duration{time.Second, 2 * time.Second, 4 * time.Second}
	cases := []struct {
		attempt int
		base    time.Duration
	}{
		{1, time.Second},
		{2, 2 * time.Second},
		{3, 4 * time.Second},
		{10, 4 * time.Second}, // 超出退避表，沿用最后一档
		{0, time.Second},      // 防御：非法输入退到第一档
	}
	for _, c := range cases {
		for i := 0; i < 50; i++ {
			d := Backoff(schedule, c.attempt)
			lo := time.Duration(float64(c.base) * 0.8)
			hi := time.Duration(float64(c.base) * 1.2)
			if d < lo || d > hi {
				t.Fatalf("Backoff(attempt=%d) = %v, want in [%v, %v]", c.attempt, d, lo, hi)
			}
		}
	}
}

func TestSenderBuildsRequest(t *testing.T) {
	var got struct {
		method, path, contentType, custom, idem, body string
	}
	recv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		got.method, got.path, got.body = r.Method, r.URL.Path, string(b)
		got.contentType = r.Header.Get("Content-Type")
		got.custom = r.Header.Get("X-Vendor-Token")
		got.idem = r.Header.Get("X-Idempotency-Key")
		w.WriteHeader(http.StatusOK)
	}))
	defer recv.Close()

	res := NewSender(2*time.Second).Send(context.Background(), &store.Task{
		URL:            recv.URL + "/hook",
		Method:         http.MethodPost,
		Headers:        map[string]string{"X-Vendor-Token": "secret"},
		Body:           []byte(`{"event":"paid"}`),
		IdempotencyKey: "order-1",
	})
	if res.Err != nil || res.HTTPStatus != 200 {
		t.Fatalf("Send: status=%d err=%v", res.HTTPStatus, res.Err)
	}
	if got.method != "POST" || got.path != "/hook" || got.body != `{"event":"paid"}` {
		t.Errorf("request mismatch: %+v", got)
	}
	if got.contentType != "application/json" {
		t.Errorf("Content-Type = %q, want default application/json", got.contentType)
	}
	if got.custom != "secret" || got.idem != "order-1" {
		t.Errorf("headers mismatch: %+v", got)
	}
}

func TestSenderDoesNotFollowRedirect(t *testing.T) {
	recv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "http://example.invalid/elsewhere", http.StatusFound)
	}))
	defer recv.Close()

	res := NewSender(2*time.Second).Send(context.Background(), &store.Task{
		URL: recv.URL, Method: http.MethodPost,
	})
	if res.Err != nil {
		t.Fatalf("Send err = %v", res.Err)
	}
	if res.HTTPStatus != http.StatusFound {
		t.Fatalf("status = %d, want 302 (redirect must not be followed)", res.HTTPStatus)
	}
	if Classify(res.HTTPStatus, nil) != OutcomePermanent {
		t.Fatal("redirect should classify as permanent failure")
	}
}
