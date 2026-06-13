// Package e2e 用真实的 HTTP 接收端（httptest）端到端验证完整链路：
// API 提交 -> 落库 -> 调度 -> 投递 -> 重试/死信 -> 手动复活。
package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/liqianxiong/rc_liqianxiong/internal/api"
	"github.com/liqianxiong/rc_liqianxiong/internal/delivery"
	"github.com/liqianxiong/rc_liqianxiong/internal/dispatcher"
	"github.com/liqianxiong/rc_liqianxiong/internal/store"

	"log/slog"
)

// startRelay 启动一套完整服务，重试间隔压缩到 10ms 以便测试快速收敛。
func startRelay(t *testing.T) (apiURL string) {
	t.Helper()
	st, err := store.Open(filepath.Join(t.TempDir(), "e2e.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { st.Close() })

	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	disp := dispatcher.New(st, delivery.NewSender(2*time.Second), dispatcher.Config{
		PollInterval: 10 * time.Millisecond,
		BatchSize:    16,
		Workers:      4,
		Lease:        5 * time.Second,
		Schedule:     []time.Duration{10 * time.Millisecond},
	}, log)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { disp.Run(ctx); close(done) }()
	t.Cleanup(func() { cancel(); <-done })

	srv := httptest.NewServer(api.New(st, log))
	t.Cleanup(srv.Close)
	return srv.URL
}

func submit(t *testing.T, apiURL string, payload map[string]any) (id string, status int, body map[string]any) {
	t.Helper()
	raw, _ := json.Marshal(payload)
	resp, err := http.Post(apiURL+"/v1/notifications", "application/json", bytes.NewReader(raw))
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	defer resp.Body.Close()
	body = map[string]any{}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	id, _ = body["id"].(string)
	return id, resp.StatusCode, body
}

// getTask 查询任务详情，返回 task 字段和 attempts 列表。
func getTask(t *testing.T, apiURL, id string) (task map[string]any, attempts []any) {
	t.Helper()
	resp, err := http.Get(apiURL + "/v1/notifications/" + id)
	if err != nil {
		t.Fatalf("get task: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("get task: status %d", resp.StatusCode)
	}
	var out struct {
		Task     map[string]any `json:"task"`
		Attempts []any          `json:"attempts"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatalf("decode task: %v", err)
	}
	return out.Task, out.Attempts
}

func waitForStatus(t *testing.T, apiURL, id, want string) (attempts []any) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		task, atts := getTask(t, apiURL, id)
		if task["status"] == want {
			return atts
		}
		time.Sleep(10 * time.Millisecond)
	}
	task, _ := getTask(t, apiURL, id)
	t.Fatalf("task %s did not reach %q in time, current: %v", id, want, task["status"])
	return nil
}

func TestDeliverSuccess(t *testing.T) {
	var calls atomic.Int32
	var gotBody atomic.Value
	var gotHeader atomic.Value
	recv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		b, _ := io.ReadAll(r.Body)
		gotBody.Store(string(b))
		gotHeader.Store(r.Header.Get("X-Vendor-Token"))
		w.WriteHeader(http.StatusOK)
	}))
	defer recv.Close()

	apiURL := startRelay(t)
	id, code, _ := submit(t, apiURL, map[string]any{
		"url":     recv.URL,
		"headers": map[string]string{"X-Vendor-Token": "tok-1"},
		"body":    map[string]any{"event": "user.registered", "user_id": 42},
	})
	if code != http.StatusAccepted {
		t.Fatalf("submit status = %d, want 202", code)
	}

	atts := waitForStatus(t, apiURL, id, store.StatusSucceeded)
	if len(atts) != 1 {
		t.Fatalf("attempts = %d, want 1", len(atts))
	}
	if n := calls.Load(); n != 1 {
		t.Errorf("receiver called %d times, want 1", n)
	}
	var sent map[string]any
	json.Unmarshal([]byte(gotBody.Load().(string)), &sent)
	if sent["event"] != "user.registered" {
		t.Errorf("delivered body = %v", gotBody.Load())
	}
	if gotHeader.Load() != "tok-1" {
		t.Errorf("vendor header = %v", gotHeader.Load())
	}
}

func TestRetryThenSucceed(t *testing.T) {
	var calls atomic.Int32
	recv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) <= 2 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer recv.Close()

	apiURL := startRelay(t)
	id, _, _ := submit(t, apiURL, map[string]any{"url": recv.URL, "body": "ping"})

	atts := waitForStatus(t, apiURL, id, store.StatusSucceeded)
	if len(atts) != 3 {
		t.Fatalf("attempts = %d, want 3 (2 failures + 1 success)", len(atts))
	}
	last := atts[2].(map[string]any)
	if last["outcome"] != delivery.OutcomeSuccess {
		t.Errorf("last attempt outcome = %v", last["outcome"])
	}
}

func TestRetryExhaustedToDead(t *testing.T) {
	recv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer recv.Close()

	apiURL := startRelay(t)
	id, _, _ := submit(t, apiURL, map[string]any{"url": recv.URL, "max_attempts": 2})

	atts := waitForStatus(t, apiURL, id, store.StatusDead)
	if len(atts) != 2 {
		t.Fatalf("attempts = %d, want 2 (max_attempts)", len(atts))
	}
}

func TestPermanentFailureFastFails(t *testing.T) {
	recv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer recv.Close()

	apiURL := startRelay(t)
	id, _, _ := submit(t, apiURL, map[string]any{"url": recv.URL, "max_attempts": 10})

	atts := waitForStatus(t, apiURL, id, store.StatusDead)
	if len(atts) != 1 {
		t.Fatalf("attempts = %d, want 1 (4xx 不应重试)", len(atts))
	}
	if atts[0].(map[string]any)["outcome"] != delivery.OutcomePermanent {
		t.Errorf("outcome = %v, want permanent", atts[0].(map[string]any)["outcome"])
	}
}

func TestManualRetryRevivesDeadTask(t *testing.T) {
	var healthy atomic.Bool
	recv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if healthy.Load() {
			w.WriteHeader(http.StatusOK)
		} else {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	}))
	defer recv.Close()

	apiURL := startRelay(t)
	id, _, _ := submit(t, apiURL, map[string]any{"url": recv.URL, "max_attempts": 1})
	waitForStatus(t, apiURL, id, store.StatusDead)

	healthy.Store(true) // 外部系统恢复
	resp, err := http.Post(apiURL+"/v1/notifications/"+id+"/retry", "application/json", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("retry status = %d, want 202", resp.StatusCode)
	}
	waitForStatus(t, apiURL, id, store.StatusSucceeded)
}

func TestIdempotentSubmit(t *testing.T) {
	var calls atomic.Int32
	recv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer recv.Close()

	apiURL := startRelay(t)
	payload := map[string]any{"url": recv.URL, "idempotency_key": "order-7", "body": "x"}

	id1, code1, _ := submit(t, apiURL, payload)
	if code1 != http.StatusAccepted {
		t.Fatalf("first submit status = %d", code1)
	}
	id2, code2, body2 := submit(t, apiURL, payload)
	if code2 != http.StatusOK || id2 != id1 || body2["deduplicated"] != true {
		t.Fatalf("dedupe failed: code=%d id1=%s id2=%s body=%v", code2, id1, id2, body2)
	}

	waitForStatus(t, apiURL, id1, store.StatusSucceeded)
	time.Sleep(50 * time.Millisecond) // 留出窗口观察是否有多余投递
	if n := calls.Load(); n != 1 {
		t.Errorf("receiver called %d times, want 1", n)
	}
}

// TestGracefulShutdownCompletesInFlight：停机不得中断在途投递、不得把
// 取消记成失败尝试——否则一次普通重启就会烧掉任务的重试预算。
func TestGracefulShutdownCompletesInFlight(t *testing.T) {
	var calls atomic.Int32
	recv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		time.Sleep(300 * time.Millisecond) // 慢对端：保证取消发生在投递途中
		w.WriteHeader(http.StatusOK)
	}))
	defer recv.Close()

	st, err := store.Open(filepath.Join(t.TempDir(), "shutdown.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	disp := dispatcher.New(st, delivery.NewSender(2*time.Second), dispatcher.Config{
		PollInterval: 10 * time.Millisecond,
		Workers:      1,
		Lease:        5 * time.Second,
		Schedule:     []time.Duration{10 * time.Millisecond},
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { disp.Run(ctx); close(done) }()

	now := time.Now()
	task := &store.Task{
		ID: "ntf_shutdown", URL: recv.URL, Method: http.MethodPost,
		Status: store.StatusPending, MaxAttempts: 1,
		NextAttemptAt: now, CreatedAt: now, UpdatedAt: now,
	}
	if _, _, err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}

	// 等任务进入在途，再触发"停机"
	deadline := time.Now().Add(3 * time.Second)
	for calls.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if calls.Load() == 0 {
		t.Fatal("delivery never started")
	}
	cancel()
	<-done // Run 返回 == 在途投递已收尾

	got, err := st.GetTask("ntf_shutdown")
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != store.StatusSucceeded {
		t.Fatalf("status = %s, want succeeded（停机不得把在途任务记为失败/死信）", got.Status)
	}
	atts, _ := st.ListAttempts("ntf_shutdown")
	if len(atts) != 1 || atts[0].Outcome != delivery.OutcomeSuccess {
		t.Fatalf("attempts = %+v, want exactly 1 success", atts)
	}
}

// TestNullBodyDeliversEmpty：body 显式传 null 应等同于"无请求体"，
// 而不是把 4 字节的字面量 null 发给对端。
func TestNullBodyDeliversEmpty(t *testing.T) {
	var gotLen atomic.Int64
	gotLen.Store(-1)
	recv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		gotLen.Store(int64(len(b)))
		w.WriteHeader(http.StatusOK)
	}))
	defer recv.Close()

	apiURL := startRelay(t)
	id, code, _ := submit(t, apiURL, map[string]any{"url": recv.URL, "body": nil})
	if code != http.StatusAccepted {
		t.Fatalf("submit status = %d", code)
	}
	waitForStatus(t, apiURL, id, store.StatusSucceeded)
	if n := gotLen.Load(); n != 0 {
		t.Errorf("delivered body length = %d, want 0", n)
	}
}

// TestIdempotencyConflict409：同键不同内容必须显式 409，不能静默吞掉。
func TestIdempotencyConflict409(t *testing.T) {
	recv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer recv.Close()

	apiURL := startRelay(t)
	_, code1, _ := submit(t, apiURL, map[string]any{
		"url": recv.URL, "idempotency_key": "order-9", "body": "v1"})
	if code1 != http.StatusAccepted {
		t.Fatalf("first submit status = %d", code1)
	}
	_, code2, body2 := submit(t, apiURL, map[string]any{
		"url": recv.URL, "idempotency_key": "order-9", "body": "v2-DIFFERENT"})
	if code2 != http.StatusConflict {
		t.Fatalf("conflicting submit status = %d, want 409 (body=%v)", code2, body2)
	}
}

func TestValidation(t *testing.T) {
	apiURL := startRelay(t)
	cases := []struct {
		name    string
		payload map[string]any
	}{
		{"missing url", map[string]any{"body": "x"}},
		{"bad scheme", map[string]any{"url": "ftp://example.com"}},
		{"bad method", map[string]any{"url": "https://example.com", "method": "TRACE"}},
		{"max_attempts too large", map[string]any{"url": "https://example.com", "max_attempts": 999}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, code, _ := submit(t, apiURL, c.payload)
			if code != http.StatusBadRequest {
				t.Errorf("status = %d, want 400", code)
			}
		})
	}

	t.Run("unknown task 404", func(t *testing.T) {
		resp, err := http.Get(apiURL + "/v1/notifications/ntf_nope")
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusNotFound {
			t.Errorf("status = %d, want 404", resp.StatusCode)
		}
	})

	t.Run("retry non-dead 409", func(t *testing.T) {
		recv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
		}))
		defer recv.Close()
		id, _, _ := submit(t, apiURL, map[string]any{"url": recv.URL})
		waitForStatus(t, apiURL, id, store.StatusSucceeded)
		resp, err := http.Post(fmt.Sprintf("%s/v1/notifications/%s/retry", apiURL, id), "application/json", nil)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusConflict {
			t.Errorf("status = %d, want 409", resp.StatusCode)
		}
	})
}
