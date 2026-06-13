package store

import (
	"errors"
	"path/filepath"
	"testing"
	"time"
)

func openTestStore(t *testing.T) *Store {
	t.Helper()
	s, err := Open(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func newTask(id string) *Task {
	now := time.Now()
	return &Task{
		ID:            id,
		URL:           "https://vendor.example/hook",
		Method:        "POST",
		Headers:       map[string]string{"X-Token": "t"},
		Body:          []byte(`{"k":"v"}`),
		Status:        StatusPending,
		MaxAttempts:   3,
		NextAttemptAt: now,
		CreatedAt:     now,
		UpdatedAt:     now,
	}
}

func TestCreateAndGet(t *testing.T) {
	s := openTestStore(t)
	in := newTask("ntf_1")
	if _, existed, err := s.CreateTask(in); err != nil || existed {
		t.Fatalf("CreateTask: existed=%v err=%v", existed, err)
	}
	got, err := s.GetTask("ntf_1")
	if err != nil {
		t.Fatalf("GetTask: %v", err)
	}
	if got.URL != in.URL || got.Method != "POST" || got.Status != StatusPending ||
		got.Headers["X-Token"] != "t" || string(got.Body) != `{"k":"v"}` {
		t.Errorf("round-trip mismatch: %+v", got)
	}
	if _, err := s.GetTask("missing"); !errors.Is(err, ErrNotFound) {
		t.Errorf("GetTask(missing) err = %v, want ErrNotFound", err)
	}
}

func TestClaimDueLifecycle(t *testing.T) {
	s := openTestStore(t)
	if _, _, err := s.CreateTask(newTask("ntf_1")); err != nil {
		t.Fatal(err)
	}

	claimed, err := s.ClaimDue(time.Now(), 10, time.Minute)
	if err != nil || len(claimed) != 1 || claimed[0].ID != "ntf_1" {
		t.Fatalf("ClaimDue: tasks=%v err=%v", claimed, err)
	}

	// 已领取的任务不会被重复领取
	again, err := s.ClaimDue(time.Now(), 10, time.Minute)
	if err != nil || len(again) != 0 {
		t.Fatalf("second ClaimDue: tasks=%v err=%v", again, err)
	}

	applied, err := s.CompleteAttempt(Attempt{
		TaskID: "ntf_1", AttemptNo: 1, StartedAt: time.Now(),
		Duration: 50 * time.Millisecond, Outcome: "success", HTTPStatus: 200,
	}, StatusSucceeded, 1, time.Now(), claimed[0].LeaseExpiresAt)
	if err != nil || !applied {
		t.Fatalf("CompleteAttempt: applied=%v err=%v", applied, err)
	}

	got, _ := s.GetTask("ntf_1")
	if got.Status != StatusSucceeded || got.AttemptCount != 1 {
		t.Errorf("after success: status=%s attempts=%d", got.Status, got.AttemptCount)
	}
	atts, err := s.ListAttempts("ntf_1")
	if err != nil || len(atts) != 1 || atts[0].HTTPStatus != 200 || atts[0].Outcome != "success" {
		t.Errorf("ListAttempts = %+v, err=%v", atts, err)
	}
}

func TestFutureTaskNotClaimed(t *testing.T) {
	s := openTestStore(t)
	task := newTask("ntf_future")
	task.NextAttemptAt = time.Now().Add(time.Hour)
	if _, _, err := s.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	claimed, err := s.ClaimDue(time.Now(), 10, time.Minute)
	if err != nil || len(claimed) != 0 {
		t.Fatalf("ClaimDue should skip future tasks: tasks=%v err=%v", claimed, err)
	}
}

func TestLeaseRecovery(t *testing.T) {
	s := openTestStore(t)
	if _, _, err := s.CreateTask(newTask("ntf_1")); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ClaimDue(time.Now(), 10, 10*time.Millisecond); err != nil {
		t.Fatal(err)
	}

	// 租约未过期时不恢复
	if n, _ := s.RecoverExpiredLeases(time.Now()); n != 0 {
		t.Fatalf("recovered %d tasks before lease expiry", n)
	}

	time.Sleep(20 * time.Millisecond)
	n, err := s.RecoverExpiredLeases(time.Now())
	if err != nil || n != 1 {
		t.Fatalf("RecoverExpiredLeases: n=%d err=%v", n, err)
	}
	claimed, err := s.ClaimDue(time.Now(), 10, time.Minute)
	if err != nil || len(claimed) != 1 {
		t.Fatalf("reclaim after recovery: tasks=%v err=%v", claimed, err)
	}
}

func TestIdempotencyDedupe(t *testing.T) {
	s := openTestStore(t)
	t1 := newTask("ntf_1")
	t1.IdempotencyKey = "order-42"
	if _, existed, err := s.CreateTask(t1); err != nil || existed {
		t.Fatalf("first create: existed=%v err=%v", existed, err)
	}

	t2 := newTask("ntf_2")
	t2.IdempotencyKey = "order-42"
	prev, existed, err := s.CreateTask(t2)
	if err != nil || !existed || prev == nil || prev.ID != "ntf_1" {
		t.Fatalf("dedupe failed: prev=%v existed=%v err=%v", prev, existed, err)
	}

	// 空 key 不参与去重
	t3, t4 := newTask("ntf_3"), newTask("ntf_4")
	if _, existed, _ := s.CreateTask(t3); existed {
		t.Fatal("empty key should not dedupe")
	}
	if _, existed, _ := s.CreateTask(t4); existed {
		t.Fatal("empty key should not dedupe")
	}
}

// TestStaleCompleteRejected 验证 fencing：租约过期、任务被重新领取后，
// 旧 worker 的迟到结果必须被拒绝，不能覆盖新持有者推进的状态。
func TestStaleCompleteRejected(t *testing.T) {
	s := openTestStore(t)
	if _, _, err := s.CreateTask(newTask("ntf_1")); err != nil {
		t.Fatal(err)
	}

	// worker A 领取（短租约），随后"卡住"
	first, err := s.ClaimDue(time.Now(), 10, 10*time.Millisecond)
	if err != nil || len(first) != 1 {
		t.Fatalf("first claim: %v %v", first, err)
	}
	staleFence := first[0].LeaseExpiresAt

	// 租约过期 -> 恢复 -> worker B 重新领取并成功
	time.Sleep(20 * time.Millisecond)
	if _, err := s.RecoverExpiredLeases(time.Now()); err != nil {
		t.Fatal(err)
	}
	second, err := s.ClaimDue(time.Now(), 10, time.Minute)
	if err != nil || len(second) != 1 {
		t.Fatalf("second claim: %v %v", second, err)
	}
	applied, err := s.CompleteAttempt(Attempt{
		TaskID: "ntf_1", AttemptNo: 1, StartedAt: time.Now(), Outcome: "success", HTTPStatus: 200,
	}, StatusSucceeded, 1, time.Now(), second[0].LeaseExpiresAt)
	if err != nil || !applied {
		t.Fatalf("worker B complete: applied=%v err=%v", applied, err)
	}

	// 迟到的 worker A 用过期租约回写：必须被拒绝
	applied, err = s.CompleteAttempt(Attempt{
		TaskID: "ntf_1", AttemptNo: 1, StartedAt: time.Now(), Outcome: "retryable", HTTPStatus: 503,
	}, StatusPending, 1, time.Now(), staleFence)
	if err != nil {
		t.Fatal(err)
	}
	if applied {
		t.Fatal("stale CompleteAttempt must be rejected")
	}

	got, _ := s.GetTask("ntf_1")
	if got.Status != StatusSucceeded {
		t.Errorf("status = %s, want succeeded (终态不得被迟到结果覆盖)", got.Status)
	}
	atts, _ := s.ListAttempts("ntf_1")
	if len(atts) != 1 {
		t.Errorf("attempts = %d, want 1 (作废的尝试不留记录)", len(atts))
	}
}

// TestIdempotencyConflict 验证同键不同内容被显式拒绝而不是静默吞掉。
func TestIdempotencyConflict(t *testing.T) {
	s := openTestStore(t)
	t1 := newTask("ntf_1")
	t1.IdempotencyKey = "order-42"
	if _, _, err := s.CreateTask(t1); err != nil {
		t.Fatal(err)
	}

	t2 := newTask("ntf_2")
	t2.IdempotencyKey = "order-42"
	t2.Body = []byte(`{"k":"DIFFERENT"}`)
	if _, _, err := s.CreateTask(t2); !errors.Is(err, ErrIdempotencyConflict) {
		t.Fatalf("err = %v, want ErrIdempotencyConflict", err)
	}
}

func TestRetryDead(t *testing.T) {
	s := openTestStore(t)
	if _, _, err := s.CreateTask(newTask("ntf_1")); err != nil {
		t.Fatal(err)
	}
	claimed, err := s.ClaimDue(time.Now(), 10, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	applied, err := s.CompleteAttempt(Attempt{
		TaskID: "ntf_1", AttemptNo: 1, StartedAt: time.Now(), Outcome: "permanent", HTTPStatus: 400,
	}, StatusDead, 1, time.Now(), claimed[0].LeaseExpiresAt)
	if err != nil || !applied {
		t.Fatalf("CompleteAttempt: applied=%v err=%v", applied, err)
	}

	if err := s.RetryDead("ntf_1", time.Now()); err != nil {
		t.Fatalf("RetryDead: %v", err)
	}
	got, _ := s.GetTask("ntf_1")
	if got.Status != StatusPending || got.AttemptCount != 0 {
		t.Errorf("after retry: status=%s attempts=%d", got.Status, got.AttemptCount)
	}

	// 非 dead 状态拒绝重试
	if err := s.RetryDead("ntf_1", time.Now()); !errors.Is(err, ErrNotDead) {
		t.Errorf("RetryDead(pending) err = %v, want ErrNotDead", err)
	}
	if err := s.RetryDead("missing", time.Now()); !errors.Is(err, ErrNotFound) {
		t.Errorf("RetryDead(missing) err = %v, want ErrNotFound", err)
	}
}
