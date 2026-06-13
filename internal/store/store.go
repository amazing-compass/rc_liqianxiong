// Package store 负责通知任务的持久化。
//
// 设计要点：通知请求"接收即落库"，SQLite 任务表同时充当持久化存储和投递队列
// （DB-as-queue）。第一版刻意不引入独立消息队列，取舍见 docs/design.md。
package store

import (
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	_ "modernc.org/sqlite"
)

// 任务状态机：pending -> delivering -> succeeded | dead
// dead 任务可经手动 retry 回到 pending。
const (
	StatusPending    = "pending"    // 等待（首次或下次）投递
	StatusDelivering = "delivering" // 已被 worker 领取，投递中
	StatusSucceeded  = "succeeded"  // 投递成功（收到 2xx）
	StatusDead       = "dead"       // 死信：重试耗尽或永久性失败
)

var (
	ErrNotFound = errors.New("task not found")
	ErrNotDead  = errors.New("task is not in dead status")
	// ErrIdempotencyConflict：同一 idempotency_key 提交了不同内容的请求。
	// 静默返回旧任务会把一条新通知无声吞掉，必须显式报错让调用方修键。
	ErrIdempotencyConflict = errors.New("idempotency_key reused with different request content")
)

// Task 是一次通知投递任务。业务系统提交完整的 HTTP 请求描述，
// 本系统不理解其业务语义，只负责可靠送达。
type Task struct {
	ID             string            `json:"id"`
	URL            string            `json:"url"`
	Method         string            `json:"method"`
	Headers        map[string]string `json:"headers,omitempty"`
	Body           []byte            `json:"-"`
	IdempotencyKey string            `json:"idempotency_key,omitempty"`
	Status         string            `json:"status"`
	AttemptCount   int               `json:"attempt_count"`
	MaxAttempts    int               `json:"max_attempts"`
	NextAttemptAt  time.Time         `json:"next_attempt_at"`
	CreatedAt      time.Time         `json:"created_at"`
	UpdatedAt      time.Time         `json:"updated_at"`

	// LeaseExpiresAt 是领取时写入的租约时间戳（unix 毫秒），同时充当
	// fencing token：CompleteAttempt 只接受持有当前租约的 worker 的结果，
	// 租约过期后被重新领取的任务，旧 worker 的迟到结果会被拒绝，
	// 保证 succeeded/dead 终态不会被过期快照覆盖。
	LeaseExpiresAt int64 `json:"-"`
}

// Attempt 是一次投递尝试的记录，用于排查"通知到底发没发出去、为什么失败"。
type Attempt struct {
	TaskID     string        `json:"-"`
	AttemptNo  int           `json:"attempt_no"`
	StartedAt  time.Time     `json:"started_at"`
	DurationMs int64         `json:"duration_ms"`
	Outcome    string        `json:"outcome"`
	HTTPStatus int           `json:"http_status,omitempty"`
	Error      string        `json:"error,omitempty"`
	Duration   time.Duration `json:"-"`
}

type Store struct {
	db *sql.DB
}

// Open 打开（必要时创建）SQLite 数据库并初始化 schema。
//
// WAL 提升并发读写表现；busy_timeout 避免偶发锁冲突直接报错。
// synchronous(FULL)：每次提交 fsync。系统对外的承诺是"返回 202 即已持久化"，
// NORMAL 在断电/内核崩溃时可能丢掉最近已提交的事务——"已确认却丢失"是
// 至少一次语义下最糟的失败模式，用每次提交一次 fsync 的代价换掉它是值得的。
// MaxOpenConns(1)：单连接串行化所有写入，从根上规避 SQLITE_BUSY，
// 是单实例 MVP 用简单性换吞吐的刻意取舍。
func Open(path string) (*Store, error) {
	dsn := fmt.Sprintf("file:%s?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=synchronous(FULL)", path)
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("open sqlite: %w", err)
	}
	db.SetMaxOpenConns(1)
	s := &Store{db: db}
	if err := s.migrate(); err != nil {
		db.Close()
		return nil, err
	}
	return s, nil
}

func (s *Store) Close() error { return s.db.Close() }

func (s *Store) migrate() error {
	schema := `
CREATE TABLE IF NOT EXISTS tasks (
	id               TEXT PRIMARY KEY,
	url              TEXT NOT NULL,
	method           TEXT NOT NULL,
	headers          TEXT NOT NULL DEFAULT '{}',
	body             BLOB,
	idempotency_key  TEXT,
	fingerprint      TEXT NOT NULL DEFAULT '', -- 请求内容指纹，幂等键冲突检测用
	status           TEXT NOT NULL,
	attempt_count    INTEGER NOT NULL DEFAULT 0,
	max_attempts     INTEGER NOT NULL,
	next_attempt_at  INTEGER NOT NULL, -- unix 毫秒
	lease_expires_at INTEGER,          -- unix 毫秒，仅 delivering 状态有值
	created_at       INTEGER NOT NULL,
	updated_at       INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_tasks_due ON tasks(status, next_attempt_at);
CREATE UNIQUE INDEX IF NOT EXISTS idx_tasks_idem ON tasks(idempotency_key)
	WHERE idempotency_key IS NOT NULL AND idempotency_key != '';

CREATE TABLE IF NOT EXISTS attempts (
	id          INTEGER PRIMARY KEY AUTOINCREMENT,
	task_id     TEXT NOT NULL,
	attempt_no  INTEGER NOT NULL,
	started_at  INTEGER NOT NULL,
	duration_ms INTEGER NOT NULL,
	outcome     TEXT NOT NULL,
	http_status INTEGER,
	error       TEXT
);
CREATE INDEX IF NOT EXISTS idx_attempts_task ON attempts(task_id);
`
	_, err := s.db.Exec(schema)
	return err
}

// CreateTask 落库一个新任务。若 idempotency_key 已存在：内容相同则返回
// 已有任务和 existed=true（业务系统对本系统的提交可以安全重试）；
// 内容不同则返回 ErrIdempotencyConflict——静默吞掉一条不同的通知，
// 对一个以可靠送达为使命的系统是最隐蔽的丢失路径。
func (s *Store) CreateTask(t *Task) (existing *Task, existed bool, err error) {
	headers, err := json.Marshal(t.Headers)
	if err != nil {
		return nil, false, fmt.Errorf("marshal headers: %w", err)
	}
	fp := fingerprint(t.Method, t.URL, headers, t.Body)

	tx, err := s.db.Begin()
	if err != nil {
		return nil, false, err
	}
	defer tx.Rollback()

	if t.IdempotencyKey != "" {
		var id, prevFP string
		err := tx.QueryRow(`SELECT id, fingerprint FROM tasks WHERE idempotency_key = ?`,
			t.IdempotencyKey).Scan(&id, &prevFP)
		switch {
		case err == nil:
			if prevFP != fp {
				return nil, false, ErrIdempotencyConflict
			}
			if err := tx.Commit(); err != nil {
				return nil, false, err
			}
			prev, gerr := s.GetTask(id)
			return prev, true, gerr
		case !errors.Is(err, sql.ErrNoRows):
			return nil, false, err
		}
	}

	_, err = tx.Exec(`
INSERT INTO tasks (id, url, method, headers, body, idempotency_key, fingerprint, status,
	attempt_count, max_attempts, next_attempt_at, created_at, updated_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		t.ID, t.URL, t.Method, string(headers), t.Body, nullIfEmpty(t.IdempotencyKey), fp,
		t.Status, t.AttemptCount, t.MaxAttempts,
		t.NextAttemptAt.UnixMilli(), t.CreatedAt.UnixMilli(), t.UpdatedAt.UnixMilli())
	if err != nil {
		return nil, false, err
	}
	return nil, false, tx.Commit()
}

// fingerprint 是请求内容的稳定摘要（headers 由 encoding/json 按键排序，
// 序列化结果确定）。
func fingerprint(method, url string, headersJSON, body []byte) string {
	h := sha256.New()
	for _, part := range [][]byte{[]byte(method), []byte(url), headersJSON, body} {
		h.Write(part)
		h.Write([]byte{0})
	}
	return hex.EncodeToString(h.Sum(nil))
}

const taskColumns = `id, url, method, headers, body, COALESCE(idempotency_key, ''), status,
	attempt_count, max_attempts, next_attempt_at, COALESCE(lease_expires_at, 0), created_at, updated_at`

// GetTask 按 ID 查询任务。
func (s *Store) GetTask(id string) (*Task, error) {
	row := s.db.QueryRow(`SELECT `+taskColumns+` FROM tasks WHERE id = ?`, id)
	return scanTask(row)
}

// ClaimDue 原子地领取一批到期任务：状态置为 delivering 并写入租约。
// 租约到期仍未完成的任务会被 RecoverExpiredLeases 重置回 pending，
// 保证进程崩溃后任务不丢（代价是可能重复投递，符合至少一次语义）。
func (s *Store) ClaimDue(now time.Time, limit int, lease time.Duration) ([]*Task, error) {
	tx, err := s.db.Begin()
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	rows, err := tx.Query(`
SELECT `+taskColumns+`
FROM tasks
WHERE status = ? AND next_attempt_at <= ?
ORDER BY next_attempt_at
LIMIT ?`, StatusPending, now.UnixMilli(), limit)
	if err != nil {
		return nil, err
	}
	var tasks []*Task
	for rows.Next() {
		t, err := scanTask(rows)
		if err != nil {
			rows.Close()
			return nil, err
		}
		tasks = append(tasks, t)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(tasks) == 0 {
		return nil, tx.Commit()
	}

	leaseExpiry := now.Add(lease).UnixMilli()
	for _, t := range tasks {
		if _, err := tx.Exec(`
UPDATE tasks SET status = ?, lease_expires_at = ?, updated_at = ? WHERE id = ?`,
			StatusDelivering, leaseExpiry, now.UnixMilli(), t.ID); err != nil {
			return nil, err
		}
		t.Status = StatusDelivering
		t.LeaseExpiresAt = leaseExpiry // fencing token，见 Task 字段注释
	}
	return tasks, tx.Commit()
}

// RecoverExpiredLeases 把租约过期的 delivering 任务重置回 pending。
// 覆盖两种情况：进程崩溃后重启、worker 卡死超过租约时长。
func (s *Store) RecoverExpiredLeases(now time.Time) (int64, error) {
	res, err := s.db.Exec(`
UPDATE tasks SET status = ?, lease_expires_at = NULL, updated_at = ?
WHERE status = ? AND lease_expires_at < ?`,
		StatusPending, now.UnixMilli(), StatusDelivering, now.UnixMilli())
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

// CompleteAttempt 在一个事务里记录本次尝试明细，并把任务推进到新状态。
//
// leaseFence 是 worker 领取任务时拿到的租约时间戳（Task.LeaseExpiresAt）。
// 状态更新带 status='delivering' AND lease_expires_at=fence 守卫：若任务的
// 租约已过期、被恢复并重新领取（甚至已被另一个 worker 推进到终态），
// 迟到的旧结果会匹配 0 行——返回 applied=false 且不留 attempt 记录，
// 旧 worker 的过期快照永远无法覆盖新状态。
func (s *Store) CompleteAttempt(rec Attempt, newStatus string, attemptCount int, nextAttemptAt time.Time, leaseFence int64) (applied bool, err error) {
	tx, err := s.db.Begin()
	if err != nil {
		return false, err
	}
	defer tx.Rollback()

	res, err := tx.Exec(`
UPDATE tasks SET status = ?, attempt_count = ?, next_attempt_at = ?, lease_expires_at = NULL, updated_at = ?
WHERE id = ? AND status = ? AND COALESCE(lease_expires_at, 0) = ?`,
		newStatus, attemptCount, nextAttemptAt.UnixMilli(), time.Now().UnixMilli(),
		rec.TaskID, StatusDelivering, leaseFence)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	if n == 0 {
		return false, nil // 租约已易主，本次结果作废
	}

	var httpStatus any
	if rec.HTTPStatus != 0 {
		httpStatus = rec.HTTPStatus
	}
	if _, err := tx.Exec(`
INSERT INTO attempts (task_id, attempt_no, started_at, duration_ms, outcome, http_status, error)
VALUES (?, ?, ?, ?, ?, ?, ?)`,
		rec.TaskID, rec.AttemptNo, rec.StartedAt.UnixMilli(), rec.Duration.Milliseconds(),
		rec.Outcome, httpStatus, nullIfEmpty(rec.Error)); err != nil {
		return false, err
	}
	return true, tx.Commit()
}

// ListAttempts 返回任务的全部投递尝试，按时间正序。
func (s *Store) ListAttempts(taskID string) ([]Attempt, error) {
	rows, err := s.db.Query(`
SELECT attempt_no, started_at, duration_ms, outcome, COALESCE(http_status, 0), COALESCE(error, '')
FROM attempts WHERE task_id = ? ORDER BY id`, taskID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []Attempt
	for rows.Next() {
		var a Attempt
		var startedAt int64
		if err := rows.Scan(&a.AttemptNo, &startedAt, &a.DurationMs, &a.Outcome, &a.HTTPStatus, &a.Error); err != nil {
			return nil, err
		}
		a.TaskID = taskID
		a.StartedAt = time.UnixMilli(startedAt)
		out = append(out, a)
	}
	return out, rows.Err()
}

// RetryDead 手动复活死信任务：重置计数、立即可投递。仅允许 dead 状态。
func (s *Store) RetryDead(id string, now time.Time) error {
	res, err := s.db.Exec(`
UPDATE tasks SET status = ?, attempt_count = 0, next_attempt_at = ?, lease_expires_at = NULL, updated_at = ?
WHERE id = ? AND status = ?`,
		StatusPending, now.UnixMilli(), now.UnixMilli(), id, StatusDead)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		if _, err := s.GetTask(id); errors.Is(err, ErrNotFound) {
			return ErrNotFound
		}
		return ErrNotDead
	}
	return nil
}

type rowScanner interface {
	Scan(dest ...any) error
}

func scanTask(row rowScanner) (*Task, error) {
	var t Task
	var headers string
	var nextAt, createdAt, updatedAt int64
	err := row.Scan(&t.ID, &t.URL, &t.Method, &headers, &t.Body, &t.IdempotencyKey,
		&t.Status, &t.AttemptCount, &t.MaxAttempts, &nextAt, &t.LeaseExpiresAt, &createdAt, &updatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal([]byte(headers), &t.Headers); err != nil {
		return nil, fmt.Errorf("unmarshal headers of task %s: %w", t.ID, err)
	}
	t.NextAttemptAt = time.UnixMilli(nextAt)
	t.CreatedAt = time.UnixMilli(createdAt)
	t.UpdatedAt = time.UnixMilli(updatedAt)
	return &t, nil
}

func nullIfEmpty(s string) any {
	if s == "" {
		return nil
	}
	return s
}
