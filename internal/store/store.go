// Package store 负责通知任务的持久化。
//
// 设计要点：通知请求"接收即落库"，SQLite 任务表同时充当持久化存储和投递队列
// （DB-as-queue）。第一版刻意不引入独立消息队列，取舍见 docs/design.md。
package store

import (
	"database/sql"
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
// MaxOpenConns(1)：单连接串行化所有写入，从根上规避 SQLITE_BUSY，
// 是单实例 MVP 用简单性换吞吐的刻意取舍。
func Open(path string) (*Store, error) {
	dsn := fmt.Sprintf("file:%s?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=synchronous(NORMAL)", path)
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

// CreateTask 落库一个新任务。若 idempotency_key 已存在，返回已有任务和
// existed=true，不重复入队——这样业务系统对本系统的提交也可以安全重试。
func (s *Store) CreateTask(t *Task) (existing *Task, existed bool, err error) {
	tx, err := s.db.Begin()
	if err != nil {
		return nil, false, err
	}
	defer tx.Rollback()

	if t.IdempotencyKey != "" {
		var id string
		err := tx.QueryRow(`SELECT id FROM tasks WHERE idempotency_key = ?`, t.IdempotencyKey).Scan(&id)
		switch {
		case err == nil:
			if err := tx.Commit(); err != nil {
				return nil, false, err
			}
			prev, gerr := s.GetTask(id)
			return prev, true, gerr
		case !errors.Is(err, sql.ErrNoRows):
			return nil, false, err
		}
	}

	headers, err := json.Marshal(t.Headers)
	if err != nil {
		return nil, false, fmt.Errorf("marshal headers: %w", err)
	}
	_, err = tx.Exec(`
INSERT INTO tasks (id, url, method, headers, body, idempotency_key, status,
	attempt_count, max_attempts, next_attempt_at, created_at, updated_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		t.ID, t.URL, t.Method, string(headers), t.Body, nullIfEmpty(t.IdempotencyKey),
		t.Status, t.AttemptCount, t.MaxAttempts,
		t.NextAttemptAt.UnixMilli(), t.CreatedAt.UnixMilli(), t.UpdatedAt.UnixMilli())
	if err != nil {
		return nil, false, err
	}
	return nil, false, tx.Commit()
}

// GetTask 按 ID 查询任务。
func (s *Store) GetTask(id string) (*Task, error) {
	row := s.db.QueryRow(`
SELECT id, url, method, headers, body, COALESCE(idempotency_key, ''), status,
	attempt_count, max_attempts, next_attempt_at, created_at, updated_at
FROM tasks WHERE id = ?`, id)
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
SELECT id, url, method, headers, body, COALESCE(idempotency_key, ''), status,
	attempt_count, max_attempts, next_attempt_at, created_at, updated_at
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
func (s *Store) CompleteAttempt(rec Attempt, newStatus string, attemptCount int, nextAttemptAt time.Time) error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	var httpStatus any
	if rec.HTTPStatus != 0 {
		httpStatus = rec.HTTPStatus
	}
	if _, err := tx.Exec(`
INSERT INTO attempts (task_id, attempt_no, started_at, duration_ms, outcome, http_status, error)
VALUES (?, ?, ?, ?, ?, ?, ?)`,
		rec.TaskID, rec.AttemptNo, rec.StartedAt.UnixMilli(), rec.Duration.Milliseconds(),
		rec.Outcome, httpStatus, nullIfEmpty(rec.Error)); err != nil {
		return err
	}
	if _, err := tx.Exec(`
UPDATE tasks SET status = ?, attempt_count = ?, next_attempt_at = ?, lease_expires_at = NULL, updated_at = ?
WHERE id = ?`,
		newStatus, attemptCount, nextAttemptAt.UnixMilli(), time.Now().UnixMilli(), rec.TaskID); err != nil {
		return err
	}
	return tx.Commit()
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
UPDATE tasks SET status = ?, attempt_count = 0, next_attempt_at = ?, updated_at = ?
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
		&t.Status, &t.AttemptCount, &t.MaxAttempts, &nextAt, &createdAt, &updatedAt)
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
