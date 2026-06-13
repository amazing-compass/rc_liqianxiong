// Package api 提供面向业务系统的 HTTP 接口。
//
// 刻意只有三个业务端点：提交通知、查询状态、手动重试死信。
// 鉴权、租户配额、回调通知等都明确划在第一版边界之外，见 docs/design.md。
package api

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"time"

	"github.com/liqianxiong/rc_liqianxiong/internal/store"
)

const (
	maxBodyBytes      = 1 << 20 // 请求体上限 1MB：通知是事件信号，不是文件传输通道
	maxAttemptsLimit  = 20
	defaultMaxAttempt = 10
)

var allowedMethods = map[string]bool{
	http.MethodGet: true, http.MethodPost: true, http.MethodPut: true,
	http.MethodPatch: true, http.MethodDelete: true,
}

type Server struct {
	store *store.Store
	log   *slog.Logger
}

func New(s *store.Store, log *slog.Logger) http.Handler {
	srv := &Server{store: s, log: log}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/notifications", srv.createNotification)
	mux.HandleFunc("GET /v1/notifications/{id}", srv.getNotification)
	mux.HandleFunc("POST /v1/notifications/{id}/retry", srv.retryNotification)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("ok"))
	})
	return mux
}

// createRequest 是业务系统提交的"完整 HTTP 请求描述"。
// 本系统不做供应商模板/字段映射：不同供应商的地址、Header、Body 差异
// 由最了解自己业务的调用方拼装好再提交（边界决策，见设计文档）。
type createRequest struct {
	URL            string            `json:"url"`
	Method         string            `json:"method"`
	Headers        map[string]string `json:"headers"`
	Body           json.RawMessage   `json:"body"`
	IdempotencyKey string            `json:"idempotency_key"`
	MaxAttempts    int               `json:"max_attempts"`
}

func (s *Server) createNotification(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)

	var req createRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())
		return
	}

	if req.Method == "" {
		req.Method = http.MethodPost
	}
	if !allowedMethods[req.Method] {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("unsupported method %q", req.Method))
		return
	}
	u, err := url.Parse(req.URL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		writeError(w, http.StatusBadRequest, "url must be a valid http(s) URL")
		return
	}
	if req.MaxAttempts == 0 {
		req.MaxAttempts = defaultMaxAttempt
	}
	if req.MaxAttempts < 1 || req.MaxAttempts > maxAttemptsLimit {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("max_attempts must be in [1, %d]", maxAttemptsLimit))
		return
	}
	body, err := normalizeBody(req.Body)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid body: "+err.Error())
		return
	}

	now := time.Now()
	task := &store.Task{
		ID:             newID(),
		URL:            req.URL,
		Method:         req.Method,
		Headers:        req.Headers,
		Body:           body,
		IdempotencyKey: req.IdempotencyKey,
		Status:         store.StatusPending,
		MaxAttempts:    req.MaxAttempts,
		NextAttemptAt:  now,
		CreatedAt:      now,
		UpdatedAt:      now,
	}

	existing, existed, err := s.store.CreateTask(task)
	if errors.Is(err, store.ErrIdempotencyConflict) {
		// 同键不同内容：直接报错比静默吞掉一条新通知诚实得多。
		writeError(w, http.StatusConflict, "idempotency_key already used with a different request")
		return
	}
	if err != nil {
		s.log.Error("create task", "err", err)
		writeError(w, http.StatusInternalServerError, "failed to persist notification")
		return
	}
	if existed {
		// 同一 idempotency_key 重复提交：返回已有任务，不重复投递。
		writeJSON(w, http.StatusOK, map[string]any{
			"id": existing.ID, "status": existing.Status, "deduplicated": true,
		})
		return
	}
	// 202：已持久化、保证尽力送达，但尚未投递完成。
	writeJSON(w, http.StatusAccepted, map[string]any{"id": task.ID, "status": task.Status})
}

func (s *Server) getNotification(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	task, err := s.store.GetTask(id)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "task not found")
		return
	}
	if err != nil {
		s.log.Error("get task", "task", id, "err", err)
		writeError(w, http.StatusInternalServerError, "failed to load task")
		return
	}
	attempts, err := s.store.ListAttempts(id)
	if err != nil {
		s.log.Error("list attempts", "task", id, "err", err)
		writeError(w, http.StatusInternalServerError, "failed to load attempts")
		return
	}
	if attempts == nil {
		attempts = []store.Attempt{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"task": task, "attempts": attempts})
}

func (s *Server) retryNotification(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	err := s.store.RetryDead(id, time.Now())
	switch {
	case errors.Is(err, store.ErrNotFound):
		writeError(w, http.StatusNotFound, "task not found")
	case errors.Is(err, store.ErrNotDead):
		writeError(w, http.StatusConflict, "only dead tasks can be retried")
	case err != nil:
		s.log.Error("retry task", "task", id, "err", err)
		writeError(w, http.StatusInternalServerError, "failed to retry task")
	default:
		writeJSON(w, http.StatusAccepted, map[string]any{"id": id, "status": store.StatusPending})
	}
}

// normalizeBody 让调用方的几种写法都符合直觉：
//   - body 缺失或为 null   -> 无请求体（null 是各语言序列化器表达"无"的
//     常见输出，按字面量投递 4 字节 "null" 几乎一定不是调用方的意图）；
//   - body 传 JSON 对象/数组 -> 原样投递；
//   - body 传 JSON 字符串   -> 解出字符串内容投递（配合自定义 Content-Type
//     可发送表单、XML 等非 JSON 载荷）。
func normalizeBody(raw json.RawMessage) ([]byte, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil, nil
	}
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return nil, err
		}
		return []byte(s), nil
	}
	return raw, nil
}

func newID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(fmt.Sprintf("crypto/rand unavailable: %v", err))
	}
	return "ntf_" + hex.EncodeToString(b[:])
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}
