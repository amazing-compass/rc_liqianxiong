// Package delivery 负责单次 HTTP 投递的执行、结果分类和重试退避计算。
package delivery

import (
	"bytes"
	"context"
	"io"
	"math/rand/v2"
	"net/http"
	"time"

	"github.com/liqianxiong/rc_liqianxiong/internal/store"
)

// 投递结果三分类，决定任务的下一步走向：
//   - success：收到 2xx，任务完成；
//   - retryable：网络错误 / 超时 / 5xx / 408 / 429，对端可能恢复，按退避重试；
//   - permanent：其余 4xx 和 3xx，请求本身有问题（地址错、参数错、未授权），
//     重试不会改变结果，直接进死信，等人工介入。
const (
	OutcomeSuccess   = "success"
	OutcomeRetryable = "retryable"
	OutcomePermanent = "permanent"
)

// Classify 把一次投递的 (HTTP 状态码, 传输错误) 映射为结果分类。
func Classify(status int, err error) string {
	if err != nil {
		return OutcomeRetryable
	}
	switch {
	case status >= 200 && status < 300:
		return OutcomeSuccess
	case status == http.StatusRequestTimeout, status == http.StatusTooManyRequests:
		return OutcomeRetryable
	case status >= 500:
		return OutcomeRetryable
	default:
		return OutcomePermanent
	}
}

// DefaultSchedule 是默认重试间隔表：前密后疏，约 16 小时内重试完
// 默认的 10 次（1 次首投 + 9 次重试），覆盖外部系统的常规故障窗口。
// 超出间隔表长度的重试沿用最后一档。
var DefaultSchedule = []time.Duration{
	10 * time.Second, 30 * time.Second, 2 * time.Minute, 10 * time.Minute,
	30 * time.Minute, time.Hour, 2 * time.Hour, 4 * time.Hour, 8 * time.Hour,
}

// Backoff 返回第 attempt 次尝试失败后的等待时长。
// attempt 从 1 开始计。结果带 ±20% 抖动，避免大量任务在同一时刻
// 集中重试，把刚恢复的对端再次打挂。
func Backoff(schedule []time.Duration, attempt int) time.Duration {
	if len(schedule) == 0 {
		schedule = DefaultSchedule
	}
	idx := attempt - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(schedule) {
		idx = len(schedule) - 1
	}
	d := schedule[idx]
	jitter := 0.8 + 0.4*rand.Float64()
	return time.Duration(float64(d) * jitter)
}

// Result 是一次投递的原始结果，分类交给 Classify。
type Result struct {
	HTTPStatus int
	Err        error
	Duration   time.Duration
}

// Sender 执行单次 HTTP 投递。
type Sender struct {
	client *http.Client
}

// NewSender 创建投递客户端。
// 不跟随重定向：通知地址应当是终点，3xx 视为配置错误（permanent），
// 而不是悄悄把带业务数据的请求发往一个未知的新地址。
func NewSender(timeout time.Duration) *Sender {
	return &Sender{
		client: &http.Client{
			Timeout: timeout,
			CheckRedirect: func(req *http.Request, via []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}
}

// Send 按任务描述发起一次 HTTP 请求。响应体读掉但不保存——
// 业务系统不关心外部 API 的返回值，只需要送达确认（状态码）。
func (s *Sender) Send(ctx context.Context, t *store.Task) Result {
	start := time.Now()

	req, err := http.NewRequestWithContext(ctx, t.Method, t.URL, bytes.NewReader(t.Body))
	if err != nil {
		return Result{Err: err, Duration: time.Since(start)}
	}
	for k, v := range t.Headers {
		req.Header.Set(k, v)
	}
	if len(t.Body) > 0 && req.Header.Get("Content-Type") == "" {
		req.Header.Set("Content-Type", "application/json")
	}
	if t.IdempotencyKey != "" {
		req.Header.Set("X-Idempotency-Key", t.IdempotencyKey)
	}

	resp, err := s.client.Do(req)
	if err != nil {
		return Result{Err: err, Duration: time.Since(start)}
	}
	defer resp.Body.Close()
	io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))

	return Result{HTTPStatus: resp.StatusCode, Duration: time.Since(start)}
}
