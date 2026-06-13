// Package dispatcher 是投递的调度核心：轮询到期任务，分发给 worker 池执行，
// 并根据投递结果推进任务状态机。
package dispatcher

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/liqianxiong/rc_liqianxiong/internal/delivery"
	"github.com/liqianxiong/rc_liqianxiong/internal/store"
)

type Config struct {
	PollInterval time.Duration // 轮询间隔
	BatchSize    int           // 每轮最多领取的任务数
	Workers      int           // 并发投递的 worker 数
	// Lease 是任务租约时长。租约从领取落库时刻起算，而任务领取后还要在
	// channel 里排队等空闲 worker，所以租约必须覆盖"排队 + 投递"全程的
	// 最坏情况：ceil(BatchSize/Workers) × 单次投递超时，再留余量。
	// main.go 启动时按此校验并自动调高，防止误配导致同一任务被并发投递。
	Lease    time.Duration
	Schedule []time.Duration // 重试间隔表
}

type Dispatcher struct {
	store  *store.Store
	sender *delivery.Sender
	cfg    Config
	log    *slog.Logger
}

func New(s *store.Store, sender *delivery.Sender, cfg Config, log *slog.Logger) *Dispatcher {
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = time.Second
	}
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = 32
	}
	if cfg.Workers <= 0 {
		cfg.Workers = 8
	}
	if cfg.Lease <= 0 {
		cfg.Lease = time.Minute
	}
	if len(cfg.Schedule) == 0 {
		cfg.Schedule = delivery.DefaultSchedule
	}
	return &Dispatcher{store: s, sender: sender, cfg: cfg, log: log}
}

// Run 阻塞运行直到 ctx 取消，随后等待在途投递真正完成（投递使用
// context.WithoutCancel，见 process）再返回，单次投递自身的超时兜底收尾时长。
// 即使没等到（进程被强杀），租约恢复机制也能保证任务不丢。
func (d *Dispatcher) Run(ctx context.Context) {
	tasks := make(chan *store.Task)
	var wg sync.WaitGroup
	for i := 0; i < d.cfg.Workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for t := range tasks {
				d.process(ctx, t)
			}
		}()
	}

	ticker := time.NewTicker(d.cfg.PollInterval)
	defer ticker.Stop()
loop:
	for {
		d.tick(ctx, tasks)
		select {
		case <-ctx.Done():
			break loop
		case <-ticker.C:
		}
	}
	close(tasks)
	wg.Wait()
}

// tick 先恢复过期租约（进程上次崩溃留下的"孤儿"任务），再领取一批到期任务。
func (d *Dispatcher) tick(ctx context.Context, out chan<- *store.Task) {
	now := time.Now()
	if n, err := d.store.RecoverExpiredLeases(now); err != nil {
		d.log.Error("recover expired leases", "err", err)
	} else if n > 0 {
		d.log.Warn("recovered expired leases", "count", n)
	}

	claimed, err := d.store.ClaimDue(now, d.cfg.BatchSize, d.cfg.Lease)
	if err != nil {
		d.log.Error("claim due tasks", "err", err)
		return
	}
	for _, t := range claimed {
		select {
		case out <- t:
		case <-ctx.Done():
			return // 未投递的已领取任务由租约恢复兜底
		}
	}
}

// process 执行一次投递并推进状态机：
//
//	success            -> succeeded
//	permanent          -> dead（重试无意义）
//	retryable 且有余量  -> pending，按退避表安排下次
//	retryable 且耗尽    -> dead（等人工 retry 或排查）
func (d *Dispatcher) process(ctx context.Context, t *store.Task) {
	started := time.Now()
	// WithoutCancel：优雅停机不应中断在途投递——否则一次普通的发版重启
	// 就会把取消错误记成失败尝试，烧掉重试预算，处于最后一次尝试的任务
	// 会被误判进死信。收尾时长由 Sender 自身的 HTTP 超时兜底。
	res := d.sender.Send(context.WithoutCancel(ctx), t)
	outcome := delivery.Classify(res.HTTPStatus, res.Err)

	attemptNo := t.AttemptCount + 1
	rec := store.Attempt{
		TaskID:     t.ID,
		AttemptNo:  attemptNo,
		StartedAt:  started,
		Duration:   res.Duration,
		Outcome:    outcome,
		HTTPStatus: res.HTTPStatus,
	}
	if res.Err != nil {
		rec.Error = res.Err.Error()
	}

	newStatus := store.StatusDead
	nextAt := t.NextAttemptAt
	switch {
	case outcome == delivery.OutcomeSuccess:
		newStatus = store.StatusSucceeded
	case outcome == delivery.OutcomeRetryable && attemptNo < t.MaxAttempts:
		newStatus = store.StatusPending
		nextAt = time.Now().Add(delivery.Backoff(d.cfg.Schedule, attemptNo))
	}

	applied, err := d.store.CompleteAttempt(rec, newStatus, attemptNo, nextAt, t.LeaseExpiresAt)
	if err != nil {
		// 落库失败时任务停留在 delivering，租约到期后会被重新投递，
		// 不丢任务（可能重复，符合至少一次语义）。
		d.log.Error("persist attempt result", "task", t.ID, "err", err)
		return
	}
	if !applied {
		// 本 worker 的租约已易主（投递耗时超过租约，任务被恢复并重新领取），
		// 结果作废：新的持有者会负责推进状态，迟到结果不得覆盖。
		d.log.Warn("stale attempt result discarded", "task", t.ID, "attempt", attemptNo, "outcome", outcome)
		return
	}

	logArgs := []any{"task", t.ID, "attempt", attemptNo, "outcome", outcome,
		"status", newStatus, "http_status", res.HTTPStatus, "duration", res.Duration.Round(time.Millisecond)}
	if newStatus == store.StatusPending {
		logArgs = append(logArgs, "next_attempt_at", nextAt.Format(time.RFC3339))
	}
	if res.Err != nil {
		logArgs = append(logArgs, "err", res.Err)
	}
	if newStatus == store.StatusDead {
		d.log.Warn("delivery dead-lettered", logArgs...)
	} else {
		d.log.Info("delivery attempt", logArgs...)
	}
}
