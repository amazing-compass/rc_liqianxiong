// relay：可靠通知投递服务。
//
// 接收业务系统提交的外部 HTTP 通知请求，先持久化再异步投递，
// 失败按退避表重试，耗尽进死信等人工处理。投递语义为至少一次。
//
// 快速体验（缩短重试间隔便于观察）：
//
//	go run ./cmd/server -retry-schedule 2s,4s,8s
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/liqianxiong/rc_liqianxiong/internal/api"
	"github.com/liqianxiong/rc_liqianxiong/internal/delivery"
	"github.com/liqianxiong/rc_liqianxiong/internal/dispatcher"
	"github.com/liqianxiong/rc_liqianxiong/internal/store"
)

func main() {
	var (
		addr        = flag.String("addr", ":8080", "HTTP 监听地址")
		dbPath      = flag.String("db", "relay.db", "SQLite 数据库文件路径")
		workers     = flag.Int("workers", 8, "并发投递 worker 数")
		poll        = flag.Duration("poll", time.Second, "任务轮询间隔")
		batch       = flag.Int("batch", 32, "每轮领取的任务数上限")
		sendTimeout = flag.Duration("send-timeout", 10*time.Second, "单次投递的 HTTP 超时")
		lease       = flag.Duration("lease", time.Minute, "任务租约时长（需覆盖整批任务排队+投递的最坏耗时，过小会自动调高）")
		schedule    = flag.String("retry-schedule", "", "自定义重试间隔，逗号分隔（如 2s,4s,8s），默认为内置退避表")
	)
	flag.Parse()

	log := slog.New(slog.NewTextHandler(os.Stderr, nil))

	sched, err := parseSchedule(*schedule)
	if err != nil {
		log.Error("invalid -retry-schedule", "err", err)
		os.Exit(1)
	}

	// 租约从领取落库时刻起算，被领取的任务还要在 channel 里排队等空闲
	// worker：一批 batch 个任务由 workers 个 worker 消化，最坏要
	// ceil(batch/workers) 个投递超时才轮到最后一个。租约不足以覆盖
	// "排队 + 投递 + 一个超时的余量"时，仍在正常推进的任务会被误判为
	// 孤儿、被重复领取并发投递——这里直接校验并调高，杜绝误配。
	waves := (*batch + *workers - 1) / *workers
	if minLease := time.Duration(waves+1) * (*sendTimeout); *lease < minLease {
		log.Warn("lease too short for batch/workers/send-timeout, raising",
			"configured", *lease, "effective", minLease)
		*lease = minLease
	}

	st, err := store.Open(*dbPath)
	if err != nil {
		log.Error("open store", "err", err)
		os.Exit(1)
	}
	defer st.Close()

	disp := dispatcher.New(st, delivery.NewSender(*sendTimeout), dispatcher.Config{
		PollInterval: *poll,
		BatchSize:    *batch,
		Workers:      *workers,
		Lease:        *lease,
		Schedule:     sched,
	}, log)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	dispDone := make(chan struct{})
	go func() {
		disp.Run(ctx)
		close(dispDone)
	}()

	httpSrv := &http.Server{
		Addr:    *addr,
		Handler: api.New(st, log),
		// 入站方向同样要有超时纪律：默认值全是无限，慢客户端（或有 bug 的
		// 受信调用方）会无限期占用连接和 goroutine。通知体上限仅 1MB，
		// 这组保守值对正常调用方毫无感知。
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
		IdleTimeout:       2 * time.Minute,
	}
	httpErr := make(chan error, 1)
	go func() { httpErr <- httpSrv.ListenAndServe() }()
	log.Info("relay started", "addr", *addr, "db", *dbPath)

	select {
	case <-ctx.Done():
		log.Info("shutting down")
	case err := <-httpErr:
		log.Error("http server failed", "err", err)
		stop()
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := httpSrv.Shutdown(shutdownCtx); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Warn("http shutdown", "err", err)
	}
	<-dispDone
	log.Info("bye")
}

func parseSchedule(s string) ([]time.Duration, error) {
	if s == "" {
		return nil, nil // dispatcher 使用默认退避表
	}
	var out []time.Duration
	for _, part := range strings.Split(s, ",") {
		d, err := time.ParseDuration(strings.TrimSpace(part))
		if err != nil {
			return nil, fmt.Errorf("bad duration %q: %w", part, err)
		}
		if d <= 0 {
			return nil, fmt.Errorf("duration must be positive: %q", part)
		}
		out = append(out, d)
	}
	return out, nil
}
