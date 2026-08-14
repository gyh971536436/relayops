// wsload 是轻量 WebSocket 连接/负载生成器，用于本地重连、扇出和慢消费者实验。
package main

import (
	"context"
	"flag"
	"fmt"
	"net/url"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/gorilla/websocket"
)

// main 建立指定数量的 WebSocket 连接并统计收包，用于本地验证扇出、重连和慢消费者行为。
func main() {
	base := flag.String("base", "ws://localhost:8080/ws", "WebSocket endpoint")
	token := flag.String("token", "", "access token")
	room := flag.String("room", "", "room id")
	connections := flag.Int("connections", 100, "concurrent connections")
	duration := flag.Duration("duration", 30*time.Second, "test duration")
	flag.Parse()
	if *token == "" || *room == "" {
		fmt.Fprintln(os.Stderr, "-token and -room are required")
		os.Exit(2)
	}

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()
	ctx, timeoutCancel := context.WithTimeout(ctx, *duration)
	defer timeoutCancel()

	var connected, failed, messages atomic.Int64
	var wg sync.WaitGroup
	start := time.Now()
	for i := 0; i < *connections; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			u, err := url.Parse(*base)
			if err != nil {
				failed.Add(1)
				return
			}
			q := u.Query()
			q.Set("token", *token)
			q.Set("room_id", *room)
			q.Set("after_seq", "0")
			u.RawQuery = q.Encode()
			conn, _, err := websocket.DefaultDialer.DialContext(ctx, u.String(), nil)
			if err != nil {
				failed.Add(1)
				return
			}
			connected.Add(1)
			defer conn.Close()
			go func() { <-ctx.Done(); _ = conn.Close() }()
			for {
				_ = conn.SetReadDeadline(time.Now().Add(70 * time.Second))
				if _, _, err = conn.ReadMessage(); err != nil {
					select {
					case <-ctx.Done():
						return
					default:
						failed.Add(1)
						return
					}
				}
				messages.Add(1)
			}
		}()
	}
	<-ctx.Done()
	wg.Wait()
	fmt.Printf("connections=%d failed=%d received=%d duration=%s\n", connected.Load(), failed.Load(), messages.Load(), time.Since(start).Round(time.Millisecond))
}
