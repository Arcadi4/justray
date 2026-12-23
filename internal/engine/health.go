package engine

import (
	"context"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing/service"

	"github.com/luynrs/justray/internal/domain"
	"github.com/luynrs/justray/internal/engine/outbound"
	"github.com/luynrs/justray/internal/ipc"
)

type relayHealth struct {
	node   domain.Node
	url    string
	cancel context.CancelFunc
	done   chan struct{}
}

func (h *relayHealth) stop() {
	if h.cancel != nil {
		h.cancel()
		<-h.done
		h.cancel = nil
	}
}

func (e *box) watchRelay() {
	h := &e.health
	// WireGuard endpoints cannot run two copies of the same interface.
	if e.inst == nil || h.url == "" || h.node.Protocol == domain.WG {
		return
	}
	ctx, cancel := context.WithCancel(e.runtime)
	h.cancel, h.done = cancel, make(chan struct{})
	go func() {
		defer close(h.done)
		timer := time.NewTimer(time.Minute)
		defer timer.Stop()
		failures := 0
		for {
			select {
			case <-ctx.Done():
				return
			case <-timer.C:
				failures = e.checkHealth(ctx, failures)
				if failures == 0 {
					timer.Reset(time.Minute)
				} else {
					timer.Reset(10 * time.Second)
				}
			}
		}
	}()
}

// Dial the running outbound, not the mixed listener: its rules can send the
// probe direct even when the selected relay is completely unreachable.
func checkRelay(ctx context.Context, r *nodeRuntime, url string) error {
	ctx, cancel := context.WithTimeout(ctx, ipc.Wait)
	defer cancel()
	ctx = adapter.WithContext(ctx, &adapter.InboundContext{Outbound: r.Tag()})
	_, err := delay(ctx, r, url)
	return err
}

func (e *box) checkHealth(ctx context.Context, failures int) int {
	if checkRelay(ctx, e.proxy().current.Load(), e.health.url) == nil || ctx.Err() != nil {
		return 0
	}
	if failures < 2 {
		return failures + 1
	}
	// A changed network can leave the server hostname pointing at a stale IP.
	// Keep existing flows and the TUN intact, even if the new dialer fails.
	service.FromContext[adapter.DNSRouter](e.runtime).ClearCache()
	ctx, cancel := context.WithTimeout(ctx, 2*ipc.Wait)
	defer cancel()
	config, err := outbound.New(e.health.node, outbound.Tag)
	if err == nil {
		err = e.swap(ctx, config, true, e.health.url)
	}
	if err == nil {
		log.Info("recovered relay after three failed health checks")
	} else if ctx.Err() != context.Canceled {
		log.Warn("relay health check failed; keeping current outbound because replacement failed validation")
	}
	return 0
}
