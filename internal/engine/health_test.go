package engine

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/luynrs/justray/internal/domain"
)

func TestRelayRecovery(t *testing.T) {
	good, calls := testHTTPProxy(t)
	defer good.Close()
	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
	}))
	defer bad.Close()
	node := func(server *httptest.Server) domain.Node {
		return domain.Node{ID: "relay", Protocol: domain.HTTP, Server: "127.0.0.1", Port: server.Listener.Addr().(*net.TCPAddr).Port}
	}
	settings, err := (domain.Settings{}).Normalize()
	must(t, err)
	settings.Mode = "direct all"
	settings.Port = 0
	settings.ProbeURL = "http://example.test/"
	e := New(t.Context(), "").(*box)
	defer func() { _ = e.Stop() }()
	must(t, e.Apply(t.Context(), Spec{Node: node(good), Settings: settings}))
	e.health.stop() // Drive the same checks synchronously instead of waiting for timers.
	instance := e.inst
	if e.checkHealth(t.Context(), 2) != 0 || calls.Load() != 1 {
		t.Fatal("healthy relay did not clear the failure streak")
	}

	// Simulate an unusable live transport while the configured endpoint works.
	must(t, e.swap(t.Context(), testConfig(t, node(bad)), false, ""))
	stale := e.proxy().current.Load()
	failures := e.checkHealth(t.Context(), 0)
	failures = e.checkHealth(t.Context(), failures)
	if failures != 2 || calls.Load() != 1 || e.proxy().current.Load() != stale {
		t.Fatal("transient failures replaced the live relay")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	e.checkHealth(ctx, failures)
	if e.proxy().current.Load() != stale || calls.Load() != 1 {
		t.Fatal("canceled check replaced the relay")
	}
	e.health.node = node(bad)
	e.checkHealth(t.Context(), failures)
	if e.proxy().current.Load() != stale || stale.ctx.Err() != nil {
		t.Fatal("unreachable replacement displaced the live relay")
	}
	e.health.node = node(good)
	e.checkHealth(t.Context(), failures)
	if e.inst != instance || calls.Load() != 2 {
		t.Fatal("recovery must validate the replacement without restarting the engine")
	}
	must(t, checkRelay(t.Context(), e.proxy().current.Load(), settings.ProbeURL))
	if calls.Load() != 3 {
		t.Fatal("new traffic did not reach the recovered relay")
	}
}
