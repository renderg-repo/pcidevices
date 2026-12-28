package controller

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"

	"github.com/harvester/pcidevices/pkg/apis/devices.harvesterhci.io/v1beta1"
	"github.com/harvester/pcidevices/pkg/config"
	v1beta1ctl "github.com/harvester/pcidevices/pkg/generated/controllers/devices.harvesterhci.io/v1beta1"
)

type stubClaimCache struct {
	v1beta1ctl.PCIDeviceClaimCache
	claims []*v1beta1.PCIDeviceClaim
}

func (s *stubClaimCache) List(_ labels.Selector) ([]*v1beta1.PCIDeviceClaim, error) {
	return s.claims, nil
}

type stubClaimController struct {
	v1beta1ctl.PCIDeviceClaimController
	cache    *stubClaimCache
	mu       sync.Mutex
	enqueued []string
}

func (s *stubClaimController) Cache() v1beta1ctl.PCIDeviceClaimCache {
	return s.cache
}

func (s *stubClaimController) Enqueue(name string) {
	s.mu.Lock()
	s.enqueued = append(s.enqueued, name)
	s.mu.Unlock()
}

func (s *stubClaimController) getEnqueued() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]string, len(s.enqueued))
	copy(out, s.enqueued)
	return out
}

func TestInitialSyncFallbackTimerBlocksLateOrphanCleanup(t *testing.T) {
	gate := config.NewInitialSyncGate()

	ctl := &stubClaimController{
		cache: &stubClaimCache{
			claims: []*v1beta1.PCIDeviceClaim{
				{ObjectMeta: metav1.ObjectMeta{Name: "node1-claim"}, Spec: v1beta1.PCIDeviceClaimSpec{NodeName: "node1"}},
				{ObjectMeta: metav1.ObjectMeta{Name: "node2-claim"}, Spec: v1beta1.PCIDeviceClaimSpec{NodeName: "node2"}},
			},
		},
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	startInitialSyncFallbackTimer(ctx, gate, ctl, "node1", 30*time.Millisecond)

	require.False(t, gate.IsReady())
	select {
	case <-gate.ReadyCh():
	case <-time.After(2 * time.Second):
		t.Fatal("expected fallback timer to open InitialSyncGate")
	}
	require.True(t, gate.IsReady())
	_, ok := gate.TryBeginOrphanCleanup(context.Background())
	require.False(t, ok, "late initial sync must NOT run orphan cleanup after fallback opened gate")

	require.Eventually(t, func() bool {
		return len(ctl.getEnqueued()) == 1
	}, time.Second, 10*time.Millisecond)
	require.Equal(t, []string{"node1-claim"}, ctl.getEnqueued())
}

func TestInitialSyncFallbackCancelsAndBoundsInFlightOrphanCleanup(t *testing.T) {
	// 1. Cooperative orphan cleanup sees orphanCtx canceled by MarkReadyFallback and finishes cleanly.
	gate := config.NewInitialSyncGate()
	gate.SetTimeouts(5*time.Second, 500*time.Millisecond)

	orphanCtx, ok := gate.TryBeginOrphanCleanup(context.Background())
	require.True(t, ok)
	require.NotNil(t, orphanCtx)
	_, dupOK := gate.TryBeginOrphanCleanup(context.Background())
	require.False(t, dupOK, "duplicate orphan cleanup must be rejected")

	cleanupExited := make(chan struct{})
	go func() {
		defer close(cleanupExited)
		<-orphanCtx.Done()
		gate.FinishOrphanCleanupAndMarkReady()
	}()

	fallbackDone := make(chan bool, 1)
	go func() {
		fallbackDone <- gate.MarkReadyFallback()
	}()

	select {
	case <-cleanupExited:
	case <-time.After(time.Second):
		t.Fatal("expected MarkReadyFallback to cancel orphanCtx")
	}
	select {
	case openedByFallback := <-fallbackDone:
		require.False(t, openedByFallback, "cleanup finished and opened gate cleanly after cancellation")
	case <-time.After(time.Second):
		t.Fatal("MarkReadyFallback did not return after cleanup finished")
	}
	require.True(t, gate.IsReady())

	// 2. Even if an orphan cleanup goroutine hangs ignoring ctx, MarkReadyFallback still opens bounded!
	gateHung := config.NewInitialSyncGate()
	gateHung.SetTimeouts(5*time.Second, 40*time.Millisecond)
	hungCtx, ok := gateHung.TryBeginOrphanCleanup(context.Background())
	require.True(t, ok)

	start := time.Now()
	require.True(t, gateHung.MarkReadyFallback(), "fallback must open gate once bounded wait elapses")
	require.Less(t, time.Since(start), time.Second)
	require.Error(t, hungCtx.Err(), "orphanCtx must be canceled before fallback opens gate")
	require.True(t, gateHung.IsReady())

	// 3. Codex R3-P1-1: Concurrent MarkReadyFallback vs TryBeginOrphanCleanup race stress:
	// fallbackTriggered is latched before releasing mu, so TryBeginOrphanCleanup can never start after fallback begins.
	for iter := 0; iter < 50; iter++ {
		g := config.NewInitialSyncGate()
		g.SetTimeouts(5*time.Second, 20*time.Millisecond)
		var wg sync.WaitGroup
		var fallbackFinished, orphanStartedAfterFallback bool
		var mu sync.Mutex

		wg.Add(2)
		go func() {
			defer wg.Done()
			g.MarkReadyFallback()
			mu.Lock()
			fallbackFinished = true
			mu.Unlock()
		}()
		go func() {
			defer wg.Done()
			ctx, ok := g.TryBeginOrphanCleanup(context.Background())
			if ok {
				mu.Lock()
				if fallbackFinished {
					orphanStartedAfterFallback = true
				}
				mu.Unlock()
				_ = ctx
				g.FinishOrphanCleanupAndMarkReady()
			}
		}()
		wg.Wait()
		require.False(t, orphanStartedAfterFallback, "orphan cleanup must never start after MarkReadyFallback completes")
		require.True(t, g.IsReady())
		_, lateOK := g.TryBeginOrphanCleanup(context.Background())
		require.False(t, lateOK)
	}
}
