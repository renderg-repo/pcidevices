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
	require.False(t, gate.TryBeginOrphanCleanup(), "late initial sync must NOT run orphan cleanup after fallback opened gate")

	require.Eventually(t, func() bool {
		return len(ctl.getEnqueued()) == 1
	}, time.Second, 10*time.Millisecond)
	require.Equal(t, []string{"node1-claim"}, ctl.getEnqueued())
}

func TestInitialSyncFallbackWaitsForInFlightOrphanCleanup(t *testing.T) {
	gate := config.NewInitialSyncGate()
	require.True(t, gate.TryBeginOrphanCleanup())
	require.False(t, gate.TryBeginOrphanCleanup(), "duplicate orphan cleanup must be rejected")

	fallbackDone := make(chan bool, 1)
	go func() {
		fallbackDone <- gate.MarkReadyFallback()
	}()

	// Fallback must block while orphan cleanup is actively running (never concurrently open gate).
	select {
	case <-fallbackDone:
		t.Fatal("MarkReadyFallback must wait while orphan cleanup is running")
	case <-time.After(40 * time.Millisecond):
	}
	require.False(t, gate.IsReady())

	require.True(t, gate.FinishOrphanCleanupAndMarkReady())
	require.True(t, gate.IsReady())
	select {
	case openedByFallback := <-fallbackDone:
		require.False(t, openedByFallback, "fallback must observe gate already opened by orphan cleanup")
	case <-time.After(time.Second):
		t.Fatal("MarkReadyFallback did not unblock after FinishOrphanCleanupAndMarkReady")
	}
}
