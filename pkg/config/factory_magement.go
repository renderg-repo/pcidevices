package config

import (
	"context"
	"sync"
	"time"

	ctlnetwork "github.com/harvester/harvester-network-controller/pkg/generated/controllers/network.harvesterhci.io"
	ctlcore "github.com/rancher/wrangler/pkg/generated/controllers/core"
	"k8s.io/client-go/rest"
	"kubevirt.io/client-go/kubecli"

	ctldevices "github.com/harvester/pcidevices/pkg/generated/controllers/devices.harvesterhci.io"
	ctlkubevirt "github.com/harvester/pcidevices/pkg/generated/controllers/kubevirt.io"
)

const (
	DefaultOrphanCleanupTimeout = 15 * time.Second
	DefaultFallbackOrphanWait   = 2 * time.Second
)

// InitialSyncGate serializes delayed startup orphan cleanup against the bounded fallback timer
// and opens PCIDeviceClaim reconciliation once initial sync (or bounded fallback) completes.
type InitialSyncGate struct {
	mu                 sync.Mutex
	orphanRunning      bool
	orphanDone         bool
	fallbackTriggered  bool
	orphanDoneCh       chan struct{}
	orphanCancel       context.CancelFunc
	ready              bool
	readyCh            chan struct{}
	orphanTimeout      time.Duration
	fallbackOrphanWait time.Duration
}

func NewInitialSyncGate() *InitialSyncGate {
	return &InitialSyncGate{
		readyCh:            make(chan struct{}),
		orphanTimeout:      DefaultOrphanCleanupTimeout,
		fallbackOrphanWait: DefaultFallbackOrphanWait,
	}
}

// SetTimeouts overrides orphan cleanup timeout and fallback wait cap (primarily for tests).
func (g *InitialSyncGate) SetTimeouts(orphanTimeout, fallbackWait time.Duration) {
	if g == nil {
		return
	}
	g.mu.Lock()
	if orphanTimeout > 0 {
		g.orphanTimeout = orphanTimeout
	}
	if fallbackWait > 0 {
		g.fallbackOrphanWait = fallbackWait
	}
	g.mu.Unlock()
}

// TryBeginOrphanCleanup grants exclusive permission to run the one-shot startup orphan cleanup
// under a bounded cancellable context. Returns (nil, false) if fallback already opened the gate
// or orphan cleanup has already started/finished.
func (g *InitialSyncGate) TryBeginOrphanCleanup(parentCtx context.Context) (context.Context, bool) {
	if g == nil {
		if parentCtx == nil {
			parentCtx = context.Background()
		}
		return parentCtx, true
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.ready || g.orphanDone || g.orphanRunning || g.fallbackTriggered {
		return nil, false
	}
	if parentCtx == nil {
		parentCtx = context.Background()
	}
	timeout := g.orphanTimeout
	if timeout <= 0 {
		timeout = DefaultOrphanCleanupTimeout
	}
	orphanCtx, cancel := context.WithTimeout(parentCtx, timeout)
	g.orphanRunning = true
	g.orphanCancel = cancel
	g.orphanDoneCh = make(chan struct{})
	return orphanCtx, true
}

// FinishOrphanCleanupAndMarkReady completes orphan cleanup, opens the gate, and unblocks waiters.
func (g *InitialSyncGate) FinishOrphanCleanupAndMarkReady() bool {
	if g == nil {
		return false
	}
	g.mu.Lock()
	cancel := g.orphanCancel
	g.orphanCancel = nil
	doneCh := g.orphanDoneCh
	g.orphanDoneCh = nil
	g.orphanRunning = false
	g.orphanDone = true
	opened := !g.ready
	if !g.ready {
		g.ready = true
		close(g.readyCh)
	}
	g.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if doneCh != nil {
		close(doneCh)
	}
	return opened
}

// MarkReadyFallback opens the gate from the bounded startup fallback timer without running orphan cleanup.
// If orphan cleanup is mid-flight, it cancels orphanCtx first and waits bounded by fallbackOrphanWait.
func (g *InitialSyncGate) MarkReadyFallback() bool {
	if g == nil {
		return false
	}
	g.mu.Lock()
	g.fallbackTriggered = true
	cancel := g.orphanCancel
	doneCh := g.orphanDoneCh
	waitDur := g.fallbackOrphanWait
	if waitDur <= 0 {
		waitDur = DefaultFallbackOrphanWait
	}
	g.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if doneCh != nil {
		timer := time.NewTimer(waitDur)
		select {
		case <-doneCh:
			timer.Stop()
		case <-timer.C:
		}
	}

	g.mu.Lock()
	if g.ready {
		g.mu.Unlock()
		return false
	}
	g.ready = true
	close(g.readyCh)
	g.mu.Unlock()
	return true
}

// MarkReady opens the gate safely using the same exclusion rules as MarkReadyFallback.
func (g *InitialSyncGate) MarkReady() bool {
	return g.MarkReadyFallback()
}

// IsReady reports whether the initial sync gate is open.
func (g *InitialSyncGate) IsReady() bool {
	if g == nil {
		return true
	}
	g.mu.Lock()
	ready := g.ready
	g.mu.Unlock()
	return ready
}

// ReadyCh returns a channel closed once the gate opens.
func (g *InitialSyncGate) ReadyCh() <-chan struct{} {
	if g == nil {
		ch := make(chan struct{})
		close(ch)
		return ch
	}
	return g.readyCh
}

type FactoryManager struct {
	DeviceFactory   *ctldevices.Factory
	CoreFactory     *ctlcore.Factory
	NetworkFactory  *ctlnetwork.Factory
	KubevirtFactory *ctlkubevirt.Factory

	KubevirtClient kubecli.KubevirtClient
	Cfg            *rest.Config

	InitialSyncGate  *InitialSyncGate
	RunOrphanCleanup func(ctx context.Context, failedAddrs map[string]bool)
}

func NewFactoryManager(
	deviceFactory *ctldevices.Factory,
	coreFactory *ctlcore.Factory,
	networkFactory *ctlnetwork.Factory,
	kubevirtFactory *ctlkubevirt.Factory,
	kubevirtClient kubecli.KubevirtClient,
	cfg *rest.Config,
) *FactoryManager {
	return &FactoryManager{
		DeviceFactory:   deviceFactory,
		CoreFactory:     coreFactory,
		NetworkFactory:  networkFactory,
		KubevirtFactory: kubevirtFactory,
		KubevirtClient:  kubevirtClient,
		Cfg:             cfg,
		InitialSyncGate: NewInitialSyncGate(),
	}
}
