package config

import (
	"sync"

	ctlnetwork "github.com/harvester/harvester-network-controller/pkg/generated/controllers/network.harvesterhci.io"
	ctlcore "github.com/rancher/wrangler/pkg/generated/controllers/core"
	"k8s.io/client-go/rest"
	"kubevirt.io/client-go/kubecli"

	ctldevices "github.com/harvester/pcidevices/pkg/generated/controllers/devices.harvesterhci.io"
	ctlkubevirt "github.com/harvester/pcidevices/pkg/generated/controllers/kubevirt.io"
)

// InitialSyncGate serializes delayed startup orphan cleanup against the fallback timer and opens
// PCIDeviceClaim reconciliation once initial sync (or bounded fallback) completes.
type InitialSyncGate struct {
	mu            sync.Mutex
	cond          *sync.Cond
	orphanRunning bool
	orphanDone    bool
	ready         bool
	readyCh       chan struct{}
}

func NewInitialSyncGate() *InitialSyncGate {
	g := &InitialSyncGate{
		readyCh: make(chan struct{}),
	}
	g.cond = sync.NewCond(&g.mu)
	return g
}

// TryBeginOrphanCleanup grants exclusive permission to run the one-shot startup orphan cleanup.
// Returns false if fallback already opened the gate or orphan cleanup has already started/finished.
func (g *InitialSyncGate) TryBeginOrphanCleanup() bool {
	if g == nil {
		return true
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.ready || g.orphanDone || g.orphanRunning {
		return false
	}
	g.orphanRunning = true
	return true
}

// FinishOrphanCleanupAndMarkReady completes orphan cleanup, opens the gate, and wakes fallback waiters.
func (g *InitialSyncGate) FinishOrphanCleanupAndMarkReady() bool {
	if g == nil {
		return false
	}
	g.mu.Lock()
	g.orphanRunning = false
	g.orphanDone = true
	opened := !g.ready
	if !g.ready {
		g.ready = true
		close(g.readyCh)
	}
	g.cond.Broadcast()
	g.mu.Unlock()
	return opened
}

// MarkReadyFallback opens the gate from the bounded startup fallback timer without running orphan cleanup.
// If orphan cleanup is currently running, it waits for cleanup to finish instead of racing open.
func (g *InitialSyncGate) MarkReadyFallback() bool {
	if g == nil {
		return false
	}
	g.mu.Lock()
	for g.orphanRunning {
		g.cond.Wait()
	}
	if g.ready {
		g.mu.Unlock()
		return false
	}
	g.ready = true
	close(g.readyCh)
	g.cond.Broadcast()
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
	RunOrphanCleanup func(failedAddrs map[string]bool)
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
