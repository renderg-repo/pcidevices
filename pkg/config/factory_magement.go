package config

import (
	"sync"
	"sync/atomic"

	ctlnetwork "github.com/harvester/harvester-network-controller/pkg/generated/controllers/network.harvesterhci.io"
	ctlcore "github.com/rancher/wrangler/pkg/generated/controllers/core"
	"k8s.io/client-go/rest"
	"kubevirt.io/client-go/kubecli"

	ctldevices "github.com/harvester/pcidevices/pkg/generated/controllers/devices.harvesterhci.io"
	ctlkubevirt "github.com/harvester/pcidevices/pkg/generated/controllers/kubevirt.io"
)

// InitialSyncGate coordinates PCIDeviceClaim reconciliation behind the node's first PCIDevice sync.
type InitialSyncGate struct {
	once  sync.Once
	ready atomic.Bool
	ch    chan struct{}
}

func NewInitialSyncGate() *InitialSyncGate {
	return &InitialSyncGate{
		ch: make(chan struct{}),
	}
}

// MarkReady opens the gate once and returns true only for the first caller that opens it.
func (g *InitialSyncGate) MarkReady() bool {
	if g == nil {
		return false
	}
	marked := false
	g.once.Do(func() {
		g.ready.Store(true)
		close(g.ch)
		marked = true
	})
	return marked
}

// IsReady reports whether the initial sync gate is open.
func (g *InitialSyncGate) IsReady() bool {
	if g == nil {
		return true
	}
	return g.ready.Load()
}

// ReadyCh returns a channel that is closed once the gate opens.
func (g *InitialSyncGate) ReadyCh() <-chan struct{} {
	if g == nil {
		ch := make(chan struct{})
		close(ch)
		return ch
	}
	return g.ch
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
