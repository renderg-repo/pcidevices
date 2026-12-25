package nodes

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/jaypipes/ghw"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/client-go/kubernetes/fake"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"

	"github.com/harvester/pcidevices/pkg/apis/devices.harvesterhci.io/v1beta1"
	"github.com/harvester/pcidevices/pkg/config"
	fakev1beta1 "github.com/harvester/pcidevices/pkg/generated/clientset/versioned/fake"
	ctl "github.com/harvester/pcidevices/pkg/generated/controllers/devices.harvesterhci.io/v1beta1"
	"github.com/harvester/pcidevices/pkg/util/fakeclients"
)

var (
	nodeWithGPU = &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: "node-with-gpu",
		},
	}

	nodeWithoutGPU = &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: "node-without-gpu",
			Labels: map[string]string{
				v1beta1.NvidiaDriverNeededKey: "true",
			},
		},
	}
	sriovGPUDevice1 = &v1beta1.SRIOVGPUDevice{
		ObjectMeta: metav1.ObjectMeta{
			Name: "gpu1",
			Labels: map[string]string{
				v1beta1.NodeKeyName: nodeWithGPU.Name,
			},
		},
	}
)

func Test_checkAndUpdateNodeLabels(t *testing.T) {

	var tests = []struct {
		name        string
		nodeName    string
		expectLabel bool
	}{
		{
			name:        "expect to find label",
			nodeName:    nodeWithGPU.Name,
			expectLabel: true,
		},
		{
			name:        "expect to not find label",
			nodeName:    nodeWithoutGPU.Name,
			expectLabel: false,
		},
	}
	assert := require.New(t)
	scheme := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	c := fake.NewSimpleClientset(nodeWithGPU, nodeWithoutGPU)
	nodeClient := fakeclients.NodeClient(c.CoreV1().Nodes)
	nodeCache := fakeclients.NodeCache(c.CoreV1().Nodes)
	v1beta1Client := fakev1beta1.NewSimpleClientset(sriovGPUDevice1)
	sriovGPUCache := fakeclients.SriovGPUDevicesCache(v1beta1Client.DevicesV1beta1().SRIOVGPUDevices)

	for _, v := range tests {
		err := checkAndUpdateNodeLabels(v.nodeName, nodeCache, nodeClient, sriovGPUCache)
		assert.NoError(err, "expected no error during reconcile of nodes")
		nodeObj, err := c.CoreV1().Nodes().Get(context.TODO(), v.nodeName, metav1.GetOptions{})
		assert.NoError(err, "expected no error while fetching node")
		if v.expectLabel {
			assert.Equal(nodeObj.Labels[v1beta1.NvidiaDriverNeededKey], "true", fmt.Sprintf("case: %s", v.name))
		} else {
			assert.Equal(nodeObj.Labels[v1beta1.NvidiaDriverNeededKey], "", fmt.Sprintf("case: %s", v.name))
		}
	}

}

type stubPDCache struct {
	ctl.PCIDeviceClaimCache
	claims []*v1beta1.PCIDeviceClaim
}

func (s *stubPDCache) List(_ labels.Selector) ([]*v1beta1.PCIDeviceClaim, error) {
	return s.claims, nil
}

type stubPDCController struct {
	ctl.PCIDeviceClaimController
	cache     *stubPDCache
	mu        sync.Mutex
	enqueued  []string
	onEnqueue func(name string)
}

func (s *stubPDCController) Cache() ctl.PCIDeviceClaimCache {
	return s.cache
}

func (s *stubPDCController) Enqueue(name string) {
	s.mu.Lock()
	s.enqueued = append(s.enqueued, name)
	fn := s.onEnqueue
	s.mu.Unlock()
	if fn != nil {
		fn(name)
	}
}

type stubNodeCtl struct {
	ctl.NodeController
	requeued []string
}

func (s *stubNodeCtl) EnqueueAfter(name string, _ time.Duration) {
	s.requeued = append(s.requeued, name)
}

func TestReconcileNodeDevicesInitialSyncOrderAndOnceSemantics(t *testing.T) {
	gate := config.NewInitialSyncGate()
	var events []string
	var orphanFailedArg map[string]bool

	pdcCtl := &stubPDCController{
		cache: &stubPDCache{
			claims: []*v1beta1.PCIDeviceClaim{
				{ObjectMeta: metav1.ObjectMeta{Name: "node1-gpu0"}, Spec: v1beta1.PCIDeviceClaimSpec{NodeName: "node1"}},
				{ObjectMeta: metav1.ObjectMeta{Name: "node2-gpu0"}, Spec: v1beta1.PCIDeviceClaimSpec{NodeName: "node2"}},
			},
		},
		onEnqueue: func(name string) {
			require.True(t, gate.IsReady(), "gate must be open before claims are enqueued")
			events = append(events, "enqueue:"+name)
		},
	}

	orphanCalls := 0
	h := &handler{
		nodeName:                 "node1",
		syncGate:                 gate,
		pciDeviceClaimController: pdcCtl,
		nodeCtl:                  &stubNodeCtl{},
		pciListFn:                func() (*ghw.PCIInfo, error) { return &ghw.PCIInfo{}, nil },
		skipManagedNICFn:         func(string) ([]string, error) { return nil, nil },
		postPCIReconcileFn:       func() error { return nil },
		orphanCleanupFn: func() func(context.Context, map[string]bool) {
			return func(ctx context.Context, failedAddrs map[string]bool) {
				require.NotNil(t, ctx)
				require.NoError(t, ctx.Err())
				require.False(t, gate.IsReady(), "orphan cleanup must run strictly BEFORE gate.MarkReady()")
				orphanCalls++
				orphanFailedArg = failedAddrs
				events = append(events, "orphan-cleanup")
			}
		},
	}

	node := &v1beta1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node1"}}

	// 1. Fatal IOMMU error (failedAddrs == nil) must NOT trigger orphan cleanup or open the gate.
	h.reconcilePCIFn = func(string, *ghw.PCIInfo, []string) (map[string]bool, error) {
		return nil, errors.New("iommu unavailable")
	}
	_, err := h.reconcileNodeDevices("node1", node)
	require.Error(t, err)
	require.False(t, gate.IsReady())
	require.Equal(t, 0, orphanCalls)

	// 2. Partial device failure (non-nil failedAddrs) STILL runs orphan cleanup (passing failedAddrs),
	// opens the gate, and enqueues ONLY local claims while returning the error for requeue.
	h.reconcilePCIFn = func(string, *ghw.PCIInfo, []string) (map[string]bool, error) {
		events = append(events, "reconcile-pci")
		return map[string]bool{"0000:01:00.0": true}, errors.New("unrelated nic failed")
	}
	_, err = h.reconcileNodeDevices("node1", node)
	require.Error(t, err)
	require.True(t, gate.IsReady())
	require.Equal(t, 1, orphanCalls)
	require.True(t, orphanFailedArg["0000:01:00.0"])
	require.Equal(t, []string{"reconcile-pci", "orphan-cleanup", "enqueue:node1-gpu0"}, events)

	// 3. Subsequent reconciles must NOT re-run orphan cleanup.
	h.reconcilePCIFn = func(string, *ghw.PCIInfo, []string) (map[string]bool, error) {
		return map[string]bool{}, nil
	}
	_, err = h.reconcileNodeDevices("node1", node)
	require.NoError(t, err)
	require.Equal(t, 1, orphanCalls)

	// 4. If fallback already opened the gate before first sync, late sync must NEVER run orphan cleanup.
	lateGate := config.NewInitialSyncGate()
	require.True(t, lateGate.MarkReadyFallback())
	lateOrphanCalls := 0
	hLate := &handler{
		nodeName:                 "node1",
		syncGate:                 lateGate,
		pciDeviceClaimController: pdcCtl,
		nodeCtl:                  &stubNodeCtl{},
		pciListFn:                func() (*ghw.PCIInfo, error) { return &ghw.PCIInfo{}, nil },
		skipManagedNICFn:         func(string) ([]string, error) { return nil, nil },
		postPCIReconcileFn:       func() error { return nil },
		reconcilePCIFn:           func(string, *ghw.PCIInfo, []string) (map[string]bool, error) { return map[string]bool{}, nil },
		orphanCleanupFn: func() func(context.Context, map[string]bool) {
			return func(context.Context, map[string]bool) { lateOrphanCalls++ }
		},
	}
	_, err = hLate.reconcileNodeDevices("node1", node)
	require.NoError(t, err)
	require.Equal(t, 0, lateOrphanCalls, "late initial sync must not run orphan cleanup after fallback opened gate")
}
