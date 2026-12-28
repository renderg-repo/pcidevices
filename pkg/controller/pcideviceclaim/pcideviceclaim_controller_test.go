package pcideviceclaim

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	v1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	kubevirtv1 "kubevirt.io/api/core/v1"

	"github.com/harvester/pcidevices/pkg/apis/devices.harvesterhci.io/v1beta1"
	"github.com/harvester/pcidevices/pkg/config"
	"github.com/harvester/pcidevices/pkg/deviceplugins"
	"github.com/harvester/pcidevices/pkg/generated/clientset/versioned/fake"
	v1beta1gen "github.com/harvester/pcidevices/pkg/generated/controllers/devices.harvesterhci.io/v1beta1"
	"github.com/harvester/pcidevices/pkg/util/fakeclients"
)

func TestHandler_getOrphanedPCIDevices(t *testing.T) {
	type args struct {
		nodename string
		pdcs     *v1beta1.PCIDeviceClaimList
		pds      *v1beta1.PCIDeviceList
	}
	orphanpd := v1beta1.PCIDevice{
		ObjectMeta: v1.ObjectMeta{
			Name: "testnode1-00003f062",
			UID:  "450a6607-b836-46fe-9ced-c23cb2cfdef0",
		},
		Status: v1beta1.PCIDeviceStatus{
			Address:           "0000:3f:06.2",
			KernelDriverInUse: "vfio-pci",
			NodeName:          "testnode1",
		},
	}
	pd := v1beta1.PCIDevice{
		ObjectMeta: v1.ObjectMeta{
			Name: "testnode1-00003f063",
		},
		Status: v1beta1.PCIDeviceStatus{
			Address:           "0000:3f:06.3",
			KernelDriverInUse: "vfio-pci",
			NodeName:          "testnode1",
		},
	}
	pdc := v1beta1.PCIDeviceClaim{
		ObjectMeta: v1.ObjectMeta{
			Name: "testnode1-00003f063",
			OwnerReferences: []v1.OwnerReference{
				{
					Kind: "PCIDevice",
					Name: "testnode1-00003f063",
					UID:  pd.GetObjectMeta().GetUID(),
				},
			},
		},
	}

	tests := []struct {
		name    string
		args    args
		want    *v1beta1.PCIDeviceList
		wantErr bool
	}{
		{
			name: "One PCIDevice bound to vfio-pci and zero PCIDeviceClaims",
			args: args{
				nodename: "testnode1",
				pdcs:     &v1beta1.PCIDeviceClaimList{},
				pds: &v1beta1.PCIDeviceList{
					Items: []v1beta1.PCIDevice{orphanpd}},
			},
			want:    &v1beta1.PCIDeviceList{Items: []v1beta1.PCIDevice{orphanpd}},
			wantErr: false,
		},
		{
			name: "Two PCIDevices bound to vfio-pci and one PCIDeviceClaim",
			args: args{
				nodename: "testnode1",
				pdcs: &v1beta1.PCIDeviceClaimList{
					Items: []v1beta1.PCIDeviceClaim{
						pdc,
					},
				},
				pds: &v1beta1.PCIDeviceList{
					Items: []v1beta1.PCIDevice{
						orphanpd, // this should be returned
						pd,       // this should not be returned, since it's claimed above
					},
				},
			},
			want: &v1beta1.PCIDeviceList{
				Items: []v1beta1.PCIDevice{
					orphanpd,
				},
			},
			wantErr: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := getOrphanedPCIDevices(tt.args.pdcs, tt.args.pds, tt.args.nodename)
			if (err != nil) != tt.wantErr {
				t.Errorf("Handler.getOrphanedPCIDevices() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("Handler.getOrphanedPCIDevices() = %v, \nwant %v", got, tt.want)
			}
		})
	}
}

var (
	pd = &v1beta1.PCIDevice{
		ObjectMeta: v1.ObjectMeta{
			Name: "testnode1-00003f063",
		},
		Status: v1beta1.PCIDeviceStatus{
			Address:           "0000:3f:06.3",
			KernelDriverInUse: "vfio-pci",
			NodeName:          "testnode1",
			ResourceName:      "intel.com/82571EB_82571GB_GIGABIT_ETHERNET_CONTROLLER_COPPER",
			VendorID:          "8086",
			DeviceID:          "10bc",
		},
	}

	kubevirtCR = &kubevirtv1.KubeVirt{
		ObjectMeta: v1.ObjectMeta{
			Name:      "kubevirt",
			Namespace: "harvester-system",
		},
		Spec: kubevirtv1.KubeVirtSpec{
			Configuration: kubevirtv1.KubeVirtConfiguration{},
		},
	}

	permittedHostDevices = &kubevirtv1.PermittedHostDevices{
		PciHostDevices: []kubevirtv1.PciHostDevice{
			{
				PCIVendorSelector: "8086:10bc",
				ResourceName:      "intel.com/82571EB_82571GB_GIGABIT_ETHERNET_CONTROLLER_COPPER",
			},
		},
	}
)

func Test_permitHostDeviceInKubevirtWithNoDevices(t *testing.T) {
	assert := require.New(t)
	kvCopy := reconcileKubevirtCR(kubevirtCR, pd)
	assert.Len(kvCopy.Spec.Configuration.PermittedHostDevices.PciHostDevices, 1, "expected to find one device added")
}

func Test_permitHostDeviceInKubevirtWithoutExternalResourceDevices(t *testing.T) {
	assert := require.New(t)
	permittedHostDevices.PciHostDevices[0].ExternalResourceProvider = false
	kubevirtCR.Spec.Configuration.PermittedHostDevices = permittedHostDevices
	kvCopy := reconcileKubevirtCR(kubevirtCR, pd)
	assert.False(reflect.DeepEqual(kvCopy.Spec.Configuration.PermittedHostDevices, kubevirtCR.Spec.Configuration.PermittedHostDevices), "expected to find changes in the kubevirt CR")
	assert.Len(kvCopy.Spec.Configuration.PermittedHostDevices.PciHostDevices, 1, "expected to find one device added")
	assert.True(kvCopy.Spec.Configuration.PermittedHostDevices.PciHostDevices[0].ExternalResourceProvider, "expected external resource provider to be updated")
}

func Test_permitHostDeviceInKubevirtWithExternalResourceDevices(t *testing.T) {
	assert := require.New(t)
	permittedHostDevices.PciHostDevices[0].ExternalResourceProvider = true
	kubevirtCR.Spec.Configuration.PermittedHostDevices = permittedHostDevices
	kvCopy := reconcileKubevirtCR(kubevirtCR, pd)
	assert.True(reflect.DeepEqual(kvCopy.Spec.Configuration.PermittedHostDevices, kubevirtCR.Spec.Configuration.PermittedHostDevices), "expected to find no changes in the kubevirt CR")
	assert.Len(kvCopy.Spec.Configuration.PermittedHostDevices.PciHostDevices, 1, "expected to find one device added")
	assert.True(kvCopy.Spec.Configuration.PermittedHostDevices.PciHostDevices[0].ExternalResourceProvider, "expected external resource provider to be updated")
}

type fakeClaimCache struct {
	v1beta1gen.PCIDeviceClaimCache
	mu     sync.RWMutex
	claims []*v1beta1.PCIDeviceClaim
	onList func()
}

func (f *fakeClaimCache) setClaims(claims ...*v1beta1.PCIDeviceClaim) {
	f.mu.Lock()
	f.claims = claims
	f.mu.Unlock()
}

func (f *fakeClaimCache) List(_ labels.Selector) ([]*v1beta1.PCIDeviceClaim, error) {
	f.mu.RLock()
	fn := f.onList
	f.mu.RUnlock()
	if fn != nil {
		fn()
	}
	f.mu.RLock()
	defer f.mu.RUnlock()
	out := make([]*v1beta1.PCIDeviceClaim, len(f.claims))
	copy(out, f.claims)
	return out, nil
}

type enqueueAfterCall struct {
	name     string
	duration time.Duration
}

type fakeClaimController struct {
	v1beta1gen.PCIDeviceClaimController
	client        fakeclients.PCIDeviceClaimsClient
	cache         *fakeClaimCache
	mu            sync.Mutex
	statusUpdates []*v1beta1.PCIDeviceClaim
	enqueueAfters []enqueueAfterCall
}

func (f *fakeClaimController) Cache() v1beta1gen.PCIDeviceClaimCache {
	return f.cache
}

func (f *fakeClaimController) EnqueueAfter(name string, duration time.Duration) {
	f.mu.Lock()
	f.enqueueAfters = append(f.enqueueAfters, enqueueAfterCall{name: name, duration: duration})
	f.mu.Unlock()
}

func (f *fakeClaimController) UpdateStatus(d *v1beta1.PCIDeviceClaim) (*v1beta1.PCIDeviceClaim, error) {
	f.mu.Lock()
	f.statusUpdates = append(f.statusUpdates, d.DeepCopy())
	f.mu.Unlock()
	return f.client.UpdateStatus(d)
}

type mockDeviceHandler struct {
	mu      sync.RWMutex
	groups  map[string]string
	drivers map[string]string
	vfioOK  map[string]bool
}

func (m *mockDeviceHandler) GetDeviceIOMMUGroup(_, addr string) (string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.groups[addr], nil
}

func (m *mockDeviceHandler) GetDeviceDriver(_, addr string) (string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.drivers[addr], nil
}

func (m *mockDeviceHandler) GetDeviceNumaNode(_, _ string) int { return 0 }

func (m *mockDeviceHandler) GetDevicePCIID(_, _ string) (string, error) { return "10de:2204", nil }

func (m *mockDeviceHandler) CharDeviceExists(p string) bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	base := filepath.Base(p)
	if base == "vfio" {
		return true
	}
	return m.vfioOK[base]
}

func (m *mockDeviceHandler) CheckPCIConfigHealthy(_, _ string) (bool, error) {
	return true, nil
}

func TestPCIDeviceIsClaimedAndGetPCIDeviceForClaimSafety(t *testing.T) {
	dev := &v1beta1.PCIDevice{
		ObjectMeta: v1.ObjectMeta{Name: "node1-000004000", UID: types.UID("uid-gpu0")},
		Status:     v1beta1.PCIDeviceStatus{Address: "0000:04:00.0", NodeName: "node1", KernelDriverInUse: vfioPCIDriver},
	}
	// Earlier claim with OwnerReferences == nil must NOT short-circuit matching of later claim.
	nilOwnerOther := v1beta1.PCIDeviceClaim{
		ObjectMeta: v1.ObjectMeta{Name: "node1-other"},
		Spec:       v1beta1.PCIDeviceClaimSpec{NodeName: "node1", Address: "0000:99:00.0"},
	}
	// Cross-node claim with same PCI address must NOT match node1.
	remoteClaim := v1beta1.PCIDeviceClaim{
		ObjectMeta: v1.ObjectMeta{Name: "node2-000004000"},
		Spec:       v1beta1.PCIDeviceClaimSpec{NodeName: "node2", Address: "0000:04:00.0"},
	}
	// Multi-OwnerReference match via UID.
	uidClaim := v1beta1.PCIDeviceClaim{
		ObjectMeta: v1.ObjectMeta{
			Name: "node1-000004000",
			OwnerReferences: []v1.OwnerReference{
				{Kind: "OtherKind", Name: "irrelevant"},
				{Kind: "PCIDevice", Name: "different-name", UID: types.UID("uid-gpu0")},
			},
		},
		Spec: v1beta1.PCIDeviceClaimSpec{NodeName: "node1", Address: "0000:04:00.0"},
	}
	require.False(t, pciDeviceIsClaimed(dev, &v1beta1.PCIDeviceClaimList{Items: []v1beta1.PCIDeviceClaim{nilOwnerOther, remoteClaim}}, "node1"))
	require.True(t, pciDeviceIsClaimed(dev, &v1beta1.PCIDeviceClaimList{Items: []v1beta1.PCIDeviceClaim{nilOwnerOther, uidClaim}}, "node1"))

	// Address fallback on same node when OwnerReferences is nil.
	addrOnlyClaim := v1beta1.PCIDeviceClaim{
		ObjectMeta: v1.ObjectMeta{Name: "node1-addr-only"},
		Spec:       v1beta1.PCIDeviceClaimSpec{NodeName: "node1", Address: "0000:04:00.0"},
	}
	require.True(t, pciDeviceIsClaimed(dev, &v1beta1.PCIDeviceClaimList{Items: []v1beta1.PCIDeviceClaim{addrOnlyClaim}}, "node1"))

	// getPCIDeviceForClaim safely traverses OwnerReferences and falls back to PCIDeviceNameForHostname.
	cs := fake.NewSimpleClientset(dev)
	h := &Handler{pdClient: fakeclients.PCIDevicesClient(cs.DevicesV1beta1().PCIDevices)}
	got, err := h.getPCIDeviceForClaim(&addrOnlyClaim)
	require.NoError(t, err)
	require.Equal(t, dev.Name, got.Name)

	multiOwnerClaim := &v1beta1.PCIDeviceClaim{
		ObjectMeta: v1.ObjectMeta{
			Name: "claim-multi",
			OwnerReferences: []v1.OwnerReference{
				{Kind: "Other", Name: "wrong"},
				{Kind: "PCIDevice", Name: dev.Name},
			},
		},
	}
	got, err = h.getPCIDeviceForClaim(multiOwnerClaim)
	require.NoError(t, err)
	require.Equal(t, dev.Name, got.Name)
}

func TestReconcileGateUnconditionalStartNoMutateAndOnRemoveActiveClaims(t *testing.T) {
	const resName = "nvidia.com/GA102_GEFORCE_RTX_3090"
	mh := &mockDeviceHandler{
		groups:  map[string]string{"0000:04:00.0": "114", "0000:85:00.0": "18"},
		drivers: map[string]string{"0000:04:00.0": vfioPCIDriver, "0000:85:00.0": vfioPCIDriver},
		vfioOK:  map[string]bool{"114": false, "18": false},
	}
	deviceplugins.SetHandler(mh)
	t.Cleanup(func() { deviceplugins.SetHandler(nil) })

	pd1 := &v1beta1.PCIDevice{
		ObjectMeta: v1.ObjectMeta{Name: "node1-000004000"},
		Status: v1beta1.PCIDeviceStatus{
			Address: "0000:04:00.0", NodeName: "node1", ResourceName: resName, IOMMUGroup: "114", KernelDriverInUse: "nouveau",
		},
	}
	pd2 := &v1beta1.PCIDevice{
		ObjectMeta: v1.ObjectMeta{Name: "node1-000085000"},
		Status: v1beta1.PCIDeviceStatus{
			Address: "0000:85:00.0", NodeName: "node1", ResourceName: resName, IOMMUGroup: "18", KernelDriverInUse: "nouveau",
		},
	}
	pdc1 := &v1beta1.PCIDeviceClaim{
		ObjectMeta: v1.ObjectMeta{Name: "node1-000004000"},
		Spec:       v1beta1.PCIDeviceClaimSpec{NodeName: "node1", Address: "0000:04:00.0"},
	}
	pdc2 := &v1beta1.PCIDeviceClaim{
		ObjectMeta: v1.ObjectMeta{Name: "node1-000085000"},
		Spec:       v1beta1.PCIDeviceClaimSpec{NodeName: "node1", Address: "0000:85:00.0"},
	}
	remotePDC := &v1beta1.PCIDeviceClaim{
		ObjectMeta: v1.ObjectMeta{Name: "node2-000004000"},
		Spec:       v1beta1.PCIDeviceClaimSpec{NodeName: "node2", Address: "0000:04:00.0"},
	}

	cs := fake.NewSimpleClientset(pd1, pd2, pdc1, pdc2)
	cache := &fakeClaimCache{}
	pdcCtl := &fakeClaimController{
		client: fakeclients.PCIDeviceClaimsClient(cs.DevicesV1beta1().PCIDeviceClaims),
		cache:  cache,
	}

	gate := config.NewInitialSyncGate()
	startCount := 0
	h := &Handler{
		ctx:                  context.Background(),
		pdcClient:            pdcCtl,
		pdClient:             fakeclients.PCIDevicesClient(cs.DevicesV1beta1().PCIDevices),
		nodeName:             "node1",
		syncGate:             gate,
		resourceLocks:        make(map[string]*sync.Mutex),
		devicePlugins:        make(map[string]*deviceplugins.PCIDevicePlugin),
		permitHostDeviceFn:   func(*v1beta1.PCIDevice) error { return nil },
		attemptEnableFn:      func(*v1beta1.PCIDevice, *v1beta1.PCIDeviceClaim) error { return nil },
		disablePassthroughFn: func(*v1beta1.PCIDevice) error { return nil },
		startPluginFn: func(dp *deviceplugins.PCIDevicePlugin) error {
			startCount++
			return nil
		},
	}

	// 1. Remote claim is ignored immediately without EnqueueAfter; local claim triggers EnqueueAfter(2s) while gate is closed.
	_, err := h.reconcilePCIDeviceClaims(remotePDC.Name, remotePDC)
	require.NoError(t, err)
	require.Empty(t, pdcCtl.enqueueAfters, "remote claim must NOT trigger EnqueueAfter")
	_, err = h.reconcilePCIDeviceClaims(pdc1.Name, pdc1)
	require.NoError(t, err)
	require.Empty(t, h.devicePlugins, "must not create plugin before InitialSyncGate opens")
	require.Equal(t, []enqueueAfterCall{{name: pdc1.Name, duration: 2 * time.Second}}, pdcCtl.enqueueAfters)

	// 2. Open gate: /dev/vfio/114 is not ready yet -> plugin MUST STILL be stored & started unconditionally,
	// reconcile returns error, input pdc1 is NOT mutated, and PassthroughEnabled is NOT persisted!
	gate.MarkReady()
	_, err = h.reconcilePCIDeviceClaims(pdc1.Name, pdc1)
	require.Error(t, err)
	require.False(t, pdc1.Status.PassthroughEnabled, "input informer object must never be mutated")
	require.Empty(t, pdcCtl.statusUpdates, "must not persist PassthroughEnabled=true before live VFIO is ready")
	require.Contains(t, h.devicePlugins, resName)
	require.Equal(t, 1, startCount, "plugin must start unconditionally even when PassthroughEnabled==false and !ready")

	// 3. Once /dev/vfio/114 becomes ready, reconcile succeeds and persists PassthroughEnabled=true.
	mh.mu.Lock()
	mh.vfioOK["114"] = true
	mh.mu.Unlock()
	_, err = h.reconcilePCIDeviceClaims(pdc1.Name, pdc1)
	require.NoError(t, err)
	require.False(t, pdc1.Status.PassthroughEnabled, "original input object stays unmutated")
	require.Len(t, pdcCtl.statusUpdates, 1)
	require.True(t, pdcCtl.statusUpdates[0].Status.PassthroughEnabled)
	require.Equal(t, 2, startCount, "else branch double-check starts plugin if !dp.Started()")

	// 4. Add second GPU while its /dev/vfio/18 is still unhealthy -> ActiveClaimCount()==2, GetCount()==1.
	_, err = h.reconcilePCIDeviceClaims(pdc2.Name, pdc2)
	require.Error(t, err)
	dp := h.devicePlugins[resName]
	require.Equal(t, 2, dp.ActiveClaimCount())
	require.Equal(t, 1, dp.GetCount())

	// 5. Remove first (healthy) claim -> second (unhealthy) claim keeps ActiveClaimCount()==1 so plugin stays alive!
	now := v1.Now()
	pdc1Del := pdc1.DeepCopy()
	pdc1Del.DeletionTimestamp = &now
	_, err = h.OnRemove(pdc1Del.Name, pdc1Del)
	require.NoError(t, err)
	require.Contains(t, h.devicePlugins, resName, "OnRemove must check ActiveClaimCount(), not healthy GetCount()")
	require.Equal(t, 1, dp.ActiveClaimCount())
	require.Equal(t, 0, dp.GetCount())

	// 6. Remove second claim -> ActiveClaimCount()==0 deletes and stops plugin cleanly without Sleep(5s).
	pdc2Del := pdc2.DeepCopy()
	pdc2Del.DeletionTimestamp = &now
	_, err = h.OnRemove(pdc2Del.Name, pdc2Del)
	require.NoError(t, err)
	require.NotContains(t, h.devicePlugins, resName)
}

func TestUnbindOrphanedPCIDevicesSkipsFailedAndRechecksUnderLock(t *testing.T) {
	failedPD := &v1beta1.PCIDevice{
		ObjectMeta: v1.ObjectMeta{Name: "node1-000001000", Labels: map[string]string{"nodename": "node1"}},
		Status:     v1beta1.PCIDeviceStatus{Address: "0000:01:00.0", NodeName: "node1", ResourceName: "r/a", KernelDriverInUse: vfioPCIDriver},
	}
	racedPD := &v1beta1.PCIDevice{
		ObjectMeta: v1.ObjectMeta{Name: "node1-000002000", Labels: map[string]string{"nodename": "node1"}},
		Status:     v1beta1.PCIDeviceStatus{Address: "0000:02:00.0", NodeName: "node1", ResourceName: "r/b", KernelDriverInUse: vfioPCIDriver},
	}
	realOrphanPD := &v1beta1.PCIDevice{
		ObjectMeta: v1.ObjectMeta{Name: "node1-000003000", Labels: map[string]string{"nodename": "node1"}},
		Status:     v1beta1.PCIDeviceStatus{Address: "0000:03:00.0", NodeName: "node1", ResourceName: "r/c", KernelDriverInUse: vfioPCIDriver},
	}
	remoteNodePD := &v1beta1.PCIDevice{
		ObjectMeta: v1.ObjectMeta{Name: "node2-000004000", Labels: map[string]string{"nodename": "node2"}},
		Status:     v1beta1.PCIDeviceStatus{Address: "0000:04:00.0", NodeName: "node2", ResourceName: "r/d", KernelDriverInUse: vfioPCIDriver},
	}
	cs := fake.NewSimpleClientset(failedPD, racedPD, realOrphanPD, remoteNodePD)
	cache := &fakeClaimCache{}
	listCalls := 0
	cache.onList = func() {
		listCalls++
		if listCalls == 2 {
			// Simulate claim appearing right before re-check under resLock for racedPD.
			cache.setClaims(&v1beta1.PCIDeviceClaim{
				ObjectMeta: v1.ObjectMeta{Name: "node1-000002000"},
				Spec:       v1beta1.PCIDeviceClaimSpec{NodeName: "node1", Address: "0000:02:00.0"},
			})
		}
	}
	pdcCtl := &fakeClaimController{cache: cache}

	var unbound []string
	h := &Handler{
		pdcClient:     pdcCtl,
		pdClient:      fakeclients.PCIDevicesClient(cs.DevicesV1beta1().PCIDevices),
		nodeName:      "node1",
		resourceLocks: make(map[string]*sync.Mutex),
		pciConfigCheckFn: func(_ context.Context, _ string, _ time.Duration) (bool, error) {
			return true, nil
		},
		unbindDriverFn: func(addr, driver string) error {
			unbound = append(unbound, addr+":"+driver)
			return errors.New("simulated unbind warning must not panic")
		},
	}

	h.UnbindOrphanedPCIDevices(context.Background(), map[string]bool{"0000:01:00.0": true})
	require.Equal(t, []string{"0000:03:00.0:vfio-pci"}, unbound)

	// Codex R2-P1-5: Canceled context prevents any unbind from executing (both pre-loop and in-lock).
	unbound = nil
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	h.UnbindOrphanedPCIDevices(canceledCtx, nil)
	require.Empty(t, unbound, "canceled ctx must abort orphan unbinding immediately")

	// Cancel ctx right during cache re-check under addrLock -> resLock -> must abort before unbind!
	ctxMid, cancelMid := context.WithCancel(context.Background())
	cache2 := &fakeClaimCache{}
	recheckCalls := 0
	cache2.onList = func() {
		recheckCalls++
		if recheckCalls == 2 {
			cancelMid()
		}
	}
	h.pdcClient = &fakeClaimController{cache: cache2}
	h.UnbindOrphanedPCIDevices(ctxMid, nil)
	require.Empty(t, unbound, "ctx canceled before unbind under lock must prevent unbind")

	// Codex R4-P2-2: Blocking pdClient.List honors ctx cancellation and sets bounded TimeoutSeconds [1..10].
	blockCh := make(chan struct{})
	t.Cleanup(func() { close(blockCh) })
	var gotTimeoutSec atomic.Int64
	listStarted := make(chan struct{}, 1)
	blockingPDClient := &blockingListPDClient{
		onList: func(opts v1.ListOptions) (*v1beta1.PCIDeviceList, error) {
			if opts.TimeoutSeconds != nil {
				gotTimeoutSec.Store(*opts.TimeoutSeconds)
			}
			select {
			case listStarted <- struct{}{}:
			default:
			}
			<-blockCh
			return &v1beta1.PCIDeviceList{}, nil
		},
	}
	hBlock := &Handler{
		pdcClient:     &fakeClaimController{cache: &fakeClaimCache{}},
		pdClient:      blockingPDClient,
		nodeName:      "node1",
		resourceLocks: make(map[string]*sync.Mutex),
	}
	ctxShort, cancelShort := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancelShort()
	unbindDone := make(chan struct{})
	go func() {
		defer close(unbindDone)
		hBlock.UnbindOrphanedPCIDevices(ctxShort, nil)
	}()
	select {
	case <-listStarted:
	case <-time.After(time.Second):
		t.Fatal("expected blocking List to start")
	}
	start := time.Now()
	cancelShort()
	select {
	case <-unbindDone:
	case <-time.After(time.Second):
		t.Fatal("UnbindOrphanedPCIDevices must return promptly when ctx is canceled during List")
	}
	require.Less(t, time.Since(start), time.Second)
	require.GreaterOrEqual(t, gotTimeoutSec.Load(), int64(1))
	require.LessOrEqual(t, gotTimeoutSec.Load(), int64(10))
}

type blockingListPDClient struct {
	v1beta1gen.PCIDeviceClient
	onList func(opts v1.ListOptions) (*v1beta1.PCIDeviceList, error)
}

func (b *blockingListPDClient) List(opts v1.ListOptions) (*v1beta1.PCIDeviceList, error) {
	return b.onList(opts)
}

func TestOnDeviceChangeCacheFirstAndIOMMUDriftDetection(t *testing.T) {
	const resName = "nvidia.com/GA102_GEFORCE_RTX_3090"
	mh := &mockDeviceHandler{
		groups:  map[string]string{"0000:04:00.0": "118"},
		drivers: map[string]string{"0000:04:00.0": vfioPCIDriver},
		vfioOK:  map[string]bool{"118": true},
	}
	deviceplugins.SetHandler(mh)
	t.Cleanup(func() { deviceplugins.SetHandler(nil) })

	pd := &v1beta1.PCIDevice{
		ObjectMeta: v1.ObjectMeta{Name: "node1-000004000", UID: types.UID("uid-1")},
		Status: v1beta1.PCIDeviceStatus{
			Address: "0000:04:00.0", NodeName: "node1", ResourceName: resName, IOMMUGroup: "118", KernelDriverInUse: vfioPCIDriver,
		},
	}
	// Note: pd.Kind/APIVersion intentionally empty and pdc has NO nodename label (matches informer cache reality).
	pdc := &v1beta1.PCIDeviceClaim{
		ObjectMeta: v1.ObjectMeta{
			Name: "node1-000004000",
			OwnerReferences: []v1.OwnerReference{
				{Kind: "PCIDevice", Name: pd.Name, UID: pd.UID},
			},
		},
		Spec: v1beta1.PCIDeviceClaimSpec{NodeName: "node1", Address: "0000:04:00.0"},
	}

	dp, ready, err := deviceplugins.Create(context.Background(), resName, pd, pdc)
	require.NoError(t, err)
	require.True(t, ready)

	cache := &fakeClaimCache{claims: []*v1beta1.PCIDeviceClaim{pdc}}
	h := &Handler{
		pdcClient:     &fakeClaimController{cache: cache},
		nodeName:      "node1",
		devicePlugins: map[string]*deviceplugins.PCIDevicePlugin{resName: dp},
	}

	// 1. Different node -> ignored.
	otherNode := pd.DeepCopy()
	otherNode.Status.NodeName = "node2"
	keys, err := h.OnDeviceChange("", "", otherNode)
	require.NoError(t, err)
	require.Empty(t, keys)

	// 2. Unclaimed device -> early exit nil without lock contention.
	unclaimed := &v1beta1.PCIDevice{
		ObjectMeta: v1.ObjectMeta{Name: "node1-000099000"},
		Status:     v1beta1.PCIDeviceStatus{Address: "0000:99:00.0", NodeName: "node1", ResourceName: "other/dev"},
	}
	keys, err = h.OnDeviceChange("", "", unclaimed)
	require.NoError(t, err)
	require.Empty(t, keys)

	// 3. Matching claim, vfio-pci, claimed, IOMMU group matches (118 == 118) -> no requeue needed.
	keys, err = h.OnDeviceChange("", "", pd)
	require.NoError(t, err)
	require.Empty(t, keys)

	// 4. IOMMU group drifted (114 != cached 118) while still vfio-pci -> MUST enqueue matching claim!
	drifted := pd.DeepCopy()
	drifted.Status.IOMMUGroup = "114"
	keys, err = h.OnDeviceChange("", "", drifted)
	require.NoError(t, err)
	require.Len(t, keys, 1)
	require.Equal(t, pdc.Name, keys[0].Name)

	// 5. Driver drifted away from vfio-pci (e.g. after reboot) -> MUST enqueue matching claim!
	rebound := pd.DeepCopy()
	rebound.Status.KernelDriverInUse = "nouveau"
	keys, err = h.OnDeviceChange("", "", rebound)
	require.NoError(t, err)
	require.Len(t, keys, 1)
	require.Equal(t, pdc.Name, keys[0].Name)
}

func TestResourceNameChangeMigrationAndIdentityMismatchRejection(t *testing.T) {
	const oldRes = "nvidia.com/2C02"
	const newRes = "nvidia.com/GB203_GEFORCE_RTX_5080"
	mh := &mockDeviceHandler{
		groups:  map[string]string{"0000:04:00.0": "114"},
		drivers: map[string]string{"0000:04:00.0": vfioPCIDriver},
		vfioOK:  map[string]bool{"114": true},
	}
	deviceplugins.SetHandler(mh)
	t.Cleanup(func() { deviceplugins.SetHandler(nil) })

	pd := &v1beta1.PCIDevice{
		ObjectMeta: v1.ObjectMeta{Name: "node1-000004000"},
		Status: v1beta1.PCIDeviceStatus{
			Address: "0000:04:00.0", NodeName: "node1", ResourceName: oldRes, IOMMUGroup: "114", KernelDriverInUse: vfioPCIDriver,
		},
	}
	pdc := &v1beta1.PCIDeviceClaim{
		ObjectMeta: v1.ObjectMeta{Name: "node1-000004000"},
		Spec:       v1beta1.PCIDeviceClaimSpec{NodeName: "node1", Address: "0000:04:00.0"},
	}

	cs := fake.NewSimpleClientset(pd, pdc)
	pdcCtl := &fakeClaimController{
		client: fakeclients.PCIDeviceClaimsClient(cs.DevicesV1beta1().PCIDeviceClaims),
		cache:  &fakeClaimCache{},
	}
	gate := config.NewInitialSyncGate()
	gate.MarkReady()

	var bindCalls atomic.Int64
	var unbindCalls atomic.Int64
	h := &Handler{
		ctx:                  context.Background(),
		pdcClient:            pdcCtl,
		pdClient:             fakeclients.PCIDevicesClient(cs.DevicesV1beta1().PCIDevices),
		nodeName:             "node1",
		syncGate:             gate,
		resourceLocks:        make(map[string]*sync.Mutex),
		devicePlugins:        make(map[string]*deviceplugins.PCIDevicePlugin),
		addrToResource:       make(map[string]string),
		permitHostDeviceFn:   func(*v1beta1.PCIDevice) error { return nil },
		attemptEnableFn:      func(*v1beta1.PCIDevice, *v1beta1.PCIDeviceClaim) error { bindCalls.Add(1); return nil },
		disablePassthroughFn: func(*v1beta1.PCIDevice) error { unbindCalls.Add(1); return nil },
		startPluginFn:        func(*deviceplugins.PCIDevicePlugin) error { return nil },
	}

	// 1. Register under oldRes.
	_, err := h.reconcilePCIDeviceClaims(pdc.Name, pdc)
	require.NoError(t, err)
	require.Contains(t, h.devicePlugins, oldRes)
	require.Equal(t, oldRes, h.addrToResource["0000:04:00.0"])

	// 2. Rename PCIDevice.Status.ResourceName -> newRes: old plugin must be removed & stopped, device migrated to newRes.
	pdRenamed := pd.DeepCopy()
	pdRenamed.Status.ResourceName = newRes
	_, err = cs.DevicesV1beta1().PCIDevices().Update(context.Background(), pdRenamed, v1.UpdateOptions{})
	require.NoError(t, err)

	_, err = h.reconcilePCIDeviceClaims(pdc.Name, pdc)
	require.NoError(t, err)
	require.NotContains(t, h.devicePlugins, oldRes, "old plugin must be stopped and removed when ActiveClaimCount hits 0")
	require.Contains(t, h.devicePlugins, newRes)
	require.Equal(t, newRes, h.addrToResource["0000:04:00.0"])
	require.Equal(t, 1, h.devicePlugins[newRes].ActiveClaimCount())

	// 3. Identity mismatches (Address, NodeName, empty Status, or OwnerReference UID conflict) rejected BEFORE bind/unbind.
	prevBind, prevUnbind := bindCalls.Load(), unbindCalls.Load()
	badAddrClaim := pdc.DeepCopy()
	badAddrClaim.OwnerReferences = []v1.OwnerReference{{Kind: "PCIDevice", Name: pd.Name}}
	badAddrClaim.Spec.Address = "0000:99:00.0"
	_, err = h.reconcilePCIDeviceClaims(badAddrClaim.Name, badAddrClaim)
	require.Error(t, err)
	require.Equal(t, prevBind, bindCalls.Load(), "mismatched address must fail before host bind")

	now := v1.Now()
	badAddrDel := badAddrClaim.DeepCopy()
	badAddrDel.DeletionTimestamp = &now
	_, err = h.OnRemove(badAddrDel.Name, badAddrDel)
	require.Error(t, err)
	require.Equal(t, prevUnbind, unbindCalls.Load(), "mismatched address must fail before host unbind")

	pdWrongNode := pdRenamed.DeepCopy()
	pdWrongNode.Name = "wrong-node-pd"
	pdWrongNode.Status.NodeName = "node2"
	_, err = cs.DevicesV1beta1().PCIDevices().Create(context.Background(), pdWrongNode, v1.CreateOptions{})
	require.NoError(t, err)
	badNodeClaim := pdc.DeepCopy()
	badNodeClaim.OwnerReferences = []v1.OwnerReference{{Kind: "PCIDevice", Name: pdWrongNode.Name}}
	_, err = h.reconcilePCIDeviceClaims(badNodeClaim.Name, badNodeClaim)
	require.Error(t, err)
	require.Equal(t, prevBind, bindCalls.Load(), "mismatched node must fail before host bind")

	// Empty pd.Status.NodeName or pd.Status.Address rejected fail closed (Codex R2-P2-2).
	pdEmptyStatus := &v1beta1.PCIDevice{ObjectMeta: v1.ObjectMeta{Name: "empty-status-pd"}}
	_, err = cs.DevicesV1beta1().PCIDevices().Create(context.Background(), pdEmptyStatus, v1.CreateOptions{})
	require.NoError(t, err)
	emptyStatusClaim := pdc.DeepCopy()
	emptyStatusClaim.OwnerReferences = []v1.OwnerReference{{Kind: "PCIDevice", Name: pdEmptyStatus.Name}}
	_, err = h.reconcilePCIDeviceClaims(emptyStatusClaim.Name, emptyStatusClaim)
	require.Error(t, err)
	require.Equal(t, prevBind, bindCalls.Load(), "empty PCIDevice status must fail closed")

	// OwnerReference UID mismatch rejected fail closed (Codex R2-P2-2).
	badUIDClaim := pdc.DeepCopy()
	badUIDClaim.OwnerReferences = []v1.OwnerReference{{Kind: "PCIDevice", Name: pdRenamed.Name, UID: types.UID("stale-uid")}}
	_, err = h.reconcilePCIDeviceClaims(badUIDClaim.Name, badUIDClaim)
	require.Error(t, err)
	require.Equal(t, prevBind, bindCalls.Load(), "mismatched OwnerReference UID must fail closed")

	// 4. Codex R3-P2-2: Stale deleting Claim with mismatched OwnerReference UID skips host disablePassthrough
	// and returns (pdc, nil) so Wrangler removes its finalizer cleanly.
	// (a) When another active Claim holds the same address, active plugin must remain untouched!
	pdRecreated := pdRenamed.DeepCopy()
	pdRecreated.UID = types.UID("new-recreated-uid")
	_, err = cs.DevicesV1beta1().PCIDevices().Update(context.Background(), pdRecreated, v1.UpdateOptions{})
	require.NoError(t, err)

	activeReplacement := &v1beta1.PCIDeviceClaim{
		ObjectMeta: v1.ObjectMeta{Name: "active-replacement-claim"},
		Spec:       v1beta1.PCIDeviceClaimSpec{NodeName: "node1", Address: "0000:04:00.0"},
	}
	pdcCtl.cache.setClaims(activeReplacement)
	staleDelClaim := &v1beta1.PCIDeviceClaim{
		ObjectMeta: v1.ObjectMeta{
			Name:              "stale-old-claim",
			DeletionTimestamp: &now,
			OwnerReferences:   []v1.OwnerReference{{Kind: "PCIDevice", Name: pdRecreated.Name, UID: types.UID("old-deleted-uid")}},
		},
		Spec: v1beta1.PCIDeviceClaimSpec{NodeName: "node1", Address: "0000:04:00.0"},
	}
	unbindBeforeStale := unbindCalls.Load()
	_, err = h.OnRemove(staleDelClaim.Name, staleDelClaim)
	require.NoError(t, err, "stale deleting claim must return nil so finalizer is removed")
	require.Equal(t, unbindBeforeStale, unbindCalls.Load(), "stale deleting claim must NOT unbind recreated host device")
	require.Contains(t, h.devicePlugins, newRes, "active replacement claim must keep plugin alive")

	// (b) When NO other active Claim holds the address, stale deleting claim still skips host unbind,
	// cleans up the residual plugin, and returns nil.
	pdcCtl.cache.setClaims(staleDelClaim)
	_, err = h.OnRemove(staleDelClaim.Name, staleDelClaim)
	require.NoError(t, err)
	require.Equal(t, unbindBeforeStale, unbindCalls.Load(), "stale deleting claim must NOT call disablePassthrough")
	require.NotContains(t, h.devicePlugins, newRes, "residual plugin cleaned up when no other active claim holds address")
	require.NotContains(t, h.addrToResource, "0000:04:00.0")

	// (c) Codex R4-P2-1: PCIDevice recreated while OnRemove waits on addrLock -> re-verification under
	// addrLock catches errStaleOwnerUID, skips disablePassthrough, cleans stale plugin, and returns nil.
	_, err = h.reconcilePCIDeviceClaims(pdc.Name, pdc)
	require.NoError(t, err)
	require.Contains(t, h.devicePlugins, newRes)
	contendedClaim := pdc.DeepCopy()
	contendedClaim.DeletionTimestamp = &now
	contendedClaim.OwnerReferences = []v1.OwnerReference{{Kind: "PCIDevice", Name: pdRecreated.Name, UID: pdRecreated.UID}}
	pdcCtl.cache.setClaims(contendedClaim)

	addrMu := h.getAddrLock("0000:04:00.0")
	addrMu.Lock()
	removeDone := make(chan error, 1)
	go func() {
		_, rErr := h.OnRemove(contendedClaim.Name, contendedClaim)
		removeDone <- rErr
	}()
	// Wait briefly so OnRemove passes initial pre-lock check and blocks on addrLock, then recreate PCIDevice with a new UID.
	time.Sleep(25 * time.Millisecond)
	pdRecreatedAgain := pdRecreated.DeepCopy()
	pdRecreatedAgain.UID = types.UID("recreated-during-lock-wait-uid")
	_, err = cs.DevicesV1beta1().PCIDevices().Update(context.Background(), pdRecreatedAgain, v1.UpdateOptions{})
	require.NoError(t, err)
	unbindBeforeLockWait := unbindCalls.Load()
	addrMu.Unlock()

	require.NoError(t, <-removeDone, "OnRemove must return nil after detecting stale owner UID under addrLock")
	require.Equal(t, unbindBeforeLockWait, unbindCalls.Load(), "OnRemove must NOT call disablePassthrough when PCIDevice was recreated while waiting for addrLock")
	require.NotContains(t, h.devicePlugins, newRes)
	require.NotContains(t, h.addrToResource, "0000:04:00.0")

	// 5. Normal re-register + OnRemove removes plugin and cleans addrToResource.
	_, err = h.reconcilePCIDeviceClaims(pdc.Name, pdc)
	require.NoError(t, err)
	pdcDel := pdc.DeepCopy()
	pdcDel.DeletionTimestamp = &now
	_, err = h.OnRemove(pdcDel.Name, pdcDel)
	require.NoError(t, err)
	require.NotContains(t, h.devicePlugins, newRes)
	require.NotContains(t, h.addrToResource, "0000:04:00.0")

	// 6. Codex R2-P2-1: Concurrent reconcile + OnRemove on same address serializes cleanly under addrLock -> resLocks.
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 20; i++ {
			_, _ = h.reconcilePCIDeviceClaims(pdc.Name, pdc)
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 20; i++ {
			_, _ = h.OnRemove(pdcDel.Name, pdcDel)
		}
	}()
	wg.Wait()
}

func TestFallenOffBusDeviceSkipsHostUnbindAndRefusesEnable(t *testing.T) {
	resName := "nvidia.com/GA102_GEFORCE_RTX_3090"
	deadOrphanPD := &v1beta1.PCIDevice{
		ObjectMeta: v1.ObjectMeta{Name: "node1-000004000", Labels: map[string]string{"nodename": "node1"}, UID: types.UID("dead-uid")},
		Status:     v1beta1.PCIDeviceStatus{Address: "0000:04:00.0", NodeName: "node1", ResourceName: resName, KernelDriverInUse: vfioPCIDriver, IOMMUGroup: "118"},
	}
	healthyOrphanPD := &v1beta1.PCIDevice{
		ObjectMeta: v1.ObjectMeta{Name: "node1-000005000", Labels: map[string]string{"nodename": "node1"}, UID: types.UID("healthy-uid")},
		Status:     v1beta1.PCIDeviceStatus{Address: "0000:05:00.0", NodeName: "node1", ResourceName: resName, KernelDriverInUse: vfioPCIDriver, IOMMUGroup: "119"},
	}
	cs := fake.NewSimpleClientset(deadOrphanPD, healthyOrphanPD)
	pdcCtl := &fakeClaimController{cache: &fakeClaimCache{}}

	var unbound []string
	var configDelayLog []time.Duration
	h := &Handler{
		ctx:           context.Background(),
		pdcClient:     pdcCtl,
		pdClient:      fakeclients.PCIDevicesClient(cs.DevicesV1beta1().PCIDevices),
		nodeName:      "node1",
		devicePlugins: make(map[string]*deviceplugins.PCIDevicePlugin),
		resourceLocks: make(map[string]*sync.Mutex),
		isBoundToDriverFn: func(_, _ string) bool {
			return false
		},
		pciConfigCheckFn: func(_ context.Context, addr string, retryDelay time.Duration) (bool, error) {
			if addr == "0000:05:00.0" {
				configDelayLog = append(configDelayLog, retryDelay)
			}
			if addr == "0000:04:00.0" {
				return false, nil // 0xffff fallen off PCIe bus
			}
			return true, nil
		},
		unbindDriverFn: func(addr, driver string) error {
			unbound = append(unbound, addr+":"+driver)
			return nil
		},
	}

	// 1. UnbindOrphanedPCIDevices skips dead 0xffff orphan and still unbinds healthy orphan,
	// checking debounced outside lock and zero-sleep inside lock immediately before unbind.
	h.UnbindOrphanedPCIDevices(context.Background(), nil)
	require.Equal(t, []string{"0000:05:00.0:vfio-pci"}, unbound, "dead 0xffff orphan must NOT be unbound from vfio-pci")
	require.Equal(t, []time.Duration{deviceplugins.DefaultPCIConfigRetryDelay, 0}, configDelayLog, "must run debounced check outside lock and zero-sleep re-check under lock")

	// 2. Codex P1-4 / R2 P2-3 TOCTOU under real addrLock contention: hold addrLock while outside-lock
	// debounced check passes, verify goroutine blocks on addrLock before in-lock zero-sleep check,
	// flip device to 0xffff, unlock addrLock, and verify in-lock check catches it and skips unbind!
	unbound = nil
	outsideDone := make(chan struct{}, 1)
	inLockCalled := make(chan struct{}, 1)
	var deviceDead atomic.Bool
	h.pciConfigCheckFn = func(_ context.Context, addr string, retryDelay time.Duration) (bool, error) {
		if addr != "0000:05:00.0" {
			return false, nil
		}
		if retryDelay > 0 {
			select {
			case outsideDone <- struct{}{}:
			default:
			}
			return !deviceDead.Load(), nil
		}
		select {
		case inLockCalled <- struct{}{}:
		default:
		}
		return !deviceDead.Load(), nil
	}
	addrMu := h.getAddrLock("0000:05:00.0")
	addrMu.Lock()
	orphanDone := make(chan struct{})
	go func() {
		defer close(orphanDone)
		h.UnbindOrphanedPCIDevices(context.Background(), nil)
	}()
	select {
	case <-outsideDone:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for outside-lock debounced PCI config check")
	}
	// While addrMu is held, the in-lock zero-sleep check must NOT execute.
	select {
	case <-inLockCalled:
		t.Fatal("in-lock PCI config check executed before acquiring addrLock")
	case <-time.After(30 * time.Millisecond):
	}
	deviceDead.Store(true)
	addrMu.Unlock()
	<-orphanDone
	select {
	case <-inLockCalled:
	default:
		t.Fatal("expected in-lock PCI config re-check after acquiring addrLock")
	}
	require.Empty(t, unbound, "device that fell off bus while waiting on addrLock must NOT be unbound")

	// 3. disablePassthrough full error matrix: permanent dead/gone/short-read errors skip cleanly (nil);
	// unconfirmed zero-sleep 0xffff (possible FLR during lock wait), cancel, and EACCES return errors to requeue.
	cases := []struct {
		name      string
		ok        bool
		err       error
		wantError bool
	}{
		{name: "unconfirmed_zero_sleep_0xffff_requeues", ok: false, err: nil, wantError: true},
		{name: "enoent", ok: false, err: os.ErrNotExist, wantError: false},
		{name: "enodev", ok: false, err: syscall.ENODEV, wantError: false},
		{name: "eio", ok: false, err: syscall.EIO, wantError: false},
		{name: "eof", ok: false, err: io.EOF, wantError: false},
		{name: "unexpected_eof", ok: false, err: io.ErrUnexpectedEOF, wantError: false},
		{name: "ctx_canceled", ok: false, err: context.Canceled, wantError: true},
		{name: "ctx_deadline", ok: false, err: context.DeadlineExceeded, wantError: true},
		{name: "eacces", ok: false, err: syscall.EACCES, wantError: true},
	}
	for _, tc := range cases {
		t.Run("disablePassthrough_"+tc.name, func(t *testing.T) {
			h.pciConfigCheckFn = func(_ context.Context, _ string, _ time.Duration) (bool, error) {
				return tc.ok, tc.err
			}
			err := h.disablePassthrough(deadOrphanPD)
			if tc.wantError {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
		})
	}

	// 4. End-to-end OnRemove on a dead 0xffff card (using real disablePassthrough, no disablePassthroughFn mock):
	// skips host unbind cleanly, removes device from plugin, stops empty plugin, and releases finalizer!
	mh := &mockDeviceHandler{
		groups:  map[string]string{"0000:04:00.0": "118"},
		drivers: map[string]string{"0000:04:00.0": vfioPCIDriver},
		vfioOK:  map[string]bool{"118": true},
	}
	deviceplugins.SetHandler(mh)
	t.Cleanup(func() { deviceplugins.SetHandler(nil) })

	dp, _, err := deviceplugins.Create(context.Background(), resName, deadOrphanPD, &v1beta1.PCIDeviceClaim{
		Spec: v1beta1.PCIDeviceClaimSpec{Address: "0000:04:00.0"},
	})
	require.NoError(t, err)
	h.devicePlugins[resName] = dp
	h.addrToResource = map[string]string{"0000:04:00.0": resName}
	h.pciConfigCheckFn = func(_ context.Context, _ string, _ time.Duration) (bool, error) {
		return false, nil
	}
	now := v1.Now()
	delClaim := &v1beta1.PCIDeviceClaim{
		ObjectMeta: v1.ObjectMeta{
			Name:              "node1-000004000",
			DeletionTimestamp: &now,
			OwnerReferences:   []v1.OwnerReference{{Kind: "PCIDevice", Name: deadOrphanPD.Name, UID: deadOrphanPD.UID}},
		},
		Spec: v1beta1.PCIDeviceClaimSpec{NodeName: "node1", Address: "0000:04:00.0"},
	}
	pdcCtl.cache.setClaims(delClaim)
	// 4a. Codex R3 P2-2: Outer debounced check succeeds (healthy), then transient FLR 0xffff occurs
	// during lock wait (inner zero-sleep check) -> OnRemove MUST return error to requeue WITHOUT
	// removing plugin or releasing Claim finalizer!
	h.pciConfigCheckFn = func(_ context.Context, _ string, retryDelay time.Duration) (bool, error) {
		return retryDelay > 0, nil
	}
	_, err = h.OnRemove(delClaim.Name, delClaim)
	require.Error(t, err, "OnRemove must requeue when inner zero-sleep check sees unconfirmed 0xffff after healthy outer check")
	require.Contains(t, err.Error(), "requeuing for debounced confirmation")
	require.Contains(t, h.devicePlugins, resName, "plugin must remain intact on requeue")

	// 4b. When outer debounced check confirms dead 0xffff -> OnRemove skips host unbind cleanly,
	// removes device from plugin, stops empty plugin, and releases finalizer!
	h.pciConfigCheckFn = func(_ context.Context, _ string, _ time.Duration) (bool, error) {
		return false, nil
	}
	_, err = h.OnRemove(delClaim.Name, delClaim)
	require.NoError(t, err, "OnRemove on confirmed dead 0xffff card must return nil so Claim finalizer is released")
	require.NotContains(t, h.devicePlugins, resName, "OnRemove must remove and stop empty plugin")
	require.NotContains(t, h.addrToResource, "0000:04:00.0")
	require.Equal(t, 0, dp.ActiveClaimCount())

	// 5. attemptToEnablePassthrough refuses to touch sysfs when card is 0xffff and not bound to vfio-pci
	// (host-independent via isBoundToDriverFn).
	pdc := &v1beta1.PCIDeviceClaim{
		ObjectMeta: v1.ObjectMeta{Name: "node1-000004000"},
		Spec:       v1beta1.PCIDeviceClaimSpec{NodeName: "node1", Address: "0000:04:00.0"},
	}
	err = h.attemptToEnablePassthrough(deadOrphanPD, pdc)
	require.Error(t, err)
	require.Contains(t, err.Error(), "fallen off PCIe bus")
}
