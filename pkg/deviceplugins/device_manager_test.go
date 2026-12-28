package deviceplugins

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/fsnotify/fsnotify"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	pluginapi "k8s.io/kubelet/pkg/apis/deviceplugin/v1beta1"

	"github.com/harvester/pcidevices/pkg/apis/devices.harvesterhci.io/v1beta1"
)

type fakeDeviceHandler struct {
	mu          sync.RWMutex
	groups      map[string]string
	drivers     map[string]string
	numaNodes   map[string]int
	charDevices map[string]bool
	groupErr    map[string]error
	driverErr   map[string]error
	configDead  map[string]bool
	configErr   map[string]error
	configHook  func(addr string) (bool, error, bool)
	probeHook   func(addr string)
}

func newFakeDeviceHandler() *fakeDeviceHandler {
	return &fakeDeviceHandler{
		groups:      make(map[string]string),
		drivers:     make(map[string]string),
		numaNodes:   make(map[string]int),
		charDevices: make(map[string]bool),
		groupErr:    make(map[string]error),
		driverErr:   make(map[string]error),
		configDead:  make(map[string]bool),
		configErr:   make(map[string]error),
	}
}

func (f *fakeDeviceHandler) setDevice(root, addr, group, driver string, numa int, vfioReady bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if group == "" {
		delete(f.groups, addr)
	} else {
		f.groups[addr] = group
	}
	if driver == "" {
		delete(f.drivers, addr)
	} else {
		f.drivers[addr] = driver
	}
	f.numaNodes[addr] = numa
	f.charDevices[filepath.Join(root, vfioMount)] = vfioReady
	if group != "" {
		f.charDevices[filepath.Join(root, vfioDevicePath, group)] = vfioReady
	}
}

func (f *fakeDeviceHandler) setCharDevice(path string, exists bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.charDevices[path] = exists
}

func (f *fakeDeviceHandler) setConfigDead(addr string, dead bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if dead {
		f.configDead[addr] = true
	} else {
		delete(f.configDead, addr)
	}
}

func (f *fakeDeviceHandler) CheckPCIConfigHealthy(_ string, pciAddress string) (bool, error) {
	f.mu.RLock()
	hook := f.configHook
	dead := f.configDead[pciAddress]
	err := f.configErr[pciAddress]
	f.mu.RUnlock()
	if hook != nil {
		if ok, herr, handled := hook(pciAddress); handled {
			return ok, herr
		}
	}
	if err != nil {
		return false, err
	}
	return !dead, nil
}

func (f *fakeDeviceHandler) GetDeviceIOMMUGroup(_ string, pciAddress string) (string, error) {
	f.mu.RLock()
	grp := f.groups[pciAddress]
	err := f.groupErr[pciAddress]
	hook := f.probeHook
	f.mu.RUnlock()
	if hook != nil {
		hook(pciAddress)
	}
	if err != nil {
		return "", err
	}
	return grp, nil
}

func (f *fakeDeviceHandler) GetDeviceDriver(_ string, pciAddress string) (string, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	if err := f.driverErr[pciAddress]; err != nil {
		return "", err
	}
	return f.drivers[pciAddress], nil
}

func (f *fakeDeviceHandler) GetDeviceNumaNode(_ string, pciAddress string) int {
	f.mu.RLock()
	defer f.mu.RUnlock()
	if n, ok := f.numaNodes[pciAddress]; ok {
		return n
	}
	return -1
}

func (f *fakeDeviceHandler) GetDevicePCIID(_ string, _ string) (string, error) {
	return "10de:2204", nil
}

func (f *fakeDeviceHandler) CharDeviceExists(p string) bool {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.charDevices[p]
}

type fakeKubeletRegistrationServer struct {
	mu       sync.Mutex
	requests []*pluginapi.RegisterRequest
	regCh    chan *pluginapi.RegisterRequest
	failN    int32
}

func (s *fakeKubeletRegistrationServer) Register(
	_ context.Context,
	req *pluginapi.RegisterRequest,
) (*pluginapi.Empty, error) {
	if atomic.AddInt32(&s.failN, -1) >= 0 {
		return nil, errors.New("simulated kubelet registration failure")
	}
	s.mu.Lock()
	s.requests = append(s.requests, req)
	s.mu.Unlock()
	select {
	case s.regCh <- req:
	default:
	}
	return &pluginapi.Empty{}, nil
}

func startFakeKubelet(t *testing.T, dir string, failN int32) (string, *fakeKubeletRegistrationServer) {
	t.Helper()
	sockPath := filepath.Join(dir, "kubelet.sock")
	lis, err := net.Listen("unix", sockPath)
	require.NoError(t, err)
	srv := grpc.NewServer()
	regSrv := &fakeKubeletRegistrationServer{
		regCh: make(chan *pluginapi.RegisterRequest, 16),
		failN: failN,
	}
	pluginapi.RegisterRegistrationServer(srv, regSrv)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(func() {
		srv.Stop()
		_ = os.Remove(sockPath)
	})
	return sockPath, regSrv
}

func TestResolveDefaultDeviceRootAndCharDeviceCheck(t *testing.T) {
	tmp := t.TempDir()
	fallback := "/proc/1/root/"

	// Missing preferred/dev falls back.
	require.Equal(t, fallback, resolveDefaultDeviceRootWithCheck(filepath.Join(tmp, "missing"), fallback))

	// Existing preferred/dev file (not dir) falls back.
	fileRoot := filepath.Join(tmp, "file-root")
	require.NoError(t, os.MkdirAll(fileRoot, 0755))
	require.NoError(t, os.WriteFile(filepath.Join(fileRoot, "dev"), []byte("x"), 0644))
	require.Equal(t, fallback, resolveDefaultDeviceRootWithCheck(fileRoot, fallback))

	// Existing preferred/dev directory selects preferred root.
	dirRoot := filepath.Join(tmp, "host-proc-1-root")
	require.NoError(t, os.MkdirAll(filepath.Join(dirRoot, "dev"), 0755))
	require.Equal(t, dirRoot, resolveDefaultDeviceRootWithCheck(dirRoot, fallback))

	// CharDeviceExists rejects regular files and directories, accepts real /dev/null if present.
	u := &DeviceUtilsHandler{}
	require.False(t, u.CharDeviceExists(filepath.Join(fileRoot, "dev")))
	require.False(t, u.CharDeviceExists(filepath.Join(dirRoot, "dev")))
	require.False(t, u.CharDeviceExists(filepath.Join(tmp, "nope")))
	if fi, err := os.Stat("/dev/null"); err == nil && fi.Mode()&os.ModeCharDevice != 0 {
		require.True(t, u.CharDeviceExists("/dev/null"))
	}
}

func TestCreateAddRemoveLiveVFIOAndUnhealthyRetention(t *testing.T) {
	const resName = "nvidia.com/GA102_GEFORCE_RTX_3090"
	root := resolveDefaultDeviceRoot()
	fh := newFakeDeviceHandler()
	SetHandler(fh)
	t.Cleanup(func() { SetHandler(nil) })

	pd1 := &v1beta1.PCIDevice{Status: v1beta1.PCIDeviceStatus{
		Address: "0000:04:00.0", ResourceName: resName, IOMMUGroup: "118", KernelDriverInUse: "vfio-pci",
	}}
	pdc1 := &v1beta1.PCIDeviceClaim{Spec: v1beta1.PCIDeviceClaimSpec{Address: "0000:04:00.0"}}

	// 1. Missing live iommu_group -> Create returns (nil, false, err).
	dp, ready, err := Create(context.Background(), resName, pd1, pdc1)
	require.Error(t, err)
	require.Nil(t, dp)
	require.False(t, ready)

	// 2. Live iommu_group=114 exists, but /dev/vfio/114 not ready -> Create returns non-nil Unhealthy dp, ready=false.
	fh.setDevice(root, "0000:04:00.0", "114", "vfio-pci", 0, false)
	dp, ready, err = Create(context.Background(), resName, pd1, pdc1)
	require.NoError(t, err)
	require.NotNil(t, dp)
	require.False(t, ready)
	require.Equal(t, 1, dp.ActiveClaimCount())
	require.Equal(t, 0, dp.GetCount())
	grp, claimed := dp.GetCachedIOMMUGroup("0000:04:00.0")
	require.True(t, claimed)
	require.Equal(t, "114", grp, "live sysfs group 114 must override stale CRD group 118")

	// 3. Once /dev/vfio/114 appears, AddDevice transitions existing device to Healthy without no-op.
	fh.setDevice(root, "0000:04:00.0", "114", "vfio-pci", 0, true)
	ready, err = dp.AddDevice(pd1, pdc1)
	require.NoError(t, err)
	require.True(t, ready)
	require.Equal(t, 1, dp.ActiveClaimCount())
	require.Equal(t, 1, dp.GetCount())

	// 4. Add second GPU (unhealthy); remove first GPU -> ActiveClaimCount stays 1 (must NOT stop plugin!).
	pd2 := &v1beta1.PCIDevice{Status: v1beta1.PCIDeviceStatus{
		Address: "0000:85:00.0", ResourceName: resName, IOMMUGroup: "18", KernelDriverInUse: "vfio-pci",
	}}
	pdc2 := &v1beta1.PCIDeviceClaim{Spec: v1beta1.PCIDeviceClaimSpec{Address: "0000:85:00.0"}}
	fh.setDevice(root, "0000:85:00.0", "18", "vfio-pci", 1, false)
	ready, err = dp.AddDevice(pd2, pdc2)
	require.NoError(t, err)
	require.False(t, ready)
	require.Equal(t, 2, dp.ActiveClaimCount())
	require.Equal(t, 1, dp.GetCount())

	require.NoError(t, dp.RemoveDevice(pd1, pdc1))
	require.Equal(t, 1, dp.ActiveClaimCount(), "unhealthy second GPU still claimed")
	require.Equal(t, 0, dp.GetCount())

	// Periodic reconcile must NOT resurrect unclaimed pd1 even though its VFIO node still exists.
	dp.reconcileDeviceHealth(context.Background())
	_, c1 := dp.GetCachedIOMMUGroup("0000:04:00.0")
	require.False(t, c1)
	require.Equal(t, 0, dp.GetCount())

	// When pd2 becomes ready, reconcileDeviceHealth marks it Healthy.
	fh.setDevice(root, "0000:85:00.0", "18", "vfio-pci", 1, true)
	dp.reconcileDeviceHealth(context.Background())
	require.Equal(t, 1, dp.GetCount())

	// Removing second GPU drops ActiveClaimCount to 0.
	require.NoError(t, dp.RemoveDevice(pd2, pdc2))
	require.Equal(t, 0, dp.ActiveClaimCount())
	require.Equal(t, 0, dp.GetCount())
}

func TestAllocateLiveProbeSelfHealDedupAndContract(t *testing.T) {
	const resName = "nvidia.com/GA102_GEFORCE_RTX_3090"
	hostRoot := "/host/proc/1/root"
	fh := newFakeDeviceHandler()
	dp := newPCIDevicePluginWithHandler(context.Background(), []*PCIDevice{
		{pciID: "0000:04:00.0", pciAddress: "0000:04:00.0", iommuGroup: "118", driver: "vfio-pci", numaNode: 0},
		{pciID: "0000:04:00.1", pciAddress: "0000:04:00.1", iommuGroup: "118", driver: "vfio-pci", numaNode: 0},
		{pciID: "0000:85:00.0", pciAddress: "0000:85:00.0", iommuGroup: "99", driver: "vfio-pci", numaNode: 1},
	}, resName, fh)
	dp.deviceRoot = hostRoot

	// Live sysfs drifted to group 114 for 04:00.0/.1 and 18 for 85:00.0.
	fh.setDevice(hostRoot, "0000:04:00.0", "114", "vfio-pci", 0, true)
	fh.setDevice(hostRoot, "0000:04:00.1", "114", "vfio-pci", 0, true)
	fh.setDevice(hostRoot, "0000:85:00.0", "18", "vfio-pci", 1, true)

	// 1. Multi-container request including empty request + same-group dedup + never /host/proc/1/root prefix.
	resp, err := dp.Allocate(context.Background(), &pluginapi.AllocateRequest{
		ContainerRequests: []*pluginapi.ContainerAllocateRequest{
			{DevicesIDs: []string{}},
			{DevicesIDs: []string{"0000:04:00.0", "0000:04:00.1"}},
			{DevicesIDs: []string{"0000:85:00.0"}},
		},
	})
	require.NoError(t, err)
	require.Len(t, resp.ContainerResponses, 3)

	// Empty request keeps 1:1 empty response.
	require.Empty(t, resp.ContainerResponses[0].Devices)
	require.Empty(t, resp.ContainerResponses[0].Envs)

	// Container 1: both devices in live group 114 -> /dev/vfio/vfio once + /dev/vfio/114 once.
	c1 := resp.ContainerResponses[1]
	require.Len(t, c1.Devices, 2)
	require.Equal(t, "/dev/vfio/vfio", c1.Devices[0].HostPath)
	require.Equal(t, "/dev/vfio/vfio", c1.Devices[0].ContainerPath)
	require.Equal(t, "/dev/vfio/114", c1.Devices[1].HostPath)
	require.Equal(t, "/dev/vfio/114", c1.Devices[1].ContainerPath)
	require.Equal(t, "0000:04:00.0,0000:04:00.1", c1.Envs["PCI_RESOURCE_NVIDIA_COM_GA102_GEFORCE_RTX_3090"])

	// Container 2: independent response for live group 18 (not leaked from Container 1).
	c2 := resp.ContainerResponses[2]
	require.Len(t, c2.Devices, 2)
	require.Equal(t, "/dev/vfio/vfio", c2.Devices[0].HostPath)
	require.Equal(t, "/dev/vfio/18", c2.Devices[1].HostPath)
	require.Equal(t, "0000:85:00.0", c2.Envs["PCI_RESOURCE_NVIDIA_COM_GA102_GEFORCE_RTX_3090"])

	// Cached IOMMU groups self-healed to 114 and 18.
	g, ok := dp.GetCachedIOMMUGroup("0000:04:00.0")
	require.True(t, ok)
	require.Equal(t, "114", g)

	// 2. Missing live /dev/vfio/18 fails Allocate, marks device Unhealthy, and notifies subscribers.
	subID, subCh := dp.subscribe()
	defer dp.unsubscribe(subID)
	fh.setCharDevice(filepath.Join(hostRoot, vfioDevicePath, "18"), false)

	_, err = dp.Allocate(context.Background(), &pluginapi.AllocateRequest{
		ContainerRequests: []*pluginapi.ContainerAllocateRequest{
			{DevicesIDs: []string{"0000:85:00.0"}},
		},
	})
	require.Error(t, err)
	select {
	case <-subCh:
	default:
		t.Fatal("expected Unhealthy broadcast notification after Allocate probe failure")
	}

	// 3. Unclaimed device is rejected.
	require.NoError(t, dp.RemoveDevice(nil, &v1beta1.PCIDeviceClaim{Spec: v1beta1.PCIDeviceClaimSpec{Address: "0000:85:00.0"}}))
	_, err = dp.Allocate(context.Background(), &pluginapi.AllocateRequest{
		ContainerRequests: []*pluginapi.ContainerAllocateRequest{
			{DevicesIDs: []string{"0000:85:00.0"}},
		},
	})
	require.Error(t, err)

	// 4. Mid-probe RemoveDevice (claimGen change) is rejected fail closed.
	fh.mu.Lock()
	fh.probeHook = func(addr string) {
		if addr == "0000:04:00.0" {
			_ = dp.RemoveDevice(nil, &v1beta1.PCIDeviceClaim{Spec: v1beta1.PCIDeviceClaimSpec{Address: addr}})
		}
	}
	fh.mu.Unlock()
	_, err = dp.Allocate(context.Background(), &pluginapi.AllocateRequest{
		ContainerRequests: []*pluginapi.ContainerAllocateRequest{
			{DevicesIDs: []string{"0000:04:00.0"}},
		},
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "state changed during allocation")
}

func TestGetPreferredAllocationValidationAndIOMMUClustering(t *testing.T) {
	const resName = "nvidia.com/GA102_GEFORCE_RTX_3090"
	dp := newPCIDevicePluginWithHandler(context.Background(), []*PCIDevice{
		{pciID: "0000:04:00.0", pciAddress: "0000:04:00.0", iommuGroup: "114"},
		{pciID: "0000:04:00.1", pciAddress: "0000:04:00.1", iommuGroup: "114"},
		{pciID: "0000:85:00.0", pciAddress: "0000:85:00.0", iommuGroup: "18"},
		{pciID: "0000:85:00.1", pciAddress: "0000:85:00.1", iommuGroup: "18"},
		{pciID: "0000:99:00.0", pciAddress: "0000:99:00.0", iommuGroup: "50"},
	}, resName, newFakeDeviceHandler())

	// Unclaim 0000:99:00.0.
	require.NoError(t, dp.RemoveDevice(nil, &v1beta1.PCIDeviceClaim{Spec: v1beta1.PCIDeviceClaimSpec{Address: "0000:99:00.0"}}))

	// 1. MustInclude in group 114 pulls sibling in group 114 first and deduplicates inputs.
	resp, err := dp.GetPreferredAllocation(context.Background(), &pluginapi.PreferredAllocationRequest{
		ContainerRequests: []*pluginapi.ContainerPreferredAllocationRequest{
			{
				AvailableDeviceIDs:   []string{"0000:85:00.0", "0000:04:00.1", "0000:04:00.0", "0000:04:00.0", "0000:85:00.1"},
				MustIncludeDeviceIDs: []string{"0000:04:00.0", "0000:04:00.0"},
				AllocationSize:       2,
			},
			{
				AvailableDeviceIDs: []string{"0000:04:00.0", "0000:85:00.1", "0000:85:00.0"},
				AllocationSize:     2,
			},
		},
	})
	require.NoError(t, err)
	require.Len(t, resp.ContainerResponses, 2)
	require.Equal(t, []string{"0000:04:00.0", "0000:04:00.1"}, resp.ContainerResponses[0].DeviceIDs)
	require.Equal(t, []string{"0000:85:00.0", "0000:85:00.1"}, resp.ContainerResponses[1].DeviceIDs)

	// 2. Reject unknown / unclaimed IDs, MustInclude not in Available, and bad sizes.
	badCases := []struct {
		name string
		req  *pluginapi.ContainerPreferredAllocationRequest
	}{
		{
			name: "unknown available ID",
			req: &pluginapi.ContainerPreferredAllocationRequest{
				AvailableDeviceIDs: []string{"0000:ff:00.0"}, AllocationSize: 1,
			},
		},
		{
			name: "unclaimed available ID",
			req: &pluginapi.ContainerPreferredAllocationRequest{
				AvailableDeviceIDs: []string{"0000:99:00.0"}, AllocationSize: 1,
			},
		},
		{
			name: "unclaimed must-include ID",
			req: &pluginapi.ContainerPreferredAllocationRequest{
				AvailableDeviceIDs: []string{"0000:04:00.0"}, MustIncludeDeviceIDs: []string{"0000:99:00.0"}, AllocationSize: 1,
			},
		},
		{
			name: "must-include not in available",
			req: &pluginapi.ContainerPreferredAllocationRequest{
				AvailableDeviceIDs: []string{"0000:04:00.0"}, MustIncludeDeviceIDs: []string{"0000:85:00.0"}, AllocationSize: 1,
			},
		},
		{
			name: "must-include exceeds allocation size",
			req: &pluginapi.ContainerPreferredAllocationRequest{
				AvailableDeviceIDs: []string{"0000:04:00.0", "0000:04:00.1"}, MustIncludeDeviceIDs: []string{"0000:04:00.0", "0000:04:00.1"}, AllocationSize: 1,
			},
		},
		{
			name: "available less than allocation size",
			req: &pluginapi.ContainerPreferredAllocationRequest{
				AvailableDeviceIDs: []string{"0000:04:00.0"}, AllocationSize: 2,
			},
		},
		{
			name: "negative allocation size",
			req: &pluginapi.ContainerPreferredAllocationRequest{
				AvailableDeviceIDs: []string{"0000:04:00.0"}, AllocationSize: -1,
			},
		},
	}
	for _, tc := range badCases {
		_, err := dp.GetPreferredAllocation(context.Background(), &pluginapi.PreferredAllocationRequest{
			ContainerRequests: []*pluginapi.ContainerPreferredAllocationRequest{tc.req},
		})
		require.Error(t, err, tc.name)
	}
}

func TestSupervisorKubeletRestartMultiSubscriberAndSocketOwnership(t *testing.T) {
	const resName = "nvidia.com/GA102_GEFORCE_RTX_3090"
	dir := t.TempDir()
	hostRoot := filepath.Join(dir, "hostroot")
	// Intentionally omit <hostRoot>/dev/vfio initially to verify runHealthLoop tolerates missing vfio dir.
	kubeletSock, regSrv := startFakeKubelet(t, dir, 1) // fail first registration to exercise retry

	fh := newFakeDeviceHandler()
	fh.setDevice(hostRoot, "0000:04:00.0", "114", "vfio-pci", 0, true)

	dp := newPCIDevicePluginWithHandler(context.Background(), []*PCIDevice{
		{pciID: "0000:04:00.0", pciAddress: "0000:04:00.0", iommuGroup: "114", driver: "vfio-pci", numaNode: 0},
	}, resName, fh)
	dp.socketPath = filepath.Join(dir, "kubevirt-rtx3090.sock")
	dp.kubeletSocket = kubeletSock
	dp.deviceRoot = hostRoot
	dp.healthCheckInterval = 40 * time.Millisecond
	dp.backoff = []time.Duration{20 * time.Millisecond, 40 * time.Millisecond}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	dp.StartAsync(ctx)
	require.True(t, dp.Started())

	// Wait for first successful registration (after 1 retry).
	select {
	case req := <-regSrv.regCh:
		require.Equal(t, resName, req.ResourceName)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for initial registration")
	}

	// Open TWO concurrent ListAndWatch streams to verify per-subscriber broadcast (no contention).
	conn, err := gRPCConnect(ctx, dp.socketPath, 5*time.Second)
	require.NoError(t, err)
	defer conn.Close()
	client := pluginapi.NewDevicePluginClient(conn)

	s1, err := client.ListAndWatch(ctx, &pluginapi.Empty{})
	require.NoError(t, err)
	s2, err := client.ListAndWatch(ctx, &pluginapi.Empty{})
	require.NoError(t, err)

	r1, err := s1.Recv()
	require.NoError(t, err)
	require.Len(t, r1.Devices, 1)
	r2, err := s2.Recv()
	require.NoError(t, err)
	require.Len(t, r2.Devices, 1)

	// Trigger health drop -> BOTH subscribers must receive Unhealthy (bounded with timeout so Recv never hangs).
	fh.setCharDevice(filepath.Join(hostRoot, vfioDevicePath, "114"), false)
	waitHealthy := func(stream pluginapi.DevicePlugin_ListAndWatchClient, want string) {
		done := make(chan error, 1)
		go func() {
			for {
				msg, recvErr := stream.Recv()
				if recvErr != nil {
					done <- recvErr
					return
				}
				if len(msg.Devices) == 1 && msg.Devices[0].Health == want {
					done <- nil
					return
				}
			}
		}()
		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(3 * time.Second):
			t.Fatalf("timed out waiting for health=%s", want)
		}
	}
	waitHealthy(s1, pluginapi.Unhealthy)
	waitHealthy(s2, pluginapi.Unhealthy)

	// Simulate kubelet restart by removing the plugin socket -> supervisor restarts epoch and re-registers.
	require.NoError(t, os.Remove(dp.socketPath))
	select {
	case req := <-regSrv.regCh:
		require.Equal(t, resName, req.ResourceName)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for re-registration after socket removal")
	}

	// Verify Stop() sends empty deregistration list and is idempotent / nil-safe.
	conn2, err := gRPCConnect(ctx, dp.socketPath, 5*time.Second)
	require.NoError(t, err)
	defer conn2.Close()
	s3, err := pluginapi.NewDevicePluginClient(conn2).ListAndWatch(ctx, &pluginapi.Empty{})
	require.NoError(t, err)
	_, err = s3.Recv()
	require.NoError(t, err)

	deregCh := make(chan bool, 1)
	go func() {
		for {
			msg, recvErr := s3.Recv()
			if recvErr != nil {
				deregCh <- false
				return
			}
			if len(msg.Devices) == 0 {
				deregCh <- true
				return
			}
		}
	}()

	require.NoError(t, dp.Stop())
	require.NoError(t, dp.Stop(), "Stop must be idempotent")
	var nilDP *PCIDevicePlugin
	require.NoError(t, nilDP.Stop(), "Stop must be nil-safe")
	require.True(t, <-deregCh, "ListAndWatch must send empty deregistration list on Stop()")
	_, statErr := os.Stat(dp.socketPath)
	require.True(t, errors.Is(statErr, os.ErrNotExist), "Stop() must remove owned socket")
}

func TestSupervisorPollingFallbackWhenFsnotifyFailsAndInodeProtection(t *testing.T) {
	const resName = "nvidia.com/AD102_GEFORCE_RTX_4090"
	dir := t.TempDir()
	hostRoot := filepath.Join(dir, "hostroot")
	kubeletSock, regSrv := startFakeKubelet(t, dir, 0)

	fh := newFakeDeviceHandler()
	fh.setDevice(hostRoot, "0000:01:00.0", "22", "vfio-pci", 0, true)

	dp := newPCIDevicePluginWithHandler(context.Background(), []*PCIDevice{
		{pciID: "0000:01:00.0", pciAddress: "0000:01:00.0", iommuGroup: "22", driver: "vfio-pci", numaNode: 0},
	}, resName, fh)
	dp.socketPath = filepath.Join(dir, "kubevirt-rtx4090.sock")
	dp.kubeletSocket = kubeletSock
	dp.deviceRoot = hostRoot
	dp.healthCheckInterval = 30 * time.Millisecond
	dp.backoff = []time.Duration{15 * time.Millisecond}
	dp.newWatcherFn = func() (*fsnotify.Watcher, error) {
		return nil, errors.New("simulated fsnotify unavailable")
	}

	dp.StartAsync(context.Background())

	select {
	case <-regSrv.regCh:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for initial registration under polling fallback")
	}

	// Remove socket -> polling tick must still detect removal and re-register!
	require.NoError(t, os.Remove(dp.socketPath))
	select {
	case <-regSrv.regCh:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for polling fallback re-registration after socket removal")
	}

	// Verify cleanupOwnedSocket refuses to delete a newer socket inode (os.SameFile protection).
	ownedInfo, err := os.Stat(dp.socketPath)
	require.NoError(t, err)
	require.NoError(t, os.Remove(dp.socketPath))
	replacementFile := dp.socketPath
	require.NoError(t, os.WriteFile(replacementFile, []byte("newer-plugin"), 0600))
	require.NoError(t, dp.cleanupOwnedSocket(ownedInfo))
	_, err = os.Stat(replacementFile)
	require.NoError(t, err, "cleanupOwnedSocket must NOT unlink a socket owned by a newer inode")

	// Stop cleanly (and remove replacement manually so test cleans up).
	require.NoError(t, dp.Stop())
	_ = os.Remove(replacementFile)
}

func TestConcurrentAddRemoveAllocateStopRaceFree(t *testing.T) {
	const resName = "nvidia.com/AD102_GEFORCE_RTX_4090"
	dir := t.TempDir()
	hostRoot := filepath.Join(dir, "hostroot")
	kubeletSock, regSrv := startFakeKubelet(t, dir, 0)

	fh := newFakeDeviceHandler()
	fh.setDevice(hostRoot, "0000:01:00.0", "22", "vfio-pci", 0, true)
	fh.setDevice(hostRoot, "0000:02:00.0", "23", "vfio-pci", 0, true)

	dp := newPCIDevicePluginWithHandler(context.Background(), nil, resName, fh)
	dp.socketPath = filepath.Join(dir, "kubevirt-race.sock")
	dp.kubeletSocket = kubeletSock
	dp.deviceRoot = hostRoot
	dp.healthCheckInterval = 20 * time.Millisecond
	dp.backoff = []time.Duration{10 * time.Millisecond}

	pd1 := &v1beta1.PCIDevice{Status: v1beta1.PCIDeviceStatus{Address: "0000:01:00.0", ResourceName: resName, KernelDriverInUse: "vfio-pci"}}
	pdc1 := &v1beta1.PCIDeviceClaim{Spec: v1beta1.PCIDeviceClaimSpec{Address: "0000:01:00.0"}}
	pd2 := &v1beta1.PCIDevice{Status: v1beta1.PCIDeviceStatus{Address: "0000:02:00.0", ResourceName: resName, KernelDriverInUse: "vfio-pci"}}
	pdc2 := &v1beta1.PCIDeviceClaim{Spec: v1beta1.PCIDeviceClaimSpec{Address: "0000:02:00.0"}}

	_, _ = dp.AddDevice(pd1, pdc1)
	dp.StartAsync(context.Background())

	select {
	case <-regSrv.regCh:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for registration")
	}

	// Verify Stop() works cleanly while concurrent Add/Remove/Allocate/GetPreferredAllocation are in flight.
	var wg sync.WaitGroup
	wg.Add(4)
	go func() {
		defer wg.Done()
		for i := 0; i < 40; i++ {
			_, _ = dp.AddDevice(pd2, pdc2)
			_ = dp.RemoveDevice(pd2, pdc2)
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 40; i++ {
			_, _ = dp.Allocate(context.Background(), &pluginapi.AllocateRequest{
				ContainerRequests: []*pluginapi.ContainerAllocateRequest{{DevicesIDs: []string{"0000:01:00.0"}}},
			})
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 40; i++ {
			_ = dp.ActiveClaimCount()
			_ = dp.GetCount()
			_ = dp.GetPCIDevices()
			_, _ = dp.GetCachedIOMMUGroup("0000:01:00.0")
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 40; i++ {
			_, _ = dp.GetPreferredAllocation(context.Background(), &pluginapi.PreferredAllocationRequest{
				ContainerRequests: []*pluginapi.ContainerPreferredAllocationRequest{
					{AvailableDeviceIDs: []string{"0000:01:00.0"}, AllocationSize: 1},
				},
			})
		}
	}()
	time.Sleep(5 * time.Millisecond)
	require.NoError(t, dp.Stop())
	wg.Wait()
}

func TestR1Regressions(t *testing.T) {
	const resName = "nvidia.com/GA102_GEFORCE_RTX_3090"

	// 1. Codex R1-P1-5: Create/AddDevice/RemoveDevice reject address mismatch between pd and pdc.
	pdMismatch := &v1beta1.PCIDevice{Status: v1beta1.PCIDeviceStatus{Address: "0000:04:00.0", ResourceName: resName}}
	pdcMismatch := &v1beta1.PCIDeviceClaim{Spec: v1beta1.PCIDeviceClaimSpec{Address: "0000:85:00.0"}}
	_, _, err := Create(context.Background(), resName, pdMismatch, pdcMismatch)
	require.Error(t, err)
	dpCheck := newPCIDevicePluginWithHandler(context.Background(), nil, resName, newFakeDeviceHandler())
	_, err = dpCheck.AddDevice(pdMismatch, pdcMismatch)
	require.Error(t, err)
	require.Error(t, dpCheck.RemoveDevice(pdMismatch, pdcMismatch))

	// 2. Codex R1-P1-3: Multi-device Allocate rejects whole request if earlier device is removed while probing second.
	fhMulti := newFakeDeviceHandler()
	hostRoot := "/host/proc/1/root"
	fhMulti.setDevice(hostRoot, "0000:04:00.0", "114", "vfio-pci", 0, true)
	fhMulti.setDevice(hostRoot, "0000:85:00.0", "18", "vfio-pci", 1, true)
	dpMulti := newPCIDevicePluginWithHandler(context.Background(), []*PCIDevice{
		{pciID: "0000:04:00.0", pciAddress: "0000:04:00.0", iommuGroup: "114", driver: "vfio-pci"},
		{pciID: "0000:85:00.0", pciAddress: "0000:85:00.0", iommuGroup: "18", driver: "vfio-pci"},
	}, resName, fhMulti)
	dpMulti.deviceRoot = hostRoot
	fhMulti.mu.Lock()
	fhMulti.probeHook = func(addr string) {
		if addr == "0000:85:00.0" {
			_ = dpMulti.RemoveDevice(nil, &v1beta1.PCIDeviceClaim{Spec: v1beta1.PCIDeviceClaimSpec{Address: "0000:04:00.0"}})
		}
	}
	fhMulti.mu.Unlock()
	_, err = dpMulti.Allocate(context.Background(), &pluginapi.AllocateRequest{
		ContainerRequests: []*pluginapi.ContainerAllocateRequest{
			{DevicesIDs: []string{"0000:04:00.0", "0000:85:00.0"}},
		},
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "multi-device allocation")

	// 3. AGY R1-P1-3 + Codex R1-P2-1 + R2-P2-3: Slow reconcileDeviceHealth captures stale ("118", Unhealthy) BEFORE
	// blocking, and after release MUST NOT overwrite fresher AddDevice state ("114", Healthy).
	fhSlow := newFakeDeviceHandler()
	fhSlow.setDevice(hostRoot, "0000:04:00.0", "118", "vfio-pci", 0, false)
	dpSlow := newPCIDevicePluginWithHandler(context.Background(), []*PCIDevice{
		{pciID: "0000:04:00.0", pciAddress: "0000:04:00.0", iommuGroup: "118", driver: "vfio-pci"},
	}, resName, fhSlow)
	dpSlow.deviceRoot = hostRoot

	inSlowProbe := make(chan struct{})
	releaseSlowProbe := make(chan struct{})
	var hooked int32
	fhSlow.mu.Lock()
	fhSlow.probeHook = func(addr string) {
		if addr == "0000:04:00.0" && atomic.CompareAndSwapInt32(&hooked, 0, 1) {
			close(inSlowProbe)
			<-releaseSlowProbe
		}
	}
	fhSlow.mu.Unlock()

	reconcileDone := make(chan struct{})
	go func() {
		defer close(reconcileDone)
		dpSlow.reconcileDeviceHealth(context.Background())
	}()
	<-inSlowProbe

	// Fresher AddDevice updates device to live group 114 + Healthy while /dev/vfio/118 remains false (so slow probe truly yields ("118", false)).
	fhSlow.setDevice(hostRoot, "0000:04:00.0", "114", "vfio-pci", 0, true)
	fhSlow.setCharDevice(filepath.Join(hostRoot, vfioDevicePath, "118"), false)
	ready, addErr := dpSlow.AddDevice(
		&v1beta1.PCIDevice{Status: v1beta1.PCIDeviceStatus{Address: "0000:04:00.0", ResourceName: resName, KernelDriverInUse: "vfio-pci"}},
		&v1beta1.PCIDeviceClaim{Spec: v1beta1.PCIDeviceClaimSpec{Address: "0000:04:00.0"}},
	)
	require.NoError(t, addErr)
	require.True(t, ready)

	close(releaseSlowProbe)
	<-reconcileDone

	grp, claimed := dpSlow.GetCachedIOMMUGroup("0000:04:00.0")
	require.True(t, claimed)
	require.Equal(t, "114", grp, "slow reconcileDeviceHealth must NOT overwrite newer AddDevice group")
	require.Equal(t, 1, dpSlow.GetCount(), "slow reconcileDeviceHealth must NOT overwrite newer Healthy state")

	// 4. Codex R1-P1-1 + R2-P1-1: Refuse to unlink active listener, regular file, symlink, or EACCES socket; unlink only dead ECONNREFUSED socket.
	dir := t.TempDir()
	activeSock := filepath.Join(dir, "active.sock")
	activeLis, err := net.Listen("unix", activeSock)
	require.NoError(t, err)
	defer activeLis.Close()
	go func() {
		for {
			c, aErr := activeLis.Accept()
			if aErr != nil {
				return
			}
			_ = c.Close()
		}
	}()
	activeInfo, err := os.Stat(activeSock)
	require.NoError(t, err)

	dpActive := newPCIDevicePluginWithHandler(context.Background(), nil, resName, newFakeDeviceHandler())
	dpActive.socketPath = activeSock
	dpActive.backoff = []time.Duration{20 * time.Millisecond}
	require.Error(t, dpActive.prepareSocketPathForListen(), "must refuse to unlink socket served by active listener")
	curInfo, err := os.Stat(activeSock)
	require.NoError(t, err)
	require.True(t, os.SameFile(activeInfo, curInfo), "active listener socket must stay untouched")

	// Regular file and symlink must NEVER be unlinked.
	regFile := filepath.Join(dir, "regular.sock")
	require.NoError(t, os.WriteFile(regFile, []byte("keep"), 0644))
	dpActive.socketPath = regFile
	require.Error(t, dpActive.prepareSocketPathForListen())
	_, err = os.Lstat(regFile)
	require.NoError(t, err, "regular file must not be unlinked")

	symPath := filepath.Join(dir, "symlink.sock")
	require.NoError(t, os.Symlink(activeSock, symPath))
	dpActive.socketPath = symPath
	require.Error(t, dpActive.prepareSocketPathForListen())
	_, err = os.Lstat(symPath)
	require.NoError(t, err, "symlink must not be unlinked")

	// Inconclusive dial error (EACCES when non-root) must NOT unlink socket.
	if os.Geteuid() != 0 {
		noPermSock := filepath.Join(dir, "noperm.sock")
		npLis, npErr := net.Listen("unix", noPermSock)
		require.NoError(t, npErr)
		if ul, ok := npLis.(*net.UnixListener); ok {
			ul.SetUnlinkOnClose(false)
		}
		require.NoError(t, npLis.Close())
		require.NoError(t, os.Chmod(noPermSock, 0000))
		t.Cleanup(func() { _ = os.Chmod(noPermSock, 0600) })
		dpActive.socketPath = noPermSock
		require.Error(t, dpActive.prepareSocketPathForListen(), "EACCES dial error must refuse unlink")
		_, err = os.Lstat(noPermSock)
		require.NoError(t, err, "EACCES socket must not be unlinked")
	}

	// Dead stale socket file (listener closed -> ECONNREFUSED) IS cleaned up cleanly.
	staleSock := filepath.Join(dir, "stale.sock")
	staleLis, err := net.Listen("unix", staleSock)
	require.NoError(t, err)
	if ul, ok := staleLis.(*net.UnixListener); ok {
		ul.SetUnlinkOnClose(false)
	}
	require.NoError(t, staleLis.Close())
	dpActive.socketPath = staleSock
	require.NoError(t, dpActive.prepareSocketPathForListen())
	_, statErr := os.Stat(staleSock)
	require.True(t, errors.Is(statErr, os.ErrNotExist), "dead stale socket must be cleaned up")

	// 5. Codex R2-P1-2 + R2-P1-3: Allocate rejects concurrent stateSeq/health mutation (single & multi-device)
	// and AddDevice with missing liveGroup bumps claimGen to invalidate in-flight Allocate.
	fhSeq := newFakeDeviceHandler()
	fhSeq.setDevice(hostRoot, "0000:04:00.0", "114", "vfio-pci", 0, true)
	fhSeq.setDevice(hostRoot, "0000:85:00.0", "18", "vfio-pci", 1, true)
	dpSeq := newPCIDevicePluginWithHandler(context.Background(), []*PCIDevice{
		{pciID: "0000:04:00.0", pciAddress: "0000:04:00.0", iommuGroup: "114", driver: "vfio-pci"},
		{pciID: "0000:85:00.0", pciAddress: "0000:85:00.0", iommuGroup: "18", driver: "vfio-pci"},
	}, resName, fhSeq)
	dpSeq.deviceRoot = hostRoot

	// (a) Single-device Allocate fails if stateSeq changes mid-probe (without changing claimGen).
	var seqHooked int32
	fhSeq.mu.Lock()
	fhSeq.probeHook = func(addr string) {
		if addr == "0000:04:00.0" && atomic.CompareAndSwapInt32(&seqHooked, 0, 1) {
			dpSeq.lock.Lock()
			dpSeq.devices[addr].health = pluginapi.Unhealthy
			dpSeq.devices[addr].stateSeq++
			dpSeq.lock.Unlock()
		}
	}
	fhSeq.mu.Unlock()
	_, err = dpSeq.Allocate(context.Background(), &pluginapi.AllocateRequest{
		ContainerRequests: []*pluginapi.ContainerAllocateRequest{{DevicesIDs: []string{"0000:04:00.0"}}},
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "state changed during allocation")

	// (b) Multi-device Allocate fails if earlier device flips Unhealthy (stateSeq bump) while probing second device.
	var multiSeqHooked int32
	fhSeq.mu.Lock()
	fhSeq.probeHook = func(addr string) {
		if addr == "0000:85:00.0" && atomic.CompareAndSwapInt32(&multiSeqHooked, 0, 1) {
			dpSeq.lock.Lock()
			dpSeq.devices["0000:04:00.0"].health = pluginapi.Unhealthy
			dpSeq.devices["0000:04:00.0"].stateSeq++
			dpSeq.lock.Unlock()
		}
	}
	fhSeq.mu.Unlock()
	_, err = dpSeq.Allocate(context.Background(), &pluginapi.AllocateRequest{
		ContainerRequests: []*pluginapi.ContainerAllocateRequest{{DevicesIDs: []string{"0000:04:00.0", "0000:85:00.0"}}},
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "multi-device allocation")

	// (c) AddDevice with liveGroup == "" bumps claimGen immediately invalidating in-flight Allocate.
	dpSeq.lock.Lock()
	genBefore := dpSeq.devices["0000:04:00.0"].claimGen
	dpSeq.lock.Unlock()
	fhSeq.mu.Lock()
	fhSeq.probeHook = nil
	fhSeq.mu.Unlock()
	fhSeq.setDevice(hostRoot, "0000:04:00.0", "", "vfio-pci", 0, false)
	_, addMissingErr := dpSeq.AddDevice(
		&v1beta1.PCIDevice{Status: v1beta1.PCIDeviceStatus{Address: "0000:04:00.0", ResourceName: resName}},
		&v1beta1.PCIDeviceClaim{Spec: v1beta1.PCIDeviceClaimSpec{Address: "0000:04:00.0"}},
	)
	require.Error(t, addMissingErr)
	dpSeq.lock.Lock()
	require.Greater(t, dpSeq.devices["0000:04:00.0"].claimGen, genBefore, "AddDevice with empty liveGroup must bump claimGen")
	dpSeq.lock.Unlock()

	// (d) Codex R3-P1-2: Failed reconcileDeviceHealth on an ALREADY Unhealthy device STILL bumps stateSeq
	// so an earlier in-flight Allocate that saw Healthy cannot overwrite the newer failure.
	fhUnhealthy := newFakeDeviceHandler()
	fhUnhealthy.setDevice(hostRoot, "0000:04:00.0", "114", "vfio-pci", 0, true)
	dpUnhealthy := newPCIDevicePluginWithHandler(context.Background(), []*PCIDevice{
		{pciID: "0000:04:00.0", pciAddress: "0000:04:00.0", iommuGroup: "114", driver: "vfio-pci"},
	}, resName, fhUnhealthy)
	dpUnhealthy.deviceRoot = hostRoot
	// NewPCIDevicePlugin initializes health=Unhealthy. Start Allocate while live probe succeeds, pause it mid-probe.
	allocInProbe := make(chan struct{})
	releaseAlloc := make(chan struct{})
	var allocHooked int32
	fhUnhealthy.mu.Lock()
	fhUnhealthy.probeHook = func(addr string) {
		if addr == "0000:04:00.0" && atomic.CompareAndSwapInt32(&allocHooked, 0, 1) {
			close(allocInProbe)
			<-releaseAlloc
		}
	}
	fhUnhealthy.mu.Unlock()

	allocErrCh := make(chan error, 1)
	go func() {
		_, aErr := dpUnhealthy.Allocate(context.Background(), &pluginapi.AllocateRequest{
			ContainerRequests: []*pluginapi.ContainerAllocateRequest{{DevicesIDs: []string{"0000:04:00.0"}}},
		})
		allocErrCh <- aErr
	}()
	<-allocInProbe

	// Now VFIO fails and reconcileDeviceHealth runs on the ALREADY-Unhealthy device -> must bump stateSeq!
	dpUnhealthy.lock.Lock()
	seqBeforeFail := dpUnhealthy.devices["0000:04:00.0"].stateSeq
	dpUnhealthy.lock.Unlock()
	fhUnhealthy.setCharDevice(filepath.Join(hostRoot, vfioDevicePath, "114"), false)
	dpUnhealthy.reconcileDeviceHealth(context.Background())
	dpUnhealthy.lock.Lock()
	require.Greater(t, dpUnhealthy.devices["0000:04:00.0"].stateSeq, seqBeforeFail, "failed reconcileDeviceHealth must bump stateSeq even when already Unhealthy")
	dpUnhealthy.lock.Unlock()

	// Restore char device so the resumed Allocate probe finishes reading ready=true, then verify Allocate is REJECTED by stateSeq mismatch!
	fhUnhealthy.setCharDevice(filepath.Join(hostRoot, vfioDevicePath, "114"), true)
	close(releaseAlloc)
	allocErr := <-allocErrCh
	require.Error(t, allocErr)
	require.Contains(t, allocErr.Error(), "state changed during allocation")
	require.Equal(t, 0, dpUnhealthy.GetCount(), "stale Allocate must NOT promote Unhealthy device back to Healthy")

	// (e) Codex R3-P2-1: Duplicate devID across multiple ContainerRequests in a single Allocate succeeds cleanly.
	fhDup := newFakeDeviceHandler()
	fhDup.setDevice(hostRoot, "0000:04:00.0", "114", "vfio-pci", 0, true)
	dpDup := newPCIDevicePluginWithHandler(context.Background(), []*PCIDevice{
		{pciID: "0000:04:00.0", pciAddress: "0000:04:00.0", iommuGroup: "114", driver: "vfio-pci"},
	}, resName, fhDup)
	dpDup.deviceRoot = hostRoot
	dupResp, dupErr := dpDup.Allocate(context.Background(), &pluginapi.AllocateRequest{
		ContainerRequests: []*pluginapi.ContainerAllocateRequest{
			{DevicesIDs: []string{"0000:04:00.0"}},
			{DevicesIDs: []string{"0000:04:00.0"}},
		},
	})
	require.NoError(t, dupErr)
	require.Len(t, dupResp.ContainerResponses, 2)
	require.Equal(t, "/dev/vfio/114", dupResp.ContainerResponses[0].Devices[1].HostPath)
	require.Equal(t, "/dev/vfio/114", dupResp.ContainerResponses[1].Devices[1].HostPath)

	// (f) Codex R4-P1: Failed reconcileDeviceHealth overlapping a concurrent Allocate (which already
	// bumped device A's stateSeq) MUST NOT discard the failure and MUST cause Allocate's final check to fail closed.
	fhR4 := newFakeDeviceHandler()
	fhR4.setDevice(hostRoot, "0000:04:00.0", "114", "vfio-pci", 0, true)
	fhR4.setDevice(hostRoot, "0000:85:00.0", "18", "vfio-pci", 1, true)
	dpR4 := newPCIDevicePluginWithHandler(context.Background(), []*PCIDevice{
		{pciID: "0000:04:00.0", pciAddress: "0000:04:00.0", iommuGroup: "114", driver: "vfio-pci"},
		{pciID: "0000:85:00.0", pciAddress: "0000:85:00.0", iommuGroup: "18", driver: "vfio-pci"},
	}, resName, fhR4)
	dpR4.deviceRoot = hostRoot
	dpR4.devices["0000:85:00.0"].health = pluginapi.Healthy

	// Start reconcileDeviceHealth first, pause it on device A right before its VFIO failure completes;
	// meanwhile Allocate probes device A (bumping A's stateSeq) and pauses while probing device B.
	// Release reconcileDeviceHealth -> it sees A failed (while A's stateSeq was bumped by Allocate!),
	// MUST still mark A Unhealthy + bump stateSeq++, so Allocate's final check rejects the allocation!
	healthPausedOnA := make(chan struct{})
	releaseHealthOnA := make(chan struct{})
	allocPausedOnB := make(chan struct{})
	releaseAllocOnB := make(chan struct{})
	var healthHookedOnA, allocHookedOnB int32

	fhR4.mu.Lock()
	fhR4.probeHook = func(addr string) {
		if addr == "0000:04:00.0" && atomic.CompareAndSwapInt32(&healthHookedOnA, 0, 1) {
			close(healthPausedOnA)
			<-releaseHealthOnA
			return
		}
		if addr == "0000:85:00.0" && atomic.CompareAndSwapInt32(&allocHookedOnB, 0, 1) {
			close(allocPausedOnB)
			<-releaseAllocOnB
		}
	}
	fhR4.mu.Unlock()

	r4HealthDone := make(chan struct{})
	go func() {
		defer close(r4HealthDone)
		dpR4.reconcileDeviceHealth(context.Background())
	}()
	<-healthPausedOnA

	r4AllocErrCh := make(chan error, 1)
	go func() {
		_, aErr := dpR4.Allocate(context.Background(), &pluginapi.AllocateRequest{
			ContainerRequests: []*pluginapi.ContainerAllocateRequest{{DevicesIDs: []string{"0000:04:00.0", "0000:85:00.0"}}},
		})
		r4AllocErrCh <- aErr
	}()
	<-allocPausedOnB

	// Now device A's VFIO char device vanishes before health probe finishes reading CharDeviceExists!
	fhR4.setCharDevice(filepath.Join(hostRoot, vfioDevicePath, "114"), false)
	close(releaseHealthOnA)
	// Wait until reconcileDeviceHealth finishes writing back Unhealthy on device A.
	require.Eventually(t, func() bool {
		dpR4.lock.Lock()
		defer dpR4.lock.Unlock()
		return dpR4.devices["0000:04:00.0"].health == pluginapi.Unhealthy
	}, 2*time.Second, 5*time.Millisecond, "failed health probe must NOT be dropped when concurrent Allocate bumped stateSeq")

	close(releaseAllocOnB)
	<-r4HealthDone
	r4AllocErr := <-r4AllocErrCh
	require.Error(t, r4AllocErr, "Allocate final check must reject allocation after concurrent failed health probe")
	require.Contains(t, r4AllocErr.Error(), "multi-device allocation")

	// 6. Codex R1-P1-2 + Dynamic /dev/vfio directory creation recovery.
	dir2 := t.TempDir()
	dynRoot := filepath.Join(dir2, "hostroot")
	kubeletSock, regSrv := startFakeKubelet(t, dir2, 0)
	fhDyn := newFakeDeviceHandler()
	fhDyn.setDevice(dynRoot, "0000:04:00.0", "114", "vfio-pci", 0, false)

	dpDyn := newPCIDevicePluginWithHandler(context.Background(), []*PCIDevice{
		{pciID: "0000:04:00.0", pciAddress: "0000:04:00.0", iommuGroup: "114", driver: "vfio-pci"},
	}, resName, fhDyn)
	dpDyn.socketPath = filepath.Join(dir2, "kubevirt-dyn.sock")
	dpDyn.kubeletSocket = kubeletSock
	dpDyn.deviceRoot = dynRoot
	dpDyn.healthCheckInterval = 25 * time.Millisecond
	dpDyn.backoff = []time.Duration{15 * time.Millisecond}
	dpDyn.StartAsync(context.Background())

	select {
	case <-regSrv.regCh:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for dynamic vfio plugin registration")
	}
	require.Equal(t, 0, dpDyn.GetCount())

	// Dynamically create <dynRoot>/dev/vfio and mark VFIO char device ready -> watcher re-attaches and marks Healthy!
	require.NoError(t, os.MkdirAll(filepath.Join(dynRoot, "dev", "vfio"), 0755))
	fhDyn.setDevice(dynRoot, "0000:04:00.0", "114", "vfio-pci", 0, true)
	require.Eventually(t, func() bool {
		return dpDyn.GetCount() == 1
	}, 3*time.Second, 20*time.Millisecond, "plugin must recover Healthy after /dev/vfio dir is dynamically created")

	// Open raw Unix connection without sending HTTP/2 preface -> Stop() must still finish within 5s!
	rawConn, err := net.Dial("unix", dpDyn.socketPath)
	require.NoError(t, err)
	defer rawConn.Close()

	stopDone := make(chan error, 1)
	go func() {
		stopDone <- dpDyn.Stop()
	}()
	select {
	case sErr := <-stopDone:
		require.NoError(t, sErr)
	case <-time.After(5 * time.Second):
		t.Fatal("Stop() blocked longer than 5s with a stalled raw Unix handshake connection")
	}
}

func TestCheckPCIConfigHealthyFileParsing(t *testing.T) {
	base := t.TempDir()
	writeCfg := func(addr string, data []byte) {
		dir := filepath.Join(base, addr)
		require.NoError(t, os.MkdirAll(dir, 0755))
		require.NoError(t, os.WriteFile(filepath.Join(dir, "config"), data, 0644))
	}

	writeCfg("0000:05:00.0", []byte{0xde, 0x10, 0x04, 0x22}) // NVIDIA 0x10de:0x2204
	writeCfg("0000:04:00.0", []byte{0xff, 0xff, 0xff, 0xff}) // Fallen off bus (0xffff)
	writeCfg("0000:06:00.0", []byte{0x00, 0x00, 0x00, 0x00}) // Invalid 0x0000 vendor ID
	writeCfg("0000:07:00.0", []byte{0xde})                   // Truncated short read

	h := &DeviceUtilsHandler{}

	ok, err := h.CheckPCIConfigHealthy(base, "0000:05:00.0")
	require.NoError(t, err)
	require.True(t, ok)

	ok, err = h.CheckPCIConfigHealthy(base, "0000:04:00.0")
	require.NoError(t, err)
	require.False(t, ok)

	ok, err = h.CheckPCIConfigHealthy(base, "0000:06:00.0")
	require.NoError(t, err)
	require.False(t, ok)

	ok, err = h.CheckPCIConfigHealthy(base, "0000:07:00.0")
	require.Error(t, err)
	require.False(t, ok)

	ok, err = h.CheckPCIConfigHealthy(base, "0000:99:00.0")
	require.ErrorIs(t, err, os.ErrNotExist)
	require.False(t, ok)
}

func TestPCIConfigFallenOffBusAndFLRDebounce(t *testing.T) {
	hostRoot := t.TempDir()
	resName := "nvidia.com/GA102_GEFORCE_RTX_3090"

	// 1a. Create() on an already-dead 0xffff card uses resolveDefaultDeviceRoot(), reaches PCI config
	// check (retrying once on 0xffff), and returns non-nil plugin with ready=false (Unhealthy immediately).
	fh := newFakeDeviceHandler()
	defaultRoot := resolveDefaultDeviceRoot()
	fh.setDevice(defaultRoot, "0000:04:00.0", "118", "vfio-pci", 0, true)
	fh.setDevice(hostRoot, "0000:04:00.0", "118", "vfio-pci", 0, true)
	fh.setConfigDead("0000:04:00.0", true)
	fh.setDevice(hostRoot, "0000:05:00.0", "119", "vfio-pci", 0, true)

	var createCfgReads atomic.Int32
	fh.mu.Lock()
	fh.configHook = func(addr string) (bool, error, bool) {
		if addr == "0000:04:00.0" {
			createCfgReads.Add(1)
			return false, nil, true
		}
		return false, nil, false
	}
	fh.mu.Unlock()

	SetHandler(fh)
	t.Cleanup(func() { SetHandler(nil) })

	pdDead := &v1beta1.PCIDevice{Status: v1beta1.PCIDeviceStatus{Address: "0000:04:00.0", IOMMUGroup: "118", KernelDriverInUse: "vfio-pci"}}
	pdcDead := &v1beta1.PCIDeviceClaim{Spec: v1beta1.PCIDeviceClaimSpec{Address: "0000:04:00.0"}}
	createdDP, createdReady, err := Create(context.Background(), resName, pdDead, pdcDead)
	require.NoError(t, err)
	require.NotNil(t, createdDP)
	require.False(t, createdReady, "Create() on already-dead 0xffff card must return ready=false")
	require.Equal(t, int32(1), createCfgReads.Load(), "Create() must reach zero-sleep PCI config liveness check without sleeping under caller locks")
	require.Equal(t, 1, createdDP.ActiveClaimCount())
	require.Equal(t, 0, createdDP.GetCount())
	fh.mu.Lock()
	fh.configHook = nil
	fh.mu.Unlock()

	// 1b. AddDevice on dead 0xffff card initializes Unhealthy immediately while healthy sibling stays Healthy.
	dp := newPCIDevicePluginWithHandler(context.Background(), nil, resName, fh)
	dp.deviceRoot = hostRoot
	dp.configRetryDelay = 5 * time.Millisecond
	dp.configFailureMinSpan = 40 * time.Millisecond

	ready, err := dp.AddDevice(pdDead, pdcDead)
	require.NoError(t, err)
	require.False(t, ready, "already-dead 0xffff card must initialize Unhealthy immediately")
	require.Equal(t, 1, dp.ActiveClaimCount())
	require.Equal(t, 0, dp.GetCount())

	pdLive := &v1beta1.PCIDevice{Status: v1beta1.PCIDeviceStatus{Address: "0000:05:00.0", IOMMUGroup: "119", KernelDriverInUse: "vfio-pci"}}
	pdcLive := &v1beta1.PCIDeviceClaim{Spec: v1beta1.PCIDeviceClaimSpec{Address: "0000:05:00.0"}}
	ready, err = dp.AddDevice(pdLive, pdcLive)
	require.NoError(t, err)
	require.True(t, ready)
	require.Equal(t, 2, dp.ActiveClaimCount())
	require.Equal(t, 1, dp.GetCount())

	// 2. Transient FLR (~100ms): first config read returns 0xffff, retry read returns valid -> stays Healthy!
	var flrCalls atomic.Int32
	fh.mu.Lock()
	fh.configHook = func(addr string) (bool, error, bool) {
		if addr != "0000:05:00.0" {
			return false, nil, false
		}
		if flrCalls.Add(1) == 1 {
			return false, nil, true
		}
		return true, nil, true
	}
	fh.mu.Unlock()
	dp.reconcileDeviceHealth(context.Background())
	require.Equal(t, int32(2), flrCalls.Load(), "transient 0xffff must trigger single retry")
	require.Equal(t, 1, dp.GetCount(), "device recovered during FLR retry must stay Healthy")

	// Allocate also survives a single transient FLR 0xffff read.
	flrCalls.Store(0)
	allocResp, err := dp.Allocate(context.Background(), &pluginapi.AllocateRequest{
		ContainerRequests: []*pluginapi.ContainerAllocateRequest{{DevicesIDs: []string{"0000:05:00.0"}}},
	})
	require.NoError(t, err)
	require.Len(t, allocResp.ContainerResponses, 1)
	require.Equal(t, int32(2), flrCalls.Load())

	// 2b. Codex P1-3: If VFIO disappears during the FLR retry wait, recovered Vendor ID must NOT return stale topology!
	flrCalls.Store(0)
	fh.mu.Lock()
	fh.configHook = func(addr string) (bool, error, bool) {
		if addr != "0000:05:00.0" {
			return false, nil, false
		}
		if flrCalls.Add(1) == 1 {
			fh.charDevices[filepath.Join(hostRoot, vfioDevicePath, "119")] = false
			return false, nil, true
		}
		return true, nil, true
	}
	fh.mu.Unlock()
	_, err = dp.Allocate(context.Background(), &pluginapi.AllocateRequest{
		ContainerRequests: []*pluginapi.ContainerAllocateRequest{{DevicesIDs: []string{"0000:05:00.0"}}},
	})
	require.Error(t, err, "Allocate must reject allocation when VFIO vanished during FLR retry wait")
	require.Contains(t, err.Error(), "missing char device")
	require.Equal(t, 0, dp.GetCount())

	// Restore 05:00.0 back to Healthy.
	fh.mu.Lock()
	fh.configHook = nil
	fh.charDevices[filepath.Join(hostRoot, vfioDevicePath, "119")] = true
	fh.mu.Unlock()
	dp.reconcileDeviceHealth(context.Background())
	require.Equal(t, 1, dp.GetCount())

	// 2b-ii. Codex R2 P1-1: If VFIO disappears during a FAILED 0xffff retry, probe must classify it as
	// non-config VFIO failure (NOT config-only debounce) and flip Healthy -> Unhealthy immediately on Tick 1!
	flrCalls.Store(0)
	fh.mu.Lock()
	fh.configHook = func(addr string) (bool, error, bool) {
		if addr != "0000:05:00.0" {
			return false, nil, false
		}
		if flrCalls.Add(1) == 1 {
			fh.charDevices[filepath.Join(hostRoot, vfioDevicePath, "119")] = false
		}
		return false, nil, true
	}
	fh.mu.Unlock()
	dp.reconcileDeviceHealth(context.Background())
	require.Equal(t, 0, dp.GetCount(), "VFIO loss during failed 0xffff retry must immediately flip Unhealthy without 2-cycle debounce")

	fh.mu.Lock()
	fh.configHook = nil
	fh.charDevices[filepath.Join(hostRoot, vfioDevicePath, "119")] = true
	fh.mu.Unlock()
	dp.reconcileDeviceHealth(context.Background())
	require.Equal(t, 1, dp.GetCount())

	// 2c. Non-config I/O failure (EIO) flips Healthy -> Unhealthy immediately on Tick 1 without 2-tick hysteresis.
	fh.mu.Lock()
	fh.configErr["0000:05:00.0"] = syscall.EIO
	fh.mu.Unlock()
	dp.reconcileDeviceHealth(context.Background())
	require.Equal(t, 0, dp.GetCount(), "EIO must flip Healthy -> Unhealthy immediately on Tick 1")
	fh.mu.Lock()
	delete(fh.configErr, "0000:05:00.0")
	fh.mu.Unlock()
	dp.reconcileDeviceHealth(context.Background())
	require.Equal(t, 1, dp.GetCount())

	// 3. Long SBR hysteresis: Healthy card hits persistent 0xffff on Tick 1 -> stays Healthy;
	// rapid fsnotify re-probe within < configFailureMinSpan STILL stays Healthy;
	// recovery before Tick 2 resets consecutiveConfigFailures cleanly!
	fh.setConfigDead("0000:05:00.0", true)
	dp.reconcileDeviceHealth(context.Background())
	require.Equal(t, 1, dp.GetCount(), "first 0xffff tick must keep Healthy to filter SBR")
	dp.reconcileDeviceHealth(context.Background())
	require.Equal(t, 1, dp.GetCount(), "rapid back-to-back probe within minSpan must NOT trip prematurely")

	fh.setConfigDead("0000:05:00.0", false)
	dp.reconcileDeviceHealth(context.Background())
	require.Equal(t, 1, dp.GetCount())
	dp.lock.Lock()
	require.Equal(t, 0, dp.devices["0000:05:00.0"].consecutiveConfigFailures)
	dp.lock.Unlock()

	// 4. Genuine fallen-off-bus card: Tick 1 + minSpan + Tick 2 -> flips Unhealthy & notifies subscribers!
	subID, subCh := dp.subscribe()
	defer dp.unsubscribe(subID)

	fh.setConfigDead("0000:05:00.0", true)
	dp.reconcileDeviceHealth(context.Background())
	require.Equal(t, 1, dp.GetCount())

	time.Sleep(50 * time.Millisecond)
	dp.reconcileDeviceHealth(context.Background())
	require.Equal(t, 0, dp.GetCount(), "confirmed second 0xffff tick after minSpan must mark Unhealthy")
	select {
	case <-subCh:
	default:
		t.Fatal("expected subscriber notification when fallen-off-bus device flipped Unhealthy")
	}

	// 5. Card recovers (e.g. after reboot): first valid read immediately flips back to Healthy!
	fh.setConfigDead("0000:05:00.0", false)
	dp.reconcileDeviceHealth(context.Background())
	require.Equal(t, 1, dp.GetCount(), "valid config read must immediately restore Healthy")
	select {
	case <-subCh:
	default:
		t.Fatal("expected subscriber notification when recovered device flipped Healthy")
	}

	// 6. Allocate fail-closed: even BEFORE Tick 2 (0 prior failures), Allocate rejects dead 0xffff card
	// and immediately flips it Unhealthy!
	fh.setConfigDead("0000:05:00.0", true)
	_, err = dp.Allocate(context.Background(), &pluginapi.AllocateRequest{
		ContainerRequests: []*pluginapi.ContainerAllocateRequest{{DevicesIDs: []string{"0000:05:00.0"}}},
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "invalid vendor ID")
	require.Equal(t, 0, dp.GetCount(), "Allocate failure on 0xffff must immediately mark device Unhealthy")

	// 7. Dedicated single-device cancellation test (no earlier dead device blocking the probe):
	// ctx timeout hits specifically during 0000:05:00.0's retry wait -> stays Healthy, Allocate wraps DeadlineExceeded.
	fhCancel := newFakeDeviceHandler()
	fhCancel.setDevice(hostRoot, "0000:05:00.0", "119", "vfio-pci", 0, true)
	dpCancel := newPCIDevicePluginWithHandler(context.Background(), []*PCIDevice{
		{pciID: "0000:05:00.0", pciAddress: "0000:05:00.0", iommuGroup: "119", driver: "vfio-pci"},
	}, resName, fhCancel)
	dpCancel.deviceRoot = hostRoot
	dpCancel.configRetryDelay = 500 * time.Millisecond
	dpCancel.reconcileDeviceHealth(context.Background())
	require.Equal(t, 1, dpCancel.GetCount())

	probedTarget := make(chan struct{}, 1)
	fhCancel.mu.Lock()
	fhCancel.configHook = func(addr string) (bool, error, bool) {
		if addr == "0000:05:00.0" {
			select {
			case probedTarget <- struct{}{}:
			default:
			}
			return false, nil, true
		}
		return false, nil, false
	}
	fhCancel.mu.Unlock()

	cancelCtx, cancel := context.WithCancel(context.Background())
	recDone := make(chan struct{})
	go func() {
		defer close(recDone)
		dpCancel.reconcileDeviceHealth(cancelCtx)
	}()
	<-probedTarget
	cancel()
	<-recDone
	require.Equal(t, 1, dpCancel.GetCount(), "canceled probe during target retry wait must not mark Healthy device Unhealthy")

	allocCtx, allocCancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer allocCancel()
	_, err = dpCancel.Allocate(allocCtx, &pluginapi.AllocateRequest{
		ContainerRequests: []*pluginapi.ContainerAllocateRequest{{DevicesIDs: []string{"0000:05:00.0"}}},
	})
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Equal(t, 1, dpCancel.GetCount(), "canceled Allocate probe must not falsely mark Healthy device Unhealthy")

	// 8. GPU (.0) + companion Audio (.1) both drop to 0xffff -> both plugins isolate to 0 allocatable.
	fhPair := newFakeDeviceHandler()
	fhPair.setDevice(hostRoot, "0000:08:00.0", "123", "vfio-pci", 0, true)
	fhPair.setDevice(hostRoot, "0000:08:00.1", "123", "vfio-pci", 0, true)
	dpGPU := newPCIDevicePluginWithHandler(context.Background(), []*PCIDevice{
		{pciID: "0000:08:00.0", pciAddress: "0000:08:00.0", iommuGroup: "123", driver: "vfio-pci"},
	}, resName, fhPair)
	dpAud := newPCIDevicePluginWithHandler(context.Background(), []*PCIDevice{
		{pciID: "0000:08:00.1", pciAddress: "0000:08:00.1", iommuGroup: "123", driver: "vfio-pci"},
	}, "nvidia.com/GA102_HIGH_DEFINITION_AUDIO_CONTROLLER", fhPair)
	for _, p := range []*PCIDevicePlugin{dpGPU, dpAud} {
		p.deviceRoot = hostRoot
		p.configRetryDelay = 1 * time.Millisecond
		p.configFailureMinSpan = 0
		p.reconcileDeviceHealth(context.Background())
		require.Equal(t, 1, p.GetCount())
	}
	fhPair.setConfigDead("0000:08:00.0", true)
	fhPair.setConfigDead("0000:08:00.1", true)
	for _, p := range []*PCIDevicePlugin{dpGPU, dpAud} {
		p.reconcileDeviceHealth(context.Background())
		p.reconcileDeviceHealth(context.Background())
		require.Equal(t, 0, p.GetCount(), "both GPU and Audio companion must isolate to Unhealthy when physical card drops")
	}
}

func TestPCIConfigConcurrencyGuards(t *testing.T) {
	hostRoot := t.TempDir()
	resName := "nvidia.com/GA102_GEFORCE_RTX_3090"

	// 1. Codex P1-1: Multi-device Allocate verifies A, pauses on B while reconcileDeviceHealth observes
	// Tick 1 configDead on A (staying Healthy for debounce) -> stateSeq++ must make Allocate fail closed!
	fh1 := newFakeDeviceHandler()
	fh1.setDevice(hostRoot, "0000:04:00.0", "114", "vfio-pci", 0, true)
	fh1.setDevice(hostRoot, "0000:85:00.0", "118", "vfio-pci", 0, true)
	dp1 := newPCIDevicePluginWithHandler(context.Background(), []*PCIDevice{
		{pciID: "0000:04:00.0", pciAddress: "0000:04:00.0", iommuGroup: "114", driver: "vfio-pci"},
		{pciID: "0000:85:00.0", pciAddress: "0000:85:00.0", iommuGroup: "118", driver: "vfio-pci"},
	}, resName, fh1)
	dp1.deviceRoot = hostRoot
	dp1.configRetryDelay = 1 * time.Millisecond
	dp1.configFailureMinSpan = 10 * time.Second
	dp1.reconcileDeviceHealth(context.Background())
	require.Equal(t, 2, dp1.GetCount())

	allocPausedOnB := make(chan struct{})
	releaseAllocOnB := make(chan struct{})
	var hookedB atomic.Bool
	fh1.mu.Lock()
	fh1.probeHook = func(addr string) {
		if addr == "0000:85:00.0" && hookedB.CompareAndSwap(false, true) {
			close(allocPausedOnB)
			<-releaseAllocOnB
		}
	}
	fh1.mu.Unlock()

	allocErrCh := make(chan error, 1)
	go func() {
		_, aErr := dp1.Allocate(context.Background(), &pluginapi.AllocateRequest{
			ContainerRequests: []*pluginapi.ContainerAllocateRequest{{DevicesIDs: []string{"0000:04:00.0", "0000:85:00.0"}}},
		})
		allocErrCh <- aErr
	}()
	<-allocPausedOnB

	// Device A hits 0xffff on Tick 1 (still Healthy due to 2-tick debounce, but stateSeq++ invalidated A's snapshot).
	fh1.setConfigDead("0000:04:00.0", true)
	dp1.reconcileDeviceHealth(context.Background())
	require.Equal(t, 2, dp1.GetCount(), "Tick 1 keeps 2-cycle health debounce")
	close(releaseAllocOnB)
	err := <-allocErrCh
	require.Error(t, err, "Allocate final check must fail closed after Tick 1 configDead bumped stateSeq")
	require.Contains(t, err.Error(), "multi-device allocation")

	// 2. Codex P1-2: Allocate observes confirmed 0xffff while stateSeq advances concurrently -> Allocate
	// MUST still apply Unhealthy and notify ListAndWatch for the same claimGen!
	fh2 := newFakeDeviceHandler()
	fh2.setDevice(hostRoot, "0000:04:00.0", "114", "vfio-pci", 0, true)
	dp2 := newPCIDevicePluginWithHandler(context.Background(), []*PCIDevice{
		{pciID: "0000:04:00.0", pciAddress: "0000:04:00.0", iommuGroup: "114", driver: "vfio-pci"},
	}, resName, fh2)
	dp2.deviceRoot = hostRoot
	dp2.configRetryDelay = 1 * time.Millisecond
	dp2.reconcileDeviceHealth(context.Background())
	require.Equal(t, 1, dp2.GetCount())

	subID2, subCh2 := dp2.subscribe()
	defer dp2.unsubscribe(subID2)

	allocInCfg := make(chan struct{})
	releaseCfg := make(chan struct{})
	var hookedCfg atomic.Bool
	fh2.mu.Lock()
	fh2.configHook = func(addr string) (bool, error, bool) {
		if addr == "0000:04:00.0" && hookedCfg.CompareAndSwap(false, true) {
			close(allocInCfg)
			<-releaseCfg
		}
		return false, nil, true
	}
	fh2.mu.Unlock()

	allocErrCh2 := make(chan error, 1)
	go func() {
		_, aErr := dp2.Allocate(context.Background(), &pluginapi.AllocateRequest{
			ContainerRequests: []*pluginapi.ContainerAllocateRequest{{DevicesIDs: []string{"0000:04:00.0"}}},
		})
		allocErrCh2 <- aErr
	}()
	<-allocInCfg
	// Advance stateSeq concurrently on the same claimGen while Allocate is probing.
	dp2.lock.Lock()
	dp2.devices["0000:04:00.0"].stateSeq++
	dp2.lock.Unlock()
	close(releaseCfg)

	err = <-allocErrCh2
	require.Error(t, err)
	require.Contains(t, err.Error(), "invalid vendor ID")
	require.Equal(t, 0, dp2.GetCount(), "Allocate must still mark Unhealthy even when stateSeq advanced concurrently")
	select {
	case <-subCh2:
	default:
		t.Fatal("expected subscriber notification when Allocate forced Unhealthy after concurrent stateSeq bump")
	}

	// 3. Codex P2-3: Stale successful AddDevice refresh must NOT overwrite a newer concurrent Allocate Unhealthy!
	fh3 := newFakeDeviceHandler()
	fh3.setDevice(hostRoot, "0000:04:00.0", "114", "vfio-pci", 0, true)
	dp3 := newPCIDevicePluginWithHandler(context.Background(), []*PCIDevice{
		{pciID: "0000:04:00.0", pciAddress: "0000:04:00.0", iommuGroup: "114", driver: "vfio-pci"},
	}, resName, fh3)
	dp3.deviceRoot = hostRoot
	dp3.configRetryDelay = 1 * time.Millisecond
	dp3.reconcileDeviceHealth(context.Background())
	require.Equal(t, 1, dp3.GetCount())

	addPaused := make(chan struct{})
	releaseAdd := make(chan struct{})
	var hookedAdd atomic.Bool
	fh3.mu.Lock()
	fh3.configHook = func(addr string) (bool, error, bool) {
		if addr == "0000:04:00.0" && hookedAdd.CompareAndSwap(false, true) {
			close(addPaused)
			<-releaseAdd
			return true, nil, true
		}
		return false, nil, false
	}
	fh3.mu.Unlock()

	pd := &v1beta1.PCIDevice{Status: v1beta1.PCIDeviceStatus{Address: "0000:04:00.0", IOMMUGroup: "114", KernelDriverInUse: "vfio-pci"}}
	pdc := &v1beta1.PCIDeviceClaim{Spec: v1beta1.PCIDeviceClaimSpec{Address: "0000:04:00.0"}}
	addErrCh := make(chan error, 1)
	go func() {
		_, aErr := dp3.AddDevice(pd, pdc)
		addErrCh <- aErr
	}()
	<-addPaused

	// Card drops and Allocate marks it Unhealthy while AddDevice is paused before writeback.
	fh3.setConfigDead("0000:04:00.0", true)
	_, aErr := dp3.Allocate(context.Background(), &pluginapi.AllocateRequest{
		ContainerRequests: []*pluginapi.ContainerAllocateRequest{{DevicesIDs: []string{"0000:04:00.0"}}},
	})
	require.Error(t, aErr)
	require.Equal(t, 0, dp3.GetCount())

	close(releaseAdd)
	require.Error(t, <-addErrCh, "stale successful AddDevice must reject commit after concurrent state change")
	require.Equal(t, 0, dp3.GetCount(), "stale AddDevice must NOT overwrite Allocate's Unhealthy back to Healthy")
}
