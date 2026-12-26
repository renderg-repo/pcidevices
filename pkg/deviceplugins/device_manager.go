package deviceplugins

/* This file was part of the KubeVirt project, copied to this project
 * to get around private package issues.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 * Copyright 2023 SUSE, LLC.
 *
 */

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/fsnotify/fsnotify"
	"github.com/sirupsen/logrus"
	"google.golang.org/grpc"
	pluginapi "k8s.io/kubelet/pkg/apis/deviceplugin/v1beta1"
	"kubevirt.io/kubevirt/pkg/util"
)

var _ pluginapi.DevicePluginServer = (*epochDevicePluginServer)(nil)

const (
	vfioDevicePath              = "/dev/vfio/"
	vfioMount                   = "/dev/vfio/vfio"
	pciBasePath                 = DefaultPCIBasePath
	vfioDriverName              = "vfio-pci"
	connectionTimeout           = 120 * time.Second
	registerTimeout             = 30 * time.Second
	grpcHandshakeTimeout        = 2 * time.Second
	socketActiveDialTimeout     = 200 * time.Millisecond
	deregisterGraceTimeout      = 1 * time.Second
	defaultHealthCheckInterval  = 15 * time.Second
	defaultConfigFailureMinSpan = 5 * time.Second
	configFailureThreshold      = 2
	PCIResourcePrefix           = "PCI_RESOURCE"
)

var defaultBackoffTime = []time.Duration{
	1 * time.Second,
	2 * time.Second,
	5 * time.Second,
	10 * time.Second,
}

type PCIDevice struct {
	pciID      string
	driver     string
	pciAddress string
	iommuGroup string
	numaNode   int
}

type managedDevice struct {
	pciAddress                string
	iommuGroup                string
	driver                    string
	numaNode                  int
	health                    string
	claimed                   bool
	claimGen                  uint64
	stateSeq                  uint64
	consecutiveConfigFailures int
	firstConfigFailureAt      time.Time
}

// DeviceStarter is retained for compatibility with vgpu_device_manager.go.
type DeviceStarter struct {
	started  bool
	stopChan chan struct{}
	backoff  []time.Duration
}

type PCIDevicePlugin struct {
	resourceName         string
	socketPath           string
	kubeletSocket        string
	devicePath           string
	deviceRoot           string
	pciBasePath          string
	healthCheckInterval  time.Duration
	configRetryDelay     time.Duration
	configFailureMinSpan time.Duration
	backoff              []time.Duration
	handler              DeviceHandler
	newWatcherFn         func() (*fsnotify.Watcher, error)

	lock           sync.Mutex
	devices        map[string]*managedDevice
	subscribers    map[uint64]chan struct{}
	nextSubID      uint64
	initialized    bool
	started        bool
	runCancel      context.CancelFunc
	stopOnce       sync.Once
	stopped        chan struct{}
	supervisorDone chan struct{}
	ctx            context.Context
}

type epochDevicePluginServer struct {
	dp       *PCIDevicePlugin
	epochCtx context.Context
	mu       sync.Mutex
	closing  bool
	streamWG sync.WaitGroup
}

func (d *PCIDevice) GetID() string {
	return d.pciID
}

// NewPCIDevicePlugin creates a PCIDevicePlugin using the active DeviceHandler and default host root.
func NewPCIDevicePlugin(ctx context.Context, pciDevices []*PCIDevice, resourceName string) *PCIDevicePlugin {
	return newPCIDevicePluginWithHandler(ctx, pciDevices, resourceName, getHandler())
}

func newPCIDevicePluginWithHandler(
	ctx context.Context,
	pciDevices []*PCIDevice,
	resourceName string,
	handler DeviceHandler,
) *PCIDevicePlugin {
	if handler == nil {
		handler = defaultDeviceHandler
	}
	if ctx == nil {
		ctx = context.Background()
	}
	serverSock := SocketPath(strings.ReplaceAll(resourceName, "/", "-"))
	devices := make(map[string]*managedDevice, len(pciDevices))
	for _, dev := range pciDevices {
		if dev == nil || dev.pciAddress == "" {
			continue
		}
		devices[dev.pciAddress] = &managedDevice{
			pciAddress: dev.pciAddress,
			iommuGroup: dev.iommuGroup,
			driver:     dev.driver,
			numaNode:   dev.numaNode,
			health:     pluginapi.Unhealthy,
			claimed:    true,
			claimGen:   1,
			stateSeq:   1,
		}
	}

	return &PCIDevicePlugin{
		resourceName:         resourceName,
		socketPath:           serverSock,
		kubeletSocket:        pluginapi.KubeletSocket,
		devicePath:           vfioDevicePath,
		deviceRoot:           resolveDefaultDeviceRoot(),
		pciBasePath:          pciBasePath,
		healthCheckInterval:  defaultHealthCheckInterval,
		configRetryDelay:     DefaultPCIConfigRetryDelay,
		configFailureMinSpan: defaultConfigFailureMinSpan,
		backoff:              defaultBackoffTime,
		handler:              handler,
		newWatcherFn:         fsnotify.NewWatcher,
		devices:              devices,
		subscribers:          make(map[uint64]chan struct{}),
		stopped:              make(chan struct{}),
		supervisorDone:       make(chan struct{}),
		ctx:                  ctx,
	}
}

// GetPCIDevices returns a deterministic copy of managed devices.
func (dp *PCIDevicePlugin) GetPCIDevices() []*PCIDevice {
	dp.lock.Lock()
	defer dp.lock.Unlock()

	addrs := make([]string, 0, len(dp.devices))
	for addr := range dp.devices {
		addrs = append(addrs, addr)
	}
	sort.Strings(addrs)

	out := make([]*PCIDevice, 0, len(addrs))
	for _, addr := range addrs {
		d := dp.devices[addr]
		out = append(out, &PCIDevice{
			pciID:      d.pciAddress,
			driver:     d.driver,
			pciAddress: d.pciAddress,
			iommuGroup: d.iommuGroup,
			numaNode:   d.numaNode,
		})
	}
	return out
}

// ActiveClaimCount returns the number of currently claimed devices regardless of health.
func (dp *PCIDevicePlugin) ActiveClaimCount() int {
	dp.lock.Lock()
	defer dp.lock.Unlock()

	count := 0
	for _, d := range dp.devices {
		if d.claimed {
			count++
		}
	}
	return count
}

// GetCount returns the number of currently claimed and healthy devices.
func (dp *PCIDevicePlugin) GetCount() int {
	dp.lock.Lock()
	defer dp.lock.Unlock()

	count := 0
	for _, d := range dp.devices {
		if d.claimed && d.health == pluginapi.Healthy {
			count++
		}
	}
	return count
}

// GetCachedIOMMUGroup returns the plugin's cached IOMMU group and claim state for pciAddr.
func (dp *PCIDevicePlugin) GetCachedIOMMUGroup(pciAddr string) (string, bool) {
	dp.lock.Lock()
	defer dp.lock.Unlock()

	d, ok := dp.devices[pciAddr]
	if !ok {
		return "", false
	}
	return d.iommuGroup, d.claimed
}

func (dp *PCIDevicePlugin) Started() bool {
	dp.lock.Lock()
	defer dp.lock.Unlock()
	return dp.started
}

func (dp *PCIDevicePlugin) GetDevicePath() string {
	return dp.devicePath
}

func (dp *PCIDevicePlugin) GetDeviceName() string {
	return dp.resourceName
}

func (dp *PCIDevicePlugin) GetInitialized() bool {
	dp.lock.Lock()
	defer dp.lock.Unlock()
	return dp.initialized
}

func (dp *PCIDevicePlugin) setInitialized(initialized bool) {
	dp.lock.Lock()
	dp.initialized = initialized
	dp.lock.Unlock()
}

func (dp *PCIDevicePlugin) subscribe() (uint64, chan struct{}) {
	dp.lock.Lock()
	defer dp.lock.Unlock()
	dp.nextSubID++
	id := dp.nextSubID
	ch := make(chan struct{}, 1)
	dp.subscribers[id] = ch
	return id, ch
}

func (dp *PCIDevicePlugin) unsubscribe(id uint64) {
	dp.lock.Lock()
	delete(dp.subscribers, id)
	dp.lock.Unlock()
}

func (dp *PCIDevicePlugin) notifyUpdateLocked() {
	for _, ch := range dp.subscribers {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

func (dp *PCIDevicePlugin) snapshotDevicesLocked() []*pluginapi.Device {
	addrs := make([]string, 0, len(dp.devices))
	for addr := range dp.devices {
		addrs = append(addrs, addr)
	}
	sort.Strings(addrs)

	devs := make([]*pluginapi.Device, 0, len(addrs))
	for _, addr := range addrs {
		d := dp.devices[addr]
		dev := &pluginapi.Device{
			ID:     d.pciAddress,
			Health: d.health,
		}
		if d.numaNode >= 0 {
			dev.Topology = &pluginapi.TopologyInfo{
				Nodes: []*pluginapi.NUMANode{{ID: int64(d.numaNode)}},
			}
		}
		devs = append(devs, dev)
	}
	return devs
}

type vfioProbeResult struct {
	liveGroup  string
	ready      bool
	configDead bool
	canceled   bool
	cancelErr  error
	reason     string
}

func (dp *PCIDevicePlugin) probeVFIOBinding(h DeviceHandler, pciAddress string) (string, bool, string) {
	liveGroup, err := h.GetDeviceIOMMUGroup(dp.pciBasePath, pciAddress)
	liveGroup = strings.TrimSpace(liveGroup)
	if err != nil || liveGroup == "" {
		return "", false, "missing iommu_group"
	}
	drv, err := h.GetDeviceDriver(dp.pciBasePath, pciAddress)
	if err != nil || drv != vfioDriverName {
		return liveGroup, false, fmt.Sprintf("driver not %s (got %q)", vfioDriverName, drv)
	}
	vfioControlPath := filepath.Join(dp.deviceRoot, vfioMount)
	if !h.CharDeviceExists(vfioControlPath) {
		return liveGroup, false, fmt.Sprintf("missing char device %s", vfioControlPath)
	}
	vfioGroupPath := filepath.Join(dp.deviceRoot, dp.devicePath, liveGroup)
	if !h.CharDeviceExists(vfioGroupPath) {
		return liveGroup, false, fmt.Sprintf("missing char device %s", vfioGroupPath)
	}
	return liveGroup, true, ""
}

// probeLiveVFIO checks live sysfs iommu_group, vfio-pci binding, host /dev/vfio char devices,
// and PCI config space liveness outside dp.lock using dp.configRetryDelay.
func (dp *PCIDevicePlugin) probeLiveVFIO(ctx context.Context, pciAddress string) vfioProbeResult {
	retryDelay := dp.configRetryDelay
	if retryDelay < 0 {
		retryDelay = 0
	}
	return dp.probeLiveVFIOWithRetry(ctx, pciAddress, retryDelay)
}

// probeLiveVFIOWithRetry checks live sysfs/VFIO and PCI config space liveness with an explicit retryDelay.
// Callers holding controller locks (Create/AddDevice) pass retryDelay=0 so they never sleep under locks.
func (dp *PCIDevicePlugin) probeLiveVFIOWithRetry(ctx context.Context, pciAddress string, retryDelay time.Duration) vfioProbeResult {
	h := dp.handler
	if h == nil {
		h = getHandler()
	}
	liveGroup, vfioOK, reason := dp.probeVFIOBinding(h, pciAddress)
	if !vfioOK {
		return vfioProbeResult{liveGroup: liveGroup, reason: reason}
	}
	if retryDelay < 0 {
		retryDelay = 0
	}
	cfgOK, retried, cfgErr := checkPCIConfigWithRetry(ctx, dp.stopped, h, dp.pciBasePath, pciAddress, retryDelay)
	if cfgErr != nil {
		if errors.Is(cfgErr, context.Canceled) || errors.Is(cfgErr, context.DeadlineExceeded) {
			return vfioProbeResult{liveGroup: liveGroup, canceled: true, cancelErr: cfgErr, reason: cfgErr.Error()}
		}
		return vfioProbeResult{liveGroup: liveGroup, reason: fmt.Sprintf("PCI config space read failed: %v", cfgErr)}
	}
	// Revalidate live VFIO group, driver, and char devices after either retry outcome so stale
	// topology is never accepted and a driver/VFIO loss during retry never gets config-only debounce.
	if retried {
		if ctx != nil && ctx.Err() != nil {
			return vfioProbeResult{liveGroup: liveGroup, canceled: true, cancelErr: ctx.Err(), reason: ctx.Err().Error()}
		}
		if IsChanClosed(dp.stopped) {
			return vfioProbeResult{liveGroup: liveGroup, canceled: true, cancelErr: context.Canceled, reason: context.Canceled.Error()}
		}
		reGroup, reOK, reReason := dp.probeVFIOBinding(h, pciAddress)
		if !reOK {
			return vfioProbeResult{liveGroup: reGroup, reason: reReason}
		}
		liveGroup = reGroup
	}
	if !cfgOK {
		return vfioProbeResult{
			liveGroup:  liveGroup,
			configDead: true,
			reason:     "PCI config space returned invalid vendor ID (device likely fallen off PCIe bus)",
		}
	}
	return vfioProbeResult{liveGroup: liveGroup, ready: true}
}

func (dp *PCIDevicePlugin) prepareSupervisor(parentCtx context.Context) (context.Context, context.CancelFunc, bool) {
	dp.lock.Lock()
	defer dp.lock.Unlock()

	if dp.started {
		return nil, nil, false
	}
	if IsChanClosed(dp.stopped) {
		dp.started = true
		close(dp.supervisorDone)
		return nil, nil, false
	}
	if parentCtx == nil {
		parentCtx = dp.ctx
	}
	if parentCtx == nil {
		parentCtx = context.Background()
	}
	runCtx, runCancel := context.WithCancel(parentCtx)
	dp.runCancel = runCancel
	dp.started = true
	return runCtx, runCancel, true
}

// Start runs the single lifecycle supervisor synchronously until Stop() or parentCtx cancellation.
func (dp *PCIDevicePlugin) Start(parentCtx context.Context) error {
	runCtx, runCancel, ok := dp.prepareSupervisor(parentCtx)
	if !ok {
		return nil
	}
	dp.runSupervisor(runCtx, runCancel)
	return nil
}

// StartAsync marks the plugin started synchronously and launches the supervisor goroutine.
func (dp *PCIDevicePlugin) StartAsync(parentCtx context.Context) {
	runCtx, runCancel, ok := dp.prepareSupervisor(parentCtx)
	if !ok {
		return
	}
	go dp.runSupervisor(runCtx, runCancel)
}

// Stop is idempotent, nil-safe, and waits for full supervisor shutdown and socket cleanup.
func (dp *PCIDevicePlugin) Stop() error {
	if dp == nil {
		return nil
	}
	dp.lock.Lock()
	dp.stopOnce.Do(func() {
		close(dp.stopped)
	})
	cancel := dp.runCancel
	wasStarted := dp.started
	dp.lock.Unlock()

	if cancel != nil {
		cancel()
	}
	if wasStarted {
		<-dp.supervisorDone
	}
	return nil
}

func (dp *PCIDevicePlugin) runSupervisor(runCtx context.Context, runCancel context.CancelFunc) {
	defer func() {
		runCancel()
		dp.setInitialized(false)
		close(dp.supervisorDone)
	}()

	backoffIdx := 0
	sleepBackoff := func() bool {
		bo := dp.backoff
		if len(bo) == 0 {
			bo = defaultBackoffTime
		}
		d := bo[backoffIdx]
		if backoffIdx < len(bo)-1 {
			backoffIdx++
		}
		timer := time.NewTimer(d)
		defer timer.Stop()
		select {
		case <-timer.C:
			return true
		case <-dp.stopped:
			return false
		case <-runCtx.Done():
			return false
		}
	}

	for {
		if IsChanClosed(dp.stopped) || runCtx.Err() != nil {
			return
		}

		epochCtx, epochCancel := context.WithCancel(runCtx)
		socketEventCh := make(chan socketWatchEvent, 1)

		if err := dp.prepareSocketPathForListen(); err != nil {
			logrus.Errorf("device plugin %s failed to prepare socket %s: %v", dp.resourceName, dp.socketPath, err)
			epochCancel()
			if !sleepBackoff() {
				return
			}
			continue
		}

		sock, err := net.Listen("unix", dp.socketPath)
		if err != nil {
			logrus.Errorf("device plugin %s failed to listen on %s: %v", dp.resourceName, dp.socketPath, err)
			epochCancel()
			if !sleepBackoff() {
				return
			}
			continue
		}
		// Prevent UnixListener.Close from bypassing our inode ownership check.
		if ul, ok := sock.(*net.UnixListener); ok {
			ul.SetUnlinkOnClose(false)
		}
		ownedSockInfo, err := os.Stat(dp.socketPath)
		if err != nil {
			_ = sock.Close()
			logrus.Errorf("device plugin %s failed to stat socket %s: %v", dp.resourceName, dp.socketPath, err)
			epochCancel()
			if !sleepBackoff() {
				return
			}
			continue
		}

		server := grpc.NewServer(grpc.ConnectionTimeout(grpcHandshakeTimeout))
		epochSrv := &epochDevicePluginServer{
			dp:       dp,
			epochCtx: epochCtx,
		}
		pluginapi.RegisterDevicePluginServer(server, epochSrv)

		serveErrCh := make(chan error, 1)
		serveDone := make(chan struct{})
		go func() {
			defer close(serveDone)
			serveErrCh <- server.Serve(sock)
		}()

		teardownEpoch := func(stopping bool, healthDone <-chan struct{}) {
			epochSrv.closeAdmission()
			epochCancel()
			if stopping {
				wgDone := make(chan struct{})
				go func() {
					epochSrv.streamWG.Wait()
					close(wgDone)
				}()
				gracefulDone := make(chan struct{})
				go func() {
					server.GracefulStop()
					close(gracefulDone)
				}()
				timer := time.NewTimer(deregisterGraceTimeout)
				select {
				case <-gracefulDone:
					timer.Stop()
				case <-timer.C:
					server.Stop()
					<-gracefulDone
				}
				<-wgDone
				if healthDone != nil {
					<-healthDone
				}
			} else {
				if healthDone != nil {
					<-healthDone
				}
				server.Stop()
				epochSrv.streamWG.Wait()
			}
			<-serveDone
			dp.setInitialized(false)
			if err := dp.cleanupOwnedSocket(ownedSockInfo); err != nil {
				logrus.Warnf("device plugin %s failed to cleanup owned socket %s: %v", dp.resourceName, dp.socketPath, err)
			}
		}

		if err := waitForGRPCServer(epochCtx, dp.socketPath, registerTimeout); err != nil {
			logrus.Errorf("device plugin %s gRPC server failed readiness check: %v", dp.resourceName, err)
			teardownEpoch(IsChanClosed(dp.stopped) || runCtx.Err() != nil, nil)
			if !sleepBackoff() {
				return
			}
			continue
		}

		if err := dp.register(epochCtx); err != nil {
			logrus.Errorf("device plugin %s failed to register with kubelet: %v", dp.resourceName, err)
			teardownEpoch(IsChanClosed(dp.stopped) || runCtx.Err() != nil, nil)
			if !sleepBackoff() {
				return
			}
			continue
		}

		backoffIdx = 0
		dp.setInitialized(true)
		logrus.Infof("Initialized DevicePlugin: %s", dp.resourceName)

		healthDone := make(chan struct{})
		go func() {
			defer close(healthDone)
			dp.runHealthLoop(epochCtx, ownedSockInfo, socketEventCh)
		}()

		select {
		case ev := <-socketEventCh:
			if ev == socketEventReplaced {
				logrus.Warnf("device socket %s inode replaced for %s, exiting old epoch without unlinking newer socket", dp.socketPath, dp.resourceName)
				teardownEpoch(false, healthDone)
				if !sleepBackoff() {
					return
				}
			} else {
				logrus.Infof("device socket %s removed for %s, restarting epoch", dp.socketPath, dp.resourceName)
				teardownEpoch(false, healthDone)
			}
		case serveErr := <-serveErrCh:
			if IsChanClosed(dp.stopped) || runCtx.Err() != nil {
				teardownEpoch(true, healthDone)
				return
			}
			logrus.Errorf("device plugin %s gRPC server exited unexpectedly: %v", dp.resourceName, serveErr)
			teardownEpoch(false, healthDone)
			if !sleepBackoff() {
				return
			}
		case <-dp.stopped:
			teardownEpoch(true, healthDone)
			return
		case <-runCtx.Done():
			teardownEpoch(true, healthDone)
			return
		}
	}
}

type socketWatchEvent int

const (
	socketEventRemoved socketWatchEvent = iota + 1
	socketEventReplaced
)

func (dp *PCIDevicePlugin) runHealthLoop(
	epochCtx context.Context,
	ownedSockInfo os.FileInfo,
	socketEventCh chan<- socketWatchEvent,
) {
	signalSocketEvent := func(ev socketWatchEvent) {
		select {
		case socketEventCh <- ev:
		default:
		}
	}
	checkSocketExists := func() bool {
		cur, err := os.Stat(dp.socketPath)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				signalSocketEvent(socketEventRemoved)
				return false
			}
			return true
		}
		if ownedSockInfo != nil && !os.SameFile(ownedSockInfo, cur) {
			signalSocketEvent(socketEventReplaced)
			return false
		}
		return true
	}

	if !checkSocketExists() {
		return
	}
	dp.reconcileDeviceHealth(epochCtx)

	var (
		watcher        *fsnotify.Watcher
		watcherEvents  <-chan fsnotify.Event
		watcherErrors  <-chan error
		vfioDir        = filepath.Clean(filepath.Join(dp.deviceRoot, dp.devicePath))
		vfioDirWatched bool
	)

	newWatcher := dp.newWatcherFn
	if newWatcher == nil {
		newWatcher = fsnotify.NewWatcher
	}
	w, err := newWatcher()
	if err != nil {
		logrus.Warnf("device plugin %s failed to create fsnotify watcher, degrading to polling: %v", dp.resourceName, err)
	} else {
		watcher = w
		defer watcher.Close()
		watcherEvents = watcher.Events
		watcherErrors = watcher.Errors

		sockDir := filepath.Dir(dp.socketPath)
		if err := watcher.Add(sockDir); err != nil {
			logrus.Warnf("device plugin %s failed to watch socket dir %s, relying on polling: %v", dp.resourceName, sockDir, err)
		}
		if err := watcher.Add(vfioDir); err == nil {
			vfioDirWatched = true
		}
	}

	// Re-check socket existence after arming watcher to close listen->watch race window.
	if !checkSocketExists() {
		return
	}

	interval := dp.healthCheckInterval
	if interval <= 0 {
		interval = defaultHealthCheckInterval
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	cleanSocketPath := filepath.Clean(dp.socketPath)
	vfioPrefix := vfioDir + string(os.PathSeparator)

	for {
		select {
		case <-epochCtx.Done():
			return
		case <-dp.stopped:
			return
		case err, ok := <-watcherErrors:
			if !ok {
				watcherErrors = nil
				continue
			}
			logrus.Warnf("device plugin %s fsnotify watcher error: %v", dp.resourceName, err)
		case event, ok := <-watcherEvents:
			if !ok {
				watcherEvents = nil
				continue
			}
			cleanEventName := filepath.Clean(event.Name)
			if cleanEventName == cleanSocketPath && event.Op&(fsnotify.Remove|fsnotify.Rename) != 0 {
				if !checkSocketExists() {
					return
				}
				signalSocketEvent(socketEventRemoved)
				return
			}
			if cleanEventName == vfioDir && event.Op&(fsnotify.Remove|fsnotify.Rename) != 0 {
				vfioDirWatched = false
			}
			if cleanEventName == vfioDir || strings.HasPrefix(cleanEventName, vfioPrefix) {
				dp.reconcileDeviceHealth(epochCtx)
			}
		case <-ticker.C:
			if !checkSocketExists() {
				return
			}
			if watcher != nil && !vfioDirWatched {
				if err := watcher.Add(vfioDir); err == nil {
					vfioDirWatched = true
				}
			}
			dp.reconcileDeviceHealth(epochCtx)
		}
	}
}

func (dp *PCIDevicePlugin) reconcileDeviceHealth(ctx context.Context) {
	if ctx == nil {
		ctx = context.Background()
	}
	dp.lock.Lock()
	addrs := make([]string, 0, len(dp.devices))
	for addr, d := range dp.devices {
		if d.claimed {
			addrs = append(addrs, addr)
		}
	}
	dp.lock.Unlock()
	sort.Strings(addrs)

	minSpan := dp.configFailureMinSpan
	if minSpan < 0 {
		minSpan = 0
	}

	for _, addr := range addrs {
		if ctx.Err() != nil || IsChanClosed(dp.stopped) {
			return
		}
		dp.lock.Lock()
		d, ok := dp.devices[addr]
		if !ok || !d.claimed {
			dp.lock.Unlock()
			continue
		}
		snapGen := d.claimGen
		snapSeq := d.stateSeq
		dp.lock.Unlock()

		res := dp.probeLiveVFIO(ctx, addr)
		if res.canceled || ctx.Err() != nil || IsChanClosed(dp.stopped) {
			return
		}

		dp.lock.Lock()
		d, ok = dp.devices[addr]
		if !ok || !d.claimed || d.claimGen != snapGen {
			dp.lock.Unlock()
			continue
		}
		if res.ready {
			// Require exact stateSeq match for Healthy writeback so a slow success probe
			// cannot overwrite a newer failure observation.
			if d.stateSeq != snapSeq {
				dp.lock.Unlock()
				continue
			}
			d.consecutiveConfigFailures = 0
			d.firstConfigFailureAt = time.Time{}
			devChanged := false
			if d.health != pluginapi.Healthy {
				d.health = pluginapi.Healthy
				devChanged = true
			}
			d.driver = vfioDriverName
			if res.liveGroup != "" && d.iommuGroup != res.liveGroup {
				oldGroup := d.iommuGroup
				d.iommuGroup = res.liveGroup
				devChanged = true
				if oldGroup != "" {
					logrus.Warnf("Updated IOMMU group for PCI device %s: %s -> %s", addr, oldGroup, res.liveGroup)
				}
			}
			if devChanged {
				d.stateSeq++
				dp.notifyUpdateLocked()
			}
			dp.lock.Unlock()
			continue
		}

		if res.configDead && d.health == pluginapi.Healthy {
			now := time.Now()
			// Always advance stateSeq on confirmed configDead so any in-flight Allocate holding an
			// earlier snapshot fails closed at its final consistency check even during debounce.
			groupChanged := false
			if res.liveGroup != "" && d.iommuGroup != res.liveGroup {
				oldGroup := d.iommuGroup
				d.iommuGroup = res.liveGroup
				groupChanged = true
				if oldGroup != "" {
					logrus.Warnf("Updated IOMMU group for PCI device %s: %s -> %s", addr, oldGroup, res.liveGroup)
				}
			}
			if d.consecutiveConfigFailures == 0 {
				d.consecutiveConfigFailures = 1
				d.firstConfigFailureAt = now
				d.stateSeq++
				if groupChanged {
					dp.notifyUpdateLocked()
				}
				logrus.Warnf("PCI device %s config space returned invalid vendor ID (1/%d before marking Unhealthy); awaiting next probe to rule out transient FLR/SBR", addr, configFailureThreshold)
				dp.lock.Unlock()
				continue
			}
			if minSpan > 0 && now.Sub(d.firstConfigFailureAt) < minSpan {
				d.stateSeq++
				if groupChanged {
					dp.notifyUpdateLocked()
				}
				dp.lock.Unlock()
				continue
			}
			d.consecutiveConfigFailures++
			if d.consecutiveConfigFailures < configFailureThreshold {
				d.stateSeq++
				if groupChanged {
					dp.notifyUpdateLocked()
				}
				dp.lock.Unlock()
				continue
			}
			logrus.Errorf("PCI device %s confirmed fallen off PCIe bus (%s); marking Unhealthy", addr, res.reason)
		} else if !res.configDead {
			d.consecutiveConfigFailures = 0
			d.firstConfigFailureAt = time.Time{}
		}

		// Failed probe (!ready): never discard a failure solely because a concurrent Allocate
		// advanced stateSeq; mark Unhealthy and bump stateSeq++ so Allocate fails closed.
		devChanged := false
		if d.health != pluginapi.Unhealthy {
			d.health = pluginapi.Unhealthy
			devChanged = true
		}
		if res.liveGroup != "" && d.iommuGroup != res.liveGroup {
			oldGroup := d.iommuGroup
			d.iommuGroup = res.liveGroup
			devChanged = true
			if oldGroup != "" {
				logrus.Warnf("Updated IOMMU group for PCI device %s: %s -> %s", addr, oldGroup, res.liveGroup)
			}
		}
		d.stateSeq++
		if devChanged {
			dp.notifyUpdateLocked()
		}
		dp.lock.Unlock()
	}
}

func (s *epochDevicePluginServer) closeAdmission() {
	s.mu.Lock()
	s.closing = true
	s.mu.Unlock()
}

func (s *epochDevicePluginServer) GetDevicePluginOptions(
	ctx context.Context,
	empty *pluginapi.Empty,
) (*pluginapi.DevicePluginOptions, error) {
	return s.dp.GetDevicePluginOptions(ctx, empty)
}

func (s *epochDevicePluginServer) PreStartContainer(
	ctx context.Context,
	req *pluginapi.PreStartContainerRequest,
) (*pluginapi.PreStartContainerResponse, error) {
	return s.dp.PreStartContainer(ctx, req)
}

func (s *epochDevicePluginServer) Allocate(
	ctx context.Context,
	req *pluginapi.AllocateRequest,
) (*pluginapi.AllocateResponse, error) {
	return s.dp.Allocate(ctx, req)
}

func (s *epochDevicePluginServer) GetPreferredAllocation(
	ctx context.Context,
	req *pluginapi.PreferredAllocationRequest,
) (*pluginapi.PreferredAllocationResponse, error) {
	return s.dp.GetPreferredAllocation(ctx, req)
}

func (s *epochDevicePluginServer) ListAndWatch(
	_ *pluginapi.Empty,
	stream pluginapi.DevicePlugin_ListAndWatchServer,
) error {
	s.mu.Lock()
	if s.closing {
		s.mu.Unlock()
		if IsChanClosed(s.dp.stopped) {
			_ = stream.Send(&pluginapi.ListAndWatchResponse{Devices: []*pluginapi.Device{}})
		}
		return nil
	}
	s.streamWG.Add(1)
	s.mu.Unlock()
	defer s.streamWG.Done()

	subID, ch := s.dp.subscribe()
	defer s.dp.unsubscribe(subID)

	sendSnapshot := func() error {
		s.dp.lock.Lock()
		devs := s.dp.snapshotDevicesLocked()
		s.dp.lock.Unlock()
		return stream.Send(&pluginapi.ListAndWatchResponse{Devices: devs})
	}

	if err := sendSnapshot(); err != nil {
		return err
	}

	for {
		select {
		case <-ch:
			if err := sendSnapshot(); err != nil {
				return err
			}
		case <-stream.Context().Done():
			return stream.Context().Err()
		case <-s.epochCtx.Done():
			goto done
		case <-s.dp.stopped:
			goto done
		}
	}

done:
	if IsChanClosed(s.dp.stopped) {
		if err := stream.Send(&pluginapi.ListAndWatchResponse{Devices: []*pluginapi.Device{}}); err != nil {
			logrus.Debugf("%s device plugin failed to deregister: %v", s.dp.resourceName, err)
		}
	}
	return nil
}

// Allocate validates each requested PCI device against live sysfs/VFIO before returning /dev/vfio specs.
func (dp *PCIDevicePlugin) Allocate(
	ctx context.Context,
	r *pluginapi.AllocateRequest,
) (*pluginapi.AllocateResponse, error) {
	logrus.Debugf("Allocate request %s", r.String())
	resourceNameEnvVar := util.ResourceNameToEnvVar(PCIResourcePrefix, dp.resourceName)
	resp := &pluginapi.AllocateResponse{
		ContainerResponses: make([]*pluginapi.ContainerAllocateResponse, 0, len(r.ContainerRequests)),
	}

	type verifiedAlloc struct {
		devID     string
		gen       uint64
		finalSeq  uint64
		liveGroup string
	}
	selectedByDev := make(map[string]*verifiedAlloc)
	verifiedOrder := make([]string, 0)

	for _, request := range r.ContainerRequests {
		containerResponse := &pluginapi.ContainerAllocateResponse{}
		if len(request.DevicesIDs) == 0 {
			resp.ContainerResponses = append(resp.ContainerResponses, containerResponse)
			continue
		}

		allocatedDevices := make([]string, 0, len(request.DevicesIDs))
		seenDevices := make(map[string]struct{}, len(request.DevicesIDs))
		seenGroups := make(map[string]struct{})
		deviceSpecs := make([]*pluginapi.DeviceSpec, 0, len(request.DevicesIDs)+1)

		for _, devID := range request.DevicesIDs {
			if _, dup := seenDevices[devID]; dup {
				continue
			}

			var liveGroup string
			if existing, alreadyVerified := selectedByDev[devID]; alreadyVerified {
				// Reuse the verified live group for duplicate devIDs across ContainerRequests without
				// bumping stateSeq a second time and invalidating this Allocate call's own final check.
				liveGroup = existing.liveGroup
			} else {
				dp.lock.Lock()
				d, ok := dp.devices[devID]
				if !ok || !d.claimed {
					dp.lock.Unlock()
					return nil, fmt.Errorf("device %s is not claimed by plugin %s", devID, dp.resourceName)
				}
				gen := d.claimGen
				seqBefore := d.stateSeq
				dp.lock.Unlock()

				res := dp.probeLiveVFIO(ctx, devID)
				if res.canceled {
					return nil, fmt.Errorf("device %s live VFIO verification canceled: %w", devID, res.cancelErr)
				}
				if ctx != nil && ctx.Err() != nil {
					return nil, fmt.Errorf("device %s live VFIO verification canceled: %w", devID, ctx.Err())
				}
				if IsChanClosed(dp.stopped) {
					return nil, fmt.Errorf("device %s live VFIO verification canceled: %w", devID, context.Canceled)
				}
				liveGroup = res.liveGroup

				dp.lock.Lock()
				if ctx != nil && ctx.Err() != nil {
					dp.lock.Unlock()
					return nil, fmt.Errorf("device %s live VFIO verification canceled: %w", devID, ctx.Err())
				}
				if IsChanClosed(dp.stopped) {
					dp.lock.Unlock()
					return nil, fmt.Errorf("device %s live VFIO verification canceled: %w", devID, context.Canceled)
				}
				d, ok = dp.devices[devID]
				if !ok || !d.claimed || d.claimGen != gen {
					dp.lock.Unlock()
					return nil, fmt.Errorf("device %s state changed during allocation in plugin %s", devID, dp.resourceName)
				}
				if !res.ready {
					// Apply confirmed failure to the same claimed generation even when stateSeq advanced
					// concurrently while probing so Allocate's Unhealthy transition is never lost.
					changed := d.health != pluginapi.Unhealthy
					d.health = pluginapi.Unhealthy
					if res.configDead {
						d.consecutiveConfigFailures = configFailureThreshold
						logrus.Errorf("Allocate rejected PCI device %s: %s; marking Unhealthy", devID, res.reason)
					} else {
						d.consecutiveConfigFailures = 0
						d.firstConfigFailureAt = time.Time{}
					}
					if liveGroup != "" && d.iommuGroup != liveGroup {
						oldGroup := d.iommuGroup
						d.iommuGroup = liveGroup
						changed = true
						if oldGroup != "" {
							logrus.Warnf("Updated IOMMU group for PCI device %s: %s -> %s", devID, oldGroup, liveGroup)
						}
					}
					d.stateSeq++
					if changed {
						dp.notifyUpdateLocked()
					}
					dp.lock.Unlock()
					return nil, fmt.Errorf("device %s failed live VFIO verification (%s)", devID, res.reason)
				}
				if d.stateSeq != seqBefore {
					dp.lock.Unlock()
					return nil, fmt.Errorf("device %s state changed during allocation in plugin %s", devID, dp.resourceName)
				}
				d.consecutiveConfigFailures = 0
				d.firstConfigFailureAt = time.Time{}
				changed := false
				if d.iommuGroup != liveGroup {
					oldGroup := d.iommuGroup
					d.iommuGroup = liveGroup
					changed = true
					if oldGroup != "" {
						logrus.Warnf("Updated IOMMU group for PCI device %s: %s -> %s", devID, oldGroup, liveGroup)
					}
				}
				if d.health != pluginapi.Healthy {
					d.health = pluginapi.Healthy
					changed = true
				}
				d.driver = vfioDriverName
				d.stateSeq++
				finalSeq := d.stateSeq
				if changed {
					dp.notifyUpdateLocked()
				}
				dp.lock.Unlock()

				selectedByDev[devID] = &verifiedAlloc{
					devID:     devID,
					gen:       gen,
					finalSeq:  finalSeq,
					liveGroup: liveGroup,
				}
				verifiedOrder = append(verifiedOrder, devID)
			}

			seenDevices[devID] = struct{}{}
			allocatedDevices = append(allocatedDevices, devID)
			if len(deviceSpecs) == 0 {
				deviceSpecs = append(deviceSpecs, &pluginapi.DeviceSpec{
					HostPath:      vfioMount,
					ContainerPath: vfioMount,
					Permissions:   "mrw",
				})
			}
			if _, exists := seenGroups[liveGroup]; !exists {
				seenGroups[liveGroup] = struct{}{}
				vfioGroupPath := filepath.Join(dp.devicePath, liveGroup)
				deviceSpecs = append(deviceSpecs, &pluginapi.DeviceSpec{
					HostPath:      vfioGroupPath,
					ContainerPath: vfioGroupPath,
					Permissions:   "mrw",
				})
			}
		}

		containerResponse.Devices = deviceSpecs
		containerResponse.Envs = map[string]string{
			resourceNameEnvVar: strings.Join(allocatedDevices, ","),
		}
		resp.ContainerResponses = append(resp.ContainerResponses, containerResponse)
	}

	// Final whole-allocation consistency check under dp.lock across all unique selected devices.
	if len(verifiedOrder) > 0 {
		dp.lock.Lock()
		for _, devID := range verifiedOrder {
			v := selectedByDev[devID]
			d, ok := dp.devices[v.devID]
			if !ok || !d.claimed || d.claimGen != v.gen || d.stateSeq != v.finalSeq ||
				d.health != pluginapi.Healthy || d.iommuGroup != v.liveGroup {
				dp.lock.Unlock()
				return nil, fmt.Errorf("device %s state changed before multi-device allocation completed in plugin %s", v.devID, dp.resourceName)
			}
		}
		dp.lock.Unlock()
	}

	logrus.Debugf("Allocate response %v", resp)
	return resp, nil
}

// GetPreferredAllocation validates claimed membership, deduplicates inputs, and clusters by IOMMU group.
func (dp *PCIDevicePlugin) GetPreferredAllocation(
	_ context.Context,
	req *pluginapi.PreferredAllocationRequest,
) (*pluginapi.PreferredAllocationResponse, error) {
	logrus.Debugf("GetPreferredAllocation request %s", req.String())

	dp.lock.Lock()
	claimedGroups := make(map[string]string, len(dp.devices))
	for addr, d := range dp.devices {
		if d.claimed {
			claimedGroups[addr] = d.iommuGroup
		}
	}
	dp.lock.Unlock()

	res := &pluginapi.PreferredAllocationResponse{
		ContainerResponses: make([]*pluginapi.ContainerPreferredAllocationResponse, 0, len(req.ContainerRequests)),
	}

	for _, containerRequest := range req.ContainerRequests {
		size := int(containerRequest.AllocationSize)
		if size < 0 {
			return nil, fmt.Errorf("invalid allocation size %d", size)
		}

		availSet := make(map[string]struct{}, len(containerRequest.AvailableDeviceIDs))
		uniqueAvail := make([]string, 0, len(containerRequest.AvailableDeviceIDs))
		for _, id := range containerRequest.AvailableDeviceIDs {
			if _, ok := claimedGroups[id]; !ok {
				return nil, fmt.Errorf("available device %s is not claimed by plugin %s", id, dp.resourceName)
			}
			if _, dup := availSet[id]; !dup {
				availSet[id] = struct{}{}
				uniqueAvail = append(uniqueAvail, id)
			}
		}

		mustSet := make(map[string]struct{}, len(containerRequest.MustIncludeDeviceIDs))
		uniqueMust := make([]string, 0, len(containerRequest.MustIncludeDeviceIDs))
		for _, id := range containerRequest.MustIncludeDeviceIDs {
			if _, ok := claimedGroups[id]; !ok {
				return nil, fmt.Errorf("must-include device %s is not claimed by plugin %s", id, dp.resourceName)
			}
			if _, ok := availSet[id]; !ok {
				return nil, fmt.Errorf("must-include device %s is not in available devices", id)
			}
			if _, dup := mustSet[id]; !dup {
				mustSet[id] = struct{}{}
				uniqueMust = append(uniqueMust, id)
			}
		}

		if len(uniqueMust) > size {
			return nil, fmt.Errorf("must-include count %d exceeds allocation size %d", len(uniqueMust), size)
		}
		if len(uniqueAvail) < size {
			return nil, fmt.Errorf("available count %d is less than allocation size %d", len(uniqueAvail), size)
		}

		sort.Strings(uniqueMust)
		selected := make([]string, 0, size)
		seen := make(map[string]struct{}, size)
		preferredGroups := make(map[string]struct{}, len(uniqueMust))
		for _, id := range uniqueMust {
			selected = append(selected, id)
			seen[id] = struct{}{}
			if grp := claimedGroups[id]; grp != "" {
				preferredGroups[grp] = struct{}{}
			}
		}

		remaining := make([]string, 0, len(uniqueAvail)-len(selected))
		for _, id := range uniqueAvail {
			if _, ok := seen[id]; !ok {
				remaining = append(remaining, id)
			}
		}

		sort.Slice(remaining, func(i, j int) bool {
			ai, aj := remaining[i], remaining[j]
			gi, gj := claimedGroups[ai], claimedGroups[aj]
			_, pi := preferredGroups[gi]
			_, pj := preferredGroups[gj]
			if pi != pj {
				return pi
			}
			if gi != gj {
				return compareIOMMUGroups(gi, gj)
			}
			return ai < aj
		})

		for _, id := range remaining {
			if len(selected) >= size {
				break
			}
			selected = append(selected, id)
		}

		res.ContainerResponses = append(res.ContainerResponses, &pluginapi.ContainerPreferredAllocationResponse{
			DeviceIDs: selected,
		})
	}

	logrus.Debugf("GetPreferredAllocation response %s", res.String())
	return res, nil
}

func compareIOMMUGroups(a, b string) bool {
	if a == "" {
		return false
	}
	if b == "" {
		return true
	}
	ai, errA := strconv.Atoi(a)
	bi, errB := strconv.Atoi(b)
	if errA == nil && errB == nil {
		return ai < bi
	}
	return a < b
}

func (dp *PCIDevicePlugin) register(epochCtx context.Context) error {
	regCtx, cancel := context.WithTimeout(epochCtx, registerTimeout)
	defer cancel()

	kubeletSock := dp.kubeletSocket
	if kubeletSock == "" {
		kubeletSock = pluginapi.KubeletSocket
	}
	conn, err := gRPCConnect(regCtx, kubeletSock, registerTimeout)
	if err != nil {
		return err
	}
	defer conn.Close()

	client := pluginapi.NewRegistrationClient(conn)
	reqt := &pluginapi.RegisterRequest{
		Version:      pluginapi.Version,
		Endpoint:     path.Base(dp.socketPath),
		ResourceName: dp.resourceName,
	}
	_, err = client.Register(regCtx, reqt)
	return err
}

// prepareSocketPathForListen removes a dead stale Unix socket only after Lstat confirms ModeSocket
// and DialTimeout fails with ECONNREFUSED/ENOENT; non-sockets, symlinks, active listeners, and
// inconclusive dial errors (timeouts/EACCES) are never unlinked.
func (dp *PCIDevicePlugin) prepareSocketPathForListen() error {
	fi, err := os.Lstat(dp.socketPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	if fi.Mode()&os.ModeSocket == 0 {
		logrus.Warnf("device plugin %s refusing to unlink non-socket path %s (mode %s)", dp.resourceName, dp.socketPath, fi.Mode())
		return fmt.Errorf("path %s is not a unix socket (mode %s)", dp.socketPath, fi.Mode())
	}
	conn, dialErr := net.DialTimeout("unix", dp.socketPath, socketActiveDialTimeout)
	if dialErr == nil {
		_ = conn.Close()
		logrus.Warnf("device plugin %s refusing to unlink active socket %s (in use by another listener)", dp.resourceName, dp.socketPath)
		return fmt.Errorf("socket %s is actively served by another listener", dp.socketPath)
	}
	if !errors.Is(dialErr, syscall.ECONNREFUSED) && !errors.Is(dialErr, os.ErrNotExist) && !errors.Is(dialErr, syscall.ENOENT) {
		logrus.Warnf("device plugin %s refusing to unlink socket %s after inconclusive dial error: %v", dp.resourceName, dp.socketPath, dialErr)
		return fmt.Errorf("socket %s probe inconclusive: %w", dp.socketPath, dialErr)
	}
	cur, statErr := os.Lstat(dp.socketPath)
	if statErr != nil {
		if errors.Is(statErr, os.ErrNotExist) {
			return nil
		}
		return statErr
	}
	if !os.SameFile(fi, cur) || cur.Mode()&os.ModeSocket == 0 {
		return fmt.Errorf("socket %s inode changed while checking stale status", dp.socketPath)
	}
	if err := os.Remove(dp.socketPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

func (dp *PCIDevicePlugin) cleanupOwnedSocket(owned os.FileInfo) error {
	if owned == nil {
		return nil
	}
	cur, err := os.Stat(dp.socketPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	if !os.SameFile(owned, cur) {
		logrus.Warnf("skipping removal of socket %s for %s: inode belongs to newer instance", dp.socketPath, dp.resourceName)
		return nil
	}
	if err := os.Remove(dp.socketPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

func (dp *PCIDevicePlugin) GetDevicePluginOptions(
	_ context.Context,
	_ *pluginapi.Empty,
) (*pluginapi.DevicePluginOptions, error) {
	return &pluginapi.DevicePluginOptions{
		PreStartRequired:                false,
		GetPreferredAllocationAvailable: true,
	}, nil
}

func (dp *PCIDevicePlugin) PreStartContainer(
	_ context.Context,
	_ *pluginapi.PreStartContainerRequest,
) (*pluginapi.PreStartContainerResponse, error) {
	return &pluginapi.PreStartContainerResponse{}, nil
}
