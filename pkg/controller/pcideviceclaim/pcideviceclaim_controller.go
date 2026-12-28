package pcideviceclaim

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"reflect"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/rancher/wrangler/pkg/relatedresource"
	"github.com/sirupsen/logrus"
	"github.com/spf13/pflag"
	"github.com/u-root/u-root/pkg/kmodule"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	v1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	kubevirtv1 "kubevirt.io/api/core/v1"
	"kubevirt.io/client-go/kubecli"

	"github.com/harvester/pcidevices/pkg/apis/devices.harvesterhci.io/v1beta1"
	"github.com/harvester/pcidevices/pkg/config"
	"github.com/harvester/pcidevices/pkg/deviceplugins"
	v1beta1gen "github.com/harvester/pcidevices/pkg/generated/controllers/devices.harvesterhci.io/v1beta1"
)

const (
	vfioPCIDriver        = "vfio-pci"
	DefaultNS            = "kubevirt"
	KubevirtCR           = "kubevirt"
	vfioPCIDriverPath    = "/sys/bus/pci/drivers/vfio-pci"
	syncGateRequeueDelay = 2 * time.Second
)

var errStaleOwnerUID = errors.New("PCIDevice ownerReference UID mismatch")

type Controller struct {
	PCIDeviceClaims v1beta1gen.PCIDeviceClaimController
}

type Handler struct {
	ctx                  context.Context
	pdcClient            v1beta1gen.PCIDeviceClaimController
	pdClient             v1beta1gen.PCIDeviceClient
	pdCache              v1beta1gen.PCIDeviceCache
	virtClient           kubecli.KubevirtClient
	nodeName             string
	syncGate             *config.InitialSyncGate
	lock                 sync.Mutex
	addrLocks            map[string]*sync.Mutex
	resourceLocks        map[string]*sync.Mutex
	devicePlugins        map[string]*deviceplugins.PCIDevicePlugin
	addrToResource       map[string]string
	permitHostDeviceFn   func(pd *v1beta1.PCIDevice) error
	attemptEnableFn      func(pd *v1beta1.PCIDevice, pdc *v1beta1.PCIDeviceClaim) error
	disablePassthroughFn func(pd *v1beta1.PCIDevice) error
	unbindDriverFn       func(addr, driver string) error
	isBoundToDriverFn    func(driverPath, addr string) bool
	pciConfigCheckFn     func(ctx context.Context, addr string, retryDelay time.Duration) (bool, error)
	startPluginFn        func(dp *deviceplugins.PCIDevicePlugin) error
}

func (h *Handler) getAddrLock(addr string) *sync.Mutex {
	h.lock.Lock()
	defer h.lock.Unlock()
	if h.addrLocks == nil {
		h.addrLocks = make(map[string]*sync.Mutex)
	}
	mu, ok := h.addrLocks[addr]
	if !ok {
		mu = &sync.Mutex{}
		h.addrLocks[addr] = mu
	}
	return mu
}

func (h *Handler) getResourceLock(resourceName string) *sync.Mutex {
	h.lock.Lock()
	defer h.lock.Unlock()
	if h.resourceLocks == nil {
		h.resourceLocks = make(map[string]*sync.Mutex)
	}
	mu, ok := h.resourceLocks[resourceName]
	if !ok {
		mu = &sync.Mutex{}
		h.resourceLocks[resourceName] = mu
	}
	return mu
}

// lockResourcesOrdered acquires per-resource mutexes in lexicographical order to prevent lock cycles.
func (h *Handler) lockResourcesOrdered(r1, r2 string) func() {
	if r1 == "" && r2 == "" {
		return func() {}
	}
	if r1 == "" || r1 == r2 {
		mu := h.getResourceLock(r2)
		mu.Lock()
		return mu.Unlock
	}
	if r2 == "" {
		mu := h.getResourceLock(r1)
		mu.Lock()
		return mu.Unlock
	}
	first, second := r1, r2
	if second < first {
		first, second = second, first
	}
	mu1 := h.getResourceLock(first)
	mu2 := h.getResourceLock(second)
	mu1.Lock()
	mu2.Lock()
	return func() {
		mu2.Unlock()
		mu1.Unlock()
	}
}

// lockForAddressMigration locks both the address's previous resource (if any) and targetResource in
// lexicographical order, re-checking addrToResource after locking so concurrent migrations serialize cleanly.
func (h *Handler) lockForAddressMigration(canonicalAddr, targetResource string) (string, func()) {
	for {
		h.lock.Lock()
		oldRes := h.addrToResource[canonicalAddr]
		h.lock.Unlock()

		unlock := h.lockResourcesOrdered(oldRes, targetResource)

		h.lock.Lock()
		curOld := h.addrToResource[canonicalAddr]
		h.lock.Unlock()
		if curOld == oldRes {
			return oldRes, unlock
		}
		unlock()
	}
}

func Register(ctx context.Context, management *config.FactoryManager) error {
	pdcClient := management.DeviceFactory.Devices().V1beta1().PCIDeviceClaim()
	pdClient := management.DeviceFactory.Devices().V1beta1().PCIDevice()

	logrus.Info("Registering PCI Device Claims controller")
	nodeName := os.Getenv(v1beta1.NodeEnvVarName)
	clientConfig := kubecli.DefaultClientConfig(&pflag.FlagSet{})
	virtClient, err := kubecli.GetKubevirtClientFromClientConfig(clientConfig)
	if err != nil {
		msg := fmt.Sprintf("cannot obtain KubeVirt client: %v", err)
		return errors.New(msg)
	}

	handler := &Handler{
		ctx:            ctx,
		pdcClient:      pdcClient,
		pdClient:       pdClient,
		pdCache:        pdClient.Cache(),
		nodeName:       nodeName,
		virtClient:     virtClient,
		syncGate:       management.InitialSyncGate,
		addrLocks:      make(map[string]*sync.Mutex),
		resourceLocks:  make(map[string]*sync.Mutex),
		devicePlugins:  make(map[string]*deviceplugins.PCIDevicePlugin),
		addrToResource: make(map[string]string),
	}

	pdcClient.OnRemove(ctx, "PCIDeviceClaimOnRemove", handler.OnRemove)
	pdcClient.OnChange(ctx, "PCIDeviceClaimReconcile", handler.reconcilePCIDeviceClaims)
	// Watch to check for updates to pcidevices. This can happen on reboot as devices are set to reflect the correct
	// driver in use by said device. This helps ensure that associated claim is reconciled to trigger rebind if needed
	relatedresource.WatchClusterScoped(ctx, "PCIDeviceToClaimReconcile", handler.OnDeviceChange, pdcClient, pdClient)
	// Defer orphan cleanup until after the node's first PCIDevice reconcile completes.
	management.RunOrphanCleanup = handler.UnbindOrphanedPCIDevices
	// Load VFIO drivers when controller starts instead of repeatedly in the reconcile loop
	loadVfioDrivers()
	return nil
}

// When a PCIDeviceClaim is removed, we need to unbind the device from the vfio-pci driver
func (h *Handler) OnRemove(_ string, pdc *v1beta1.PCIDeviceClaim) (*v1beta1.PCIDeviceClaim, error) {
	if pdc == nil || pdc.DeletionTimestamp == nil {
		return pdc, nil
	}

	// need to requeue object to ensure correct node picks up and cleanup/rebind is executed
	if pdc.Spec.NodeName != h.nodeName {
		return pdc, fmt.Errorf("controller %s cannot process claims for node %s", h.nodeName, pdc.Spec.NodeName)
	}

	// Get PCIDevice for the PCIDeviceClaim and verify node/address identity consistency.
	pd, canonicalAddr, err := h.getValidatedPCIDeviceForClaim(pdc)
	if err != nil {
		if errors.Is(err, errStaleOwnerUID) {
			logrus.Warnf("skipping host disablePassthrough for stale deleting claim %s: %v", pdc.Name, err)
			if cleanupErr := h.cleanupStaleClaimPlugin(pdc, pd); cleanupErr != nil {
				return pdc, cleanupErr
			}
			return pdc, nil
		}
		logrus.Errorf("Error getting claim's device: %s", err)
		return pdc, err
	}

	// Run debounced PCI config liveness check outside addrLock/resLock so 250ms FLR retry waits
	// never block unrelated claims sharing the resource.
	skipHostDisable := false
	if h.disablePassthroughFn == nil {
		accessible, cfgErr := h.checkPCIConfigAccessible(h.ctx, canonicalAddr, deviceplugins.DefaultPCIConfigRetryDelay)
		if cfgErr != nil && (errors.Is(cfgErr, context.Canceled) || errors.Is(cfgErr, context.DeadlineExceeded)) {
			return pdc, cfgErr
		}
		if !accessible {
			if isPCIDeviceDeadOrGone(accessible, cfgErr) {
				logrus.Warnf("skipping host vfio-pci unbind/rebind for %s (%s): PCI config space inaccessible (err=%v); device likely fallen off PCIe bus", pd.Name, canonicalAddr, cfgErr)
				skipHostDisable = true
			} else {
				return pdc, fmt.Errorf("failed checking PCI config space for %s (%s): %w", pd.Name, canonicalAddr, cfgErr)
			}
		}
	}

	addrLock := h.getAddrLock(canonicalAddr)
	addrLock.Lock()
	defer addrLock.Unlock()

	resourceName := pd.Status.ResourceName
	trackedRes, unlock := h.lockForAddressMigration(canonicalAddr, resourceName)
	unlocked := false
	releaseResLocks := func() {
		if !unlocked {
			unlocked = true
			unlock()
		}
	}
	defer releaseResLocks()

	// Re-verify PCIDevice identity after acquiring both addrLock and resource locks, immediately
	// before touching host drivers so a concurrent PCIDevice recreation during lock wait cannot
	// be mistakenly unbound.
	latestPD, latestAddr, reErr := h.getValidatedPCIDeviceForClaim(pdc)
	if reErr != nil {
		if errors.Is(reErr, errStaleOwnerUID) {
			logrus.Warnf("skipping host disablePassthrough for stale deleting claim %s after re-check under locks: %v", pdc.Name, reErr)
			releaseResLocks()
			if cleanupErr := h.cleanupStaleClaimPluginLocked(pdc, latestPD, canonicalAddr); cleanupErr != nil {
				return pdc, cleanupErr
			}
			return pdc, nil
		}
		logrus.Errorf("Error re-verifying claim's device under locks: %s", reErr)
		return pdc, reErr
	}
	if latestAddr != canonicalAddr {
		return pdc, fmt.Errorf("PCIDevice address for claim %s changed from %q to %q while waiting for locks", pdc.Name, canonicalAddr, latestAddr)
	}
	if latestPD.Status.ResourceName != resourceName {
		return pdc, fmt.Errorf("PCIDevice resourceName for claim %s changed from %q to %q while waiting for locks", pdc.Name, resourceName, latestPD.Status.ResourceName)
	}
	pd = latestPD

	pdNorm := pd.DeepCopy()
	pdNorm.Status.Address = canonicalAddr
	pdcNorm := pdc.DeepCopy()
	pdcNorm.Spec.Address = canonicalAddr

	// Disable PCI Passthrough by unbinding from the vfio-pci device driver
	if h.disablePassthroughFn != nil {
		err = h.disablePassthroughFn(pdNorm)
	} else if !skipHostDisable {
		err = h.disablePassthrough(pdNorm)
	}
	if err != nil {
		return pdc, err
	}

	removeFromPlugin := func(res string) error {
		if res == "" {
			return nil
		}
		h.lock.Lock()
		dp := deviceplugins.Find(res, h.devicePlugins)
		h.lock.Unlock()
		if dp == nil {
			return nil
		}
		if err := dp.RemoveDevice(pdNorm, pdcNorm); err != nil {
			return err
		}
		if dp.ActiveClaimCount() == 0 {
			h.lock.Lock()
			delete(h.devicePlugins, res)
			h.lock.Unlock()
			if err := dp.Stop(); err != nil {
				return err
			}
		}
		return nil
	}

	if err := removeFromPlugin(resourceName); err != nil {
		return pdc, err
	}
	if trackedRes != "" && trackedRes != resourceName {
		if err := removeFromPlugin(trackedRes); err != nil {
			return pdc, err
		}
	}
	h.lock.Lock()
	delete(h.addrToResource, canonicalAddr)
	h.lock.Unlock()

	return pdc, nil
}

func loadVfioDrivers() {
	for _, driver := range []string{"vfio-pci", "vfio_iommu_type1"} {
		logrus.Infof("Loading driver %s", driver)
		if err := kmodule.Probe(driver, ""); err != nil {
			logrus.Error(err)
		}
	}
}

func bindDeviceToVFIOPCIDriver(pd *v1beta1.PCIDevice) error {
	if deviceBoundToDriver(vfioPCIDriverPath, pd.Status.Address) {
		return nil
	}

	vendorID := pd.Status.VendorID
	deviceID := pd.Status.DeviceID
	id := fmt.Sprintf("%s %s", vendorID, deviceID)
	logrus.Infof("Binding device %s [%s] to vfio-pci", pd.Name, id)

	newIDFile, err := os.OpenFile("/sys/bus/pci/drivers/vfio-pci/new_id", os.O_WRONLY, 0200)
	if err != nil {
		return fmt.Errorf("error opening new_id file: %v", err)
	}
	defer newIDFile.Close()
	_, err = newIDFile.WriteString(id)
	if err != nil && !os.IsExist(err) {
		return fmt.Errorf("error writing to new_id file: %v", err)
	}

	logrus.Infof("Binding device %s vfio-pci", pd.Status.Address)
	file, err := os.OpenFile("/sys/bus/pci/drivers/vfio-pci/bind", os.O_WRONLY, 0200)
	if err != nil {
		return fmt.Errorf("error opening bind file: %s", err)
	}
	_, err = file.WriteString(pd.Status.Address)
	if err != nil {
		file.Close()
		return fmt.Errorf("error writing to bind file: %s", err)
	}
	file.Close()

	if !deviceBoundToDriver(vfioPCIDriverPath, pd.Status.Address) {
		return fmt.Errorf("no device %s found at /sys/bus/pci/drivers/vfio-pci", pd.Status.Address)
	}
	return nil
}

// Enabling passthrough for a PCI Device requires two steps:
// 1. Bind the device to the vfio-pci driver in the host
// 2. Add device to DevicePlugin so KubeVirt will recognize it
func (h *Handler) enablePassthrough(pd *v1beta1.PCIDevice) error {
	err := bindDeviceToVFIOPCIDriver(pd)
	if err != nil {
		return err
	}
	pdCopy := pd.DeepCopy()
	pdCopy.Status.KernelDriverInUse = vfioPCIDriver
	_, err = h.pdClient.UpdateStatus(pdCopy)
	return err
}

// disablePassthrough will unbind and bind device to the original driver.
// Runs a zero-sleep PCI config re-check under caller locks (debounced retry runs outside locks in OnRemove).
// Permanent read/absence errors (ENOENT/ENODEV/EIO/EOF) skip host unbind cleanly; an unconfirmed
// zero-sleep 0xffff/0x0000 (possible transient FLR starting during lock wait) returns a retryable error
// so OnRemove requeues for outside-lock debounced confirmation before releasing the Claim finalizer.
func (h *Handler) disablePassthrough(pd *v1beta1.PCIDevice) error {
	accessible, cfgErr := h.checkPCIConfigAccessible(h.ctx, pd.Status.Address, 0)
	if cfgErr != nil && (errors.Is(cfgErr, context.Canceled) || errors.Is(cfgErr, context.DeadlineExceeded)) {
		return cfgErr
	}
	if !accessible {
		if cfgErr == nil {
			return fmt.Errorf("PCI config space for %s (%s) transiently returned invalid vendor ID under lock; requeuing for debounced confirmation", pd.Name, pd.Status.Address)
		}
		if isPCIDeviceDeadOrGone(accessible, cfgErr) {
			logrus.Warnf("skipping host vfio-pci unbind/rebind for %s (%s): PCI config space inaccessible (err=%v); device likely fallen off PCIe bus", pd.Name, pd.Status.Address, cfgErr)
			return nil
		}
		return fmt.Errorf("failed checking PCI config space for %s (%s): %w", pd.Name, pd.Status.Address, cfgErr)
	}

	err := unbindDeviceFromDriver(pd.Status.Address, vfioPCIDriver)
	if err != nil {
		return fmt.Errorf("failed unbinding driver: (%s)", err)
	}

	return h.bindDeviceToOriginalDriver(pd)
}

func (h *Handler) isDeviceBoundToDriver(driverPath, addr string) bool {
	if h.isBoundToDriverFn != nil {
		return h.isBoundToDriverFn(driverPath, addr)
	}
	return deviceBoundToDriver(driverPath, addr)
}

func (h *Handler) checkPCIConfigAccessible(ctx context.Context, addr string, retryDelay time.Duration) (bool, error) {
	if h.pciConfigCheckFn != nil {
		return h.pciConfigCheckFn(ctx, addr, retryDelay)
	}
	return deviceplugins.CheckPCIConfigAccessibleWithRetry(
		ctx,
		deviceplugins.DefaultPCIBasePath,
		addr,
		retryDelay,
	)
}

func isPCIDeviceDeadOrGone(accessible bool, err error) bool {
	if accessible {
		return false
	}
	if err == nil {
		return true
	}
	return errors.Is(err, os.ErrNotExist) ||
		errors.Is(err, syscall.ENODEV) ||
		errors.Is(err, syscall.EIO) ||
		errors.Is(err, io.EOF) ||
		errors.Is(err, io.ErrUnexpectedEOF)
}

// This function unbinds the device with PCI Address addr from the given driver
// NOTE: this function assumes that addr is on THIS NODE, only call for PCI addrs on this node
func unbindDeviceFromDriver(addr string, driver string) error {
	driverPath := fmt.Sprintf("/sys/bus/pci/drivers/%s", driver)
	// Check if device at addr is already bound to driver
	if !deviceBoundToDriver(driverPath, addr) {
		return nil
	}
	path := fmt.Sprintf("%s/unbind", driverPath)
	file, err := os.OpenFile(path, os.O_WRONLY, 0200)
	if err != nil {
		return err
	}
	defer file.Close()
	_, err = file.WriteString(addr)
	if err != nil {
		return err
	}

	if deviceBoundToDriver(driverPath, addr) {
		return fmt.Errorf("device still bound to driver, will check again")
	}
	return nil
}

func pciDeviceIsClaimed(pd *v1beta1.PCIDevice, pdcs *v1beta1.PCIDeviceClaimList, nodeName string) bool {
	if pdcs == nil {
		return false
	}
	slice := make([]*v1beta1.PCIDeviceClaim, len(pdcs.Items))
	for i := range pdcs.Items {
		slice[i] = &pdcs.Items[i]
	}
	return pciDeviceIsClaimedSlice(pd, slice, nodeName)
}

func pciDeviceIsClaimedSlice(pd *v1beta1.PCIDevice, pdcs []*v1beta1.PCIDeviceClaim, nodeName string) bool {
	if pd == nil || pd.Status.NodeName != nodeName {
		return false
	}
	for _, pdc := range pdcs {
		if pdc == nil {
			continue
		}
		if pdc.Spec.NodeName != "" && pdc.Spec.NodeName != nodeName {
			continue
		}
		for _, owner := range pdc.OwnerReferences {
			if owner.Kind != "" && owner.Kind != "PCIDevice" {
				continue
			}
			if owner.Name == pd.Name || (pd.UID != "" && owner.UID == pd.UID) {
				return true
			}
		}
		if pdc.Spec.NodeName == nodeName && pdc.Spec.Address != "" && pdc.Spec.Address == pd.Status.Address {
			return true
		}
	}
	return false
}

func claimMatchesDevice(v *v1beta1.PCIDeviceClaim, pd *v1beta1.PCIDevice) bool {
	for _, owner := range v.GetOwnerReferences() {
		if owner.Kind != "" && owner.Kind != "PCIDevice" {
			continue
		}
		if owner.Name == pd.Name || (pd.UID != "" && owner.UID == pd.UID) {
			return true
		}
	}
	return v.Spec.Address != "" && v.Spec.Address == pd.Status.Address
}

// A PCI Device is considered orphaned if it is bound to vfio-pci,
// but has no PCIDeviceClaim. The assumption is that this controller
// will manage all PCI passthrough, and consider orphaned devices invalid
func getOrphanedPCIDevices(
	pdcs *v1beta1.PCIDeviceClaimList,
	pds *v1beta1.PCIDeviceList, nodeName string) (*v1beta1.PCIDeviceList, error) {
	pdsOrphaned := v1beta1.PCIDeviceList{}
	for i := range pds.Items {
		pd := pds.Items[i] // fix G601: Implicit memory aliasing in for loop. (gosec)
		isVfioPci := pd.Status.KernelDriverInUse == "vfio-pci"
		isOnThisNode := nodeName == pd.Status.NodeName
		if isVfioPci && isOnThisNode && !pciDeviceIsClaimed(&pd, pdcs, nodeName) {
			pdsOrphaned.Items = append(pdsOrphaned.Items, *pd.DeepCopy())
		}
	}
	return &pdsOrphaned, nil
}

func (h *Handler) reconcilePCIDeviceClaims(_ string, pdc *v1beta1.PCIDeviceClaim) (*v1beta1.PCIDeviceClaim, error) {
	if pdc == nil || pdc.DeletionTimestamp != nil || (pdc.Spec.NodeName != h.nodeName) {
		return pdc, nil
	}
	if h.syncGate != nil && !h.syncGate.IsReady() {
		logrus.Debugf("deferring PCIDeviceClaim %s reconcile until initial PCIDevice sync completes", pdc.Name)
		if h.pdcClient != nil {
			h.pdcClient.EnqueueAfter(pdc.Name, syncGateRequeueDelay)
		}
		return pdc, nil
	}

	pdcCopy := pdc.DeepCopy()
	// Get the PCIDevice object for the PCIDeviceClaim and validate node/address identity.
	pd, canonicalAddr, err := h.getValidatedPCIDeviceForClaim(pdc)
	if err != nil || pd == nil {
		return pdc, err
	}
	pdNorm := pd.DeepCopy()
	pdNorm.Status.Address = canonicalAddr
	pdcCopy.Spec.Address = canonicalAddr

	// Run debounced PCI config liveness check outside addrLock/resLock when host bind will be needed.
	if h.attemptEnableFn == nil && !h.isDeviceBoundToDriver(vfioPCIDriverPath, canonicalAddr) {
		accessible, cfgErr := h.checkPCIConfigAccessible(h.ctx, canonicalAddr, deviceplugins.DefaultPCIConfigRetryDelay)
		if !accessible {
			if cfgErr != nil {
				return pdc, fmt.Errorf("refusing to enable passthrough for %s (%s): PCI config space check failed: %w", pdNorm.Name, canonicalAddr, cfgErr)
			}
			return pdc, fmt.Errorf("refusing to enable passthrough for %s (%s): PCI config space returned invalid vendor ID (device likely fallen off PCIe bus)", pdNorm.Name, canonicalAddr)
		}
	}

	resourceName := pdNorm.Status.ResourceName
	addrLock := h.getAddrLock(canonicalAddr)
	addrLock.Lock()
	defer addrLock.Unlock()
	oldResource, unlock := h.lockForAddressMigration(canonicalAddr, resourceName)
	defer unlock()

	if h.permitHostDeviceFn != nil {
		err = h.permitHostDeviceFn(pdNorm)
	} else {
		err = h.permitHostDeviceInKubeVirt(pdNorm)
	}
	if err != nil {
		return pdc, fmt.Errorf("error updating kubevirt CR: %v", err)
	}

	// Enable PCI Passthrough on the device by binding it to vfio-pci driver
	if h.attemptEnableFn != nil {
		err = h.attemptEnableFn(pdNorm, pdcCopy)
	} else {
		err = h.attemptToEnablePassthrough(pdNorm, pdcCopy)
	}
	if err != nil {
		return pdc, err
	}

	// If the device's resourceName changed (e.g. pci.ids update), cleanly migrate it out of the old plugin first.
	if oldResource != "" && oldResource != resourceName {
		h.lock.Lock()
		oldDP := deviceplugins.Find(oldResource, h.devicePlugins)
		h.lock.Unlock()
		if oldDP != nil {
			if remErr := oldDP.RemoveDevice(pdNorm, pdcCopy); remErr != nil {
				return pdc, remErr
			}
			if oldDP.ActiveClaimCount() == 0 {
				h.lock.Lock()
				delete(h.devicePlugins, oldResource)
				h.lock.Unlock()
				if stopErr := oldDP.Stop(); stopErr != nil {
					return pdc, stopErr
				}
			}
		}
		h.lock.Lock()
		delete(h.addrToResource, canonicalAddr)
		h.lock.Unlock()
	}

	h.lock.Lock()
	dp := deviceplugins.Find(resourceName, h.devicePlugins)
	h.lock.Unlock()

	var ready bool
	if dp == nil {
		dp, ready, err = h.createDevicePlugin(pdNorm, pdcCopy)
		if err != nil {
			return pdc, err
		}
	} else {
		ready, err = dp.AddDevice(pdNorm, pdcCopy)
		if !dp.Started() {
			if startErr := h.startDevicePlugin(dp); startErr != nil {
				return pdc, startErr
			}
		}
		if err != nil {
			return pdc, err
		}
	}
	if dp != nil {
		h.lock.Lock()
		if h.addrToResource == nil {
			h.addrToResource = make(map[string]string)
		}
		h.addrToResource[canonicalAddr] = resourceName
		h.lock.Unlock()
	}
	if !ready {
		return pdc, fmt.Errorf("device %s for claim %s is not ready in live VFIO yet", canonicalAddr, pdc.Name)
	}

	if !pdcCopy.Status.PassthroughEnabled {
		pdcCopy.Status.PassthroughEnabled = true
		pdcCopy.Status.KernelDriverToUnbind = pdNorm.Status.KernelDriverInUse
		return h.pdcClient.UpdateStatus(pdcCopy)
	}

	return pdc, nil
}

func (h *Handler) createDevicePlugin(
	pd *v1beta1.PCIDevice,
	pdc *v1beta1.PCIDeviceClaim,
) (*deviceplugins.PCIDevicePlugin, bool, error) {
	resourceName := pd.Status.ResourceName
	logrus.Infof("Creating DevicePlugin: %s", resourceName)
	dp, ready, err := deviceplugins.Create(h.ctx, resourceName, pd, pdc)
	if err != nil {
		return nil, false, err
	}
	if dp != nil {
		h.lock.Lock()
		if h.devicePlugins == nil {
			h.devicePlugins = make(map[string]*deviceplugins.PCIDevicePlugin)
		}
		h.devicePlugins[resourceName] = dp
		h.lock.Unlock()
		if err := h.startDevicePlugin(dp); err != nil {
			return dp, false, err
		}
	}
	return dp, ready, nil
}

func (h *Handler) permitHostDeviceInKubeVirt(pd *v1beta1.PCIDevice) error {
	logrus.Infof("Adding %s to KubeVirt list of permitted devices", pd.Name)
	kv, err := h.virtClient.KubeVirt(DefaultNS).Get(KubevirtCR, &v1.GetOptions{})
	if err != nil {
		msg := fmt.Sprintf("cannot obtain KubeVirt CR: %v", err)
		return errors.New(msg)
	}

	kvCopy := reconcileKubevirtCR(kv, pd)
	if !reflect.DeepEqual(kv.Spec.Configuration.PermittedHostDevices, kvCopy.Spec.Configuration.PermittedHostDevices) {
		_, err := h.virtClient.KubeVirt(DefaultNS).Update(kvCopy)
		return err
	}

	return nil
}

func reconcileKubevirtCR(kvObj *kubevirtv1.KubeVirt, pd *v1beta1.PCIDevice) *kubevirtv1.KubeVirt {
	kv := kvObj.DeepCopy()
	if kv.Spec.Configuration.PermittedHostDevices == nil {
		kv.Spec.Configuration.PermittedHostDevices = &kubevirtv1.PermittedHostDevices{
			PciHostDevices: []kubevirtv1.PciHostDevice{},
		}
	}
	permittedPCIDevices := kv.Spec.Configuration.PermittedHostDevices.PciHostDevices
	resourceName := pd.Status.ResourceName
	// check if device is currently permitted
	devPermitted := false
	for i := range permittedPCIDevices {
		if permittedPCIDevices[i].ResourceName == resourceName {
			if !permittedPCIDevices[i].ExternalResourceProvider {
				permittedPCIDevices[i].ExternalResourceProvider = true
			}
			devPermitted = true
			break
		}
	}

	if !devPermitted {
		vendorID := pd.Status.VendorID
		deviceID := pd.Status.DeviceID
		devToPermit := kubevirtv1.PciHostDevice{
			PCIVendorSelector:        fmt.Sprintf("%s:%s", vendorID, deviceID),
			ResourceName:             resourceName,
			ExternalResourceProvider: true,
		}
		kv.Spec.Configuration.PermittedHostDevices.PciHostDevices = append(permittedPCIDevices, devToPermit)
	}
	return kv
}

func validateClaimDeviceBinding(pd *v1beta1.PCIDevice, pdc *v1beta1.PCIDeviceClaim) (string, error) {
	if pd == nil || pdc == nil {
		return "", errors.New("PCIDevice or PCIDeviceClaim is nil")
	}
	if pd.Status.NodeName == "" || pdc.Spec.NodeName == "" || pd.Status.NodeName != pdc.Spec.NodeName {
		return "", fmt.Errorf("PCIDevice %s node %q does not match claim %s node %q", pd.Name, pd.Status.NodeName, pdc.Name, pdc.Spec.NodeName)
	}
	pdAddr := strings.TrimSpace(pd.Status.Address)
	pdcAddr := strings.TrimSpace(pdc.Spec.Address)
	if pdAddr == "" || pdcAddr == "" || pdAddr != pdcAddr {
		return "", fmt.Errorf("PCIDevice %s address %q does not match claim %s address %q", pd.Name, pdAddr, pdc.Name, pdcAddr)
	}
	for _, owner := range pdc.OwnerReferences {
		if owner.Kind != "" && owner.Kind != "PCIDevice" {
			continue
		}
		if owner.Name == pd.Name && owner.UID != "" && pd.UID != owner.UID {
			return "", fmt.Errorf("%w: PCIDevice %s UID %q does not match claim %s ownerReference UID %q", errStaleOwnerUID, pd.Name, pd.UID, pdc.Name, owner.UID)
		}
	}
	return pdAddr, nil
}

func (h *Handler) getValidatedPCIDeviceForClaim(pdc *v1beta1.PCIDeviceClaim) (*v1beta1.PCIDevice, string, error) {
	pd, err := h.getPCIDeviceForClaim(pdc)
	if err != nil {
		return nil, "", err
	}
	canonicalAddr, err := validateClaimDeviceBinding(pd, pdc)
	if err != nil {
		return pd, "", err
	}
	return pd, canonicalAddr, nil
}

// cleanupStaleClaimPlugin removes residual plugin registration for a stale deleting claim whose
// owner PCIDevice was recreated, without unbinding the recreated host device and only when no
// other active claim on this node holds the same PCI address.
func (h *Handler) cleanupStaleClaimPlugin(pdc *v1beta1.PCIDeviceClaim, pd *v1beta1.PCIDevice) error {
	addr := strings.TrimSpace(pdc.Spec.Address)
	if addr == "" && pd != nil {
		addr = strings.TrimSpace(pd.Status.Address)
	}
	if addr == "" {
		return nil
	}

	addrLock := h.getAddrLock(addr)
	addrLock.Lock()
	defer addrLock.Unlock()
	return h.cleanupStaleClaimPluginLocked(pdc, pd, addr)
}

func (h *Handler) cleanupStaleClaimPluginLocked(pdc *v1beta1.PCIDeviceClaim, pd *v1beta1.PCIDevice, addr string) error {
	if h.pdcClient != nil {
		claims, err := h.pdcClient.Cache().List(labels.Everything())
		if err != nil {
			return fmt.Errorf("failed listing cached claims while cleaning stale claim %s: %w", pdc.Name, err)
		}
		for _, other := range claims {
			if other == nil || other.Name == pdc.Name || other.DeletionTimestamp != nil {
				continue
			}
			if other.Spec.NodeName == h.nodeName && strings.TrimSpace(other.Spec.Address) == addr {
				return nil
			}
		}
	}

	targetRes := ""
	if pd != nil {
		targetRes = pd.Status.ResourceName
	}
	trackedRes, unlockRes := h.lockForAddressMigration(addr, targetRes)
	defer unlockRes()

	pdcNorm := pdc.DeepCopy()
	pdcNorm.Spec.Address = addr
	removeRes := func(res string) error {
		if res == "" {
			return nil
		}
		h.lock.Lock()
		dp := deviceplugins.Find(res, h.devicePlugins)
		h.lock.Unlock()
		if dp == nil {
			return nil
		}
		if err := dp.RemoveDevice(nil, pdcNorm); err != nil {
			return err
		}
		if dp.ActiveClaimCount() == 0 {
			h.lock.Lock()
			delete(h.devicePlugins, res)
			h.lock.Unlock()
			if err := dp.Stop(); err != nil {
				return err
			}
		}
		return nil
	}

	if err := removeRes(trackedRes); err != nil {
		return err
	}
	if targetRes != "" && targetRes != trackedRes {
		if err := removeRes(targetRes); err != nil {
			return err
		}
	}
	h.lock.Lock()
	delete(h.addrToResource, addr)
	h.lock.Unlock()
	return nil
}

func (h *Handler) getPCIDeviceForClaim(pdc *v1beta1.PCIDeviceClaim) (*v1beta1.PCIDevice, error) {
	if pdc == nil {
		return nil, errors.New("PCIDeviceClaim is nil")
	}
	name := ""
	for _, owner := range pdc.OwnerReferences {
		if (owner.Kind == "" || owner.Kind == "PCIDevice") && owner.Name != "" {
			name = owner.Name
			break
		}
	}
	if name == "" && pdc.Spec.Address != "" && pdc.Spec.NodeName != "" {
		name = v1beta1.PCIDeviceNameForHostname(pdc.Spec.Address, pdc.Spec.NodeName)
	}
	if name == "" {
		return nil, fmt.Errorf("cannot find PCIDevice that owns %s", pdc.Name)
	}
	pd, err := h.pdClient.Get(name, metav1.GetOptions{})
	if err != nil {
		logrus.Errorf("error getting claim's device %s: %v", name, err)
		return nil, err
	}
	return pd, nil
}

func (h *Handler) startDevicePlugin(dp *deviceplugins.PCIDevicePlugin) error {
	if dp == nil || dp.Started() {
		return nil
	}
	if h.startPluginFn != nil {
		return h.startPluginFn(dp)
	}
	dp.StartAsync(h.ctx)
	return nil
}

func (h *Handler) attemptToEnablePassthrough(pd *v1beta1.PCIDevice, pdc *v1beta1.PCIDeviceClaim) error {
	if !h.isDeviceBoundToDriver(vfioPCIDriverPath, pd.Status.Address) {
		// Fresh zero-sleep PCI config re-check under caller locks immediately before touching host drivers.
		accessible, cfgErr := h.checkPCIConfigAccessible(h.ctx, pd.Status.Address, 0)
		if !accessible {
			if cfgErr != nil {
				return fmt.Errorf("refusing to enable passthrough for %s (%s): PCI config space check failed: %w", pd.Name, pd.Status.Address, cfgErr)
			}
			return fmt.Errorf("refusing to enable passthrough for %s (%s): PCI config space returned invalid vendor ID (device likely fallen off PCIe bus)", pd.Name, pd.Status.Address)
		}

		logrus.Infof("Enabling passthrough for PDC: %s", pdc.Name)
		// Only unbind from driver is a driver is currently in use
		if strings.TrimSpace(pd.Status.KernelDriverInUse) != "" {
			err := unbindDeviceFromDriver(pd.Status.Address, pd.Status.KernelDriverInUse)
			if err != nil {
				return err
			}
		}

		originalDriver, ok := pd.Annotations[v1beta1.PciDeviceDriver]
		if ok {
			err := unbindDeviceFromDriver(pd.Status.Address, originalDriver)
			if err != nil {
				return err
			}
		}
		// Enable PCI Passthrough by binding the device to the vfio-pci driver
		err := h.enablePassthrough(pd)
		if err != nil {
			return err
		}
	}

	return nil
}

// UnbindOrphanedPCIDevices runs after the first PCIDevice sync under a bounded cancellable ctx,
// reads informer caches preferentially, skips devices that failed sync, and re-checks both ctx
// cancellation and claim ownership under addrLock -> resLock before unbinding from vfio-pci.
func (h *Handler) UnbindOrphanedPCIDevices(ctx context.Context, failedAddrs map[string]bool) {
	if ctx != nil && ctx.Err() != nil {
		return
	}

	var pds []*v1beta1.PCIDevice
	if h.pdClient != nil {
		opts := metav1.ListOptions{LabelSelector: fmt.Sprintf("nodename=%s", h.nodeName)}
		timeoutSec := int64(10)
		if ctx != nil {
			if deadline, ok := ctx.Deadline(); ok {
				remSec := int64(time.Until(deadline).Seconds())
				if remSec < 1 {
					remSec = 1
				} else if remSec > 10 {
					remSec = 10
				}
				timeoutSec = remSec
			}
		}
		opts.TimeoutSeconds = &timeoutSec

		type listResult struct {
			list *v1beta1.PCIDeviceList
			err  error
		}
		listCh := make(chan listResult, 1)
		go func() {
			pdList, err := h.pdClient.List(opts)
			listCh <- listResult{list: pdList, err: err}
		}()

		var pdList *v1beta1.PCIDeviceList
		if ctx != nil {
			select {
			case <-ctx.Done():
				logrus.Warnf("orphan cleanup aborted while listing PCIDevices on %s: %v", h.nodeName, ctx.Err())
				return
			case res := <-listCh:
				if res.err != nil {
					logrus.Warnf("orphan cleanup skipped: failed listing PCIDevices on %s: %v", h.nodeName, res.err)
					return
				}
				pdList = res.list
			}
		} else {
			res := <-listCh
			if res.err != nil {
				logrus.Warnf("orphan cleanup skipped: failed listing PCIDevices on %s: %v", h.nodeName, res.err)
				return
			}
			pdList = res.list
		}
		pds = make([]*v1beta1.PCIDevice, len(pdList.Items))
		for i := range pdList.Items {
			pds[i] = &pdList.Items[i]
		}
	} else if h.pdCache != nil {
		cachedPDs, err := h.pdCache.List(labels.Everything())
		if err != nil {
			logrus.Warnf("orphan cleanup skipped: failed listing cached PCIDevices on %s: %v", h.nodeName, err)
			return
		}
		pds = cachedPDs
	} else {
		return
	}

	pdcs, err := h.pdcClient.Cache().List(labels.Everything())
	if err != nil {
		logrus.Warnf("orphan cleanup skipped: failed listing cached PCIDeviceClaims on %s: %v", h.nodeName, err)
		return
	}

	unbindFn := h.unbindDriverFn
	if unbindFn == nil {
		unbindFn = unbindDeviceFromDriver
	}

	for _, pd := range pds {
		if ctx != nil && ctx.Err() != nil {
			logrus.Warnf("orphan cleanup aborted on %s: %v", h.nodeName, ctx.Err())
			return
		}
		if pd == nil || pd.Status.NodeName != h.nodeName || pd.Status.KernelDriverInUse != vfioPCIDriver {
			continue
		}
		canonicalAddr := strings.TrimSpace(pd.Status.Address)
		if canonicalAddr == "" {
			continue
		}
		if failedAddrs[canonicalAddr] {
			logrus.Warnf("orphan cleanup skipping %s (%s): failed initial PCIDevice sync", pd.Name, canonicalAddr)
			continue
		}
		if pciDeviceIsClaimedSlice(pd, pdcs, h.nodeName) {
			continue
		}

		// Debounced check outside locks avoids sleeping under addrLock/resLock.
		accessible, cfgErr := h.checkPCIConfigAccessible(ctx, canonicalAddr, deviceplugins.DefaultPCIConfigRetryDelay)
		if errors.Is(cfgErr, context.Canceled) || errors.Is(cfgErr, context.DeadlineExceeded) || (ctx != nil && ctx.Err() != nil) {
			logrus.Warnf("orphan cleanup aborted while checking PCI config for %s (%s): %v", pd.Name, canonicalAddr, cfgErr)
			return
		}
		if !accessible {
			logrus.Warnf("orphan cleanup skipping %s (%s): PCI config space inaccessible (err=%v); refusing vfio-pci unbind on fallen-off-bus device", pd.Name, canonicalAddr, cfgErr)
			continue
		}

		// Lock order: addrLock -> resLock (matching reconcilePCIDeviceClaims and OnRemove).
		addrLock := h.getAddrLock(canonicalAddr)
		addrLock.Lock()
		resLock := h.getResourceLock(pd.Status.ResourceName)
		resLock.Lock()

		if ctx != nil && ctx.Err() != nil {
			resLock.Unlock()
			addrLock.Unlock()
			logrus.Warnf("orphan cleanup aborted before unbinding %s (%s): %v", pd.Name, canonicalAddr, ctx.Err())
			return
		}
		latestPDCs, cacheErr := h.pdcClient.Cache().List(labels.Everything())
		if cacheErr != nil {
			logrus.Warnf("orphan cleanup skipping %s (%s): failed re-checking claim cache: %v", pd.Name, canonicalAddr, cacheErr)
			resLock.Unlock()
			addrLock.Unlock()
			continue
		}
		if !pciDeviceIsClaimedSlice(pd, latestPDCs, h.nodeName) && (ctx == nil || ctx.Err() == nil) {
			// Fresh zero-sleep liveness re-check under locks immediately before unbind to close lock-wait TOCTOU.
			liveOK, liveErr := h.checkPCIConfigAccessible(ctx, canonicalAddr, 0)
			if errors.Is(liveErr, context.Canceled) || errors.Is(liveErr, context.DeadlineExceeded) || (ctx != nil && ctx.Err() != nil) {
				resLock.Unlock()
				addrLock.Unlock()
				logrus.Warnf("orphan cleanup aborted during in-lock PCI config check for %s (%s): %v", pd.Name, canonicalAddr, liveErr)
				return
			}
			if !liveOK {
				logrus.Warnf("orphan cleanup skipping %s (%s) after in-lock PCI config re-check (err=%v)", pd.Name, canonicalAddr, liveErr)
			} else if unbindErr := unbindFn(canonicalAddr, vfioPCIDriver); unbindErr != nil {
				logrus.Warnf("orphan cleanup failed unbinding %s (%s) from %s: %v", pd.Name, canonicalAddr, vfioPCIDriver, unbindErr)
			}
		}
		resLock.Unlock()
		addrLock.Unlock()
	}
}

// OnDeviceChange watches local PCIDevice updates and enqueues matching PCIDeviceClaims when the
// driver is not vfio-pci, the device is not claimed in its plugin, or its IOMMU group drifted.
func (h *Handler) OnDeviceChange(_ string, _ string, obj runtime.Object) ([]relatedresource.Key, error) {
	pd, ok := obj.(*v1beta1.PCIDevice)
	if !ok || pd == nil || pd.Status.NodeName != h.nodeName {
		return nil, nil
	}

	pdcList, err := h.pdcClient.Cache().List(labels.Everything())
	if err != nil {
		return nil, fmt.Errorf("error listing PCIDeviceClaims from cache during device watch: %v", err)
	}

	var matched []relatedresource.Key
	for _, v := range pdcList {
		if v == nil || v.Spec.NodeName != h.nodeName {
			continue
		}
		if claimMatchesDevice(v, pd) {
			matched = append(matched, relatedresource.NewKey(v.Namespace, v.Name))
		}
	}
	if len(matched) == 0 {
		return nil, nil
	}

	h.lock.Lock()
	dp := deviceplugins.Find(pd.Status.ResourceName, h.devicePlugins)
	h.lock.Unlock()

	cachedGroup, claimed := "", false
	if dp != nil {
		cachedGroup, claimed = dp.GetCachedIOMMUGroup(pd.Status.Address)
	}
	if pd.Status.KernelDriverInUse != vfioPCIDriver || !claimed || cachedGroup != pd.Status.IOMMUGroup {
		return matched, nil
	}
	return nil, nil
}

func (h *Handler) bindDeviceToOriginalDriver(pd *v1beta1.PCIDevice) error {
	address := pd.Status.Address
	orgDriver, ok := pd.Annotations[v1beta1.PciDeviceDriver]

	if !ok {
		logrus.Infof("no annotation %s found for original device driver on pcidevice %s, ignoring bind to original driver", v1beta1.PciDeviceDriver, pd.Name)
		return nil
	}

	if orgDriver == "" {
		logrus.Debugf("no original driver present on pcidevice: %s", pd.Name)
		return nil
	}

	logrus.Debugf("Binding device %s [%s] to %s", pd.Name, address, orgDriver)
	file, err := os.OpenFile(fmt.Sprintf("/sys/bus/pci/drivers/%s/bind", orgDriver), os.O_WRONLY, 0200)
	if err != nil {
		logrus.Errorf("Error opening bind file: %s", err)
		return err
	}
	_, err = file.WriteString(address)
	if err != nil {
		logrus.Errorf("Error writing to bind file: %s", err)
		file.Close()
		return err
	}
	file.Close()
	pdCopy := pd.DeepCopy()

	// update to reflect the original driver
	pdCopy.Status.KernelDriverInUse = orgDriver
	_, err = h.pdClient.UpdateStatus(pdCopy)
	return err
}

func deviceBoundToDriver(driverPath string, pciAddress string) bool {
	_, err := os.Stat(fmt.Sprintf("%s/%s", driverPath, pciAddress))
	return err == nil
}
