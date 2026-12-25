package deviceplugins

import (
	"context"
	"fmt"
	"strings"

	"github.com/sirupsen/logrus"
	pluginapi "k8s.io/kubelet/pkg/apis/deviceplugin/v1beta1"

	"github.com/harvester/pcidevices/pkg/apis/devices.harvesterhci.io/v1beta1"
)

// Find looks up a PCIDevicePlugin by resourceName.
func Find(resourceName string, dps map[string]*PCIDevicePlugin) *PCIDevicePlugin {
	if dps == nil {
		return nil
	}
	return dps[resourceName]
}

// Create probes live VFIO state for pd and creates a PCIDevicePlugin when an IOMMU group exists.
// Returns (nil, false, err) when live IOMMU group is absent so the caller does not store/start it.
func Create(
	ctx context.Context,
	resourceName string,
	pd *v1beta1.PCIDevice,
	pdc *v1beta1.PCIDeviceClaim,
) (*PCIDevicePlugin, bool, error) {
	addr, err := resolveClaimAddress(pd, pdc)
	if err != nil {
		return nil, false, err
	}
	handler := getHandler()
	dp := newPCIDevicePluginWithHandler(ctx, nil, resourceName, handler)

	liveGroup, ready, reason := dp.probeLiveVFIO(addr)
	if liveGroup == "" {
		return nil, false, fmt.Errorf("device %s for %s has no live IOMMU group: %s", addr, resourceName, reason)
	}
	numaNode := handler.GetDeviceNumaNode(dp.pciBasePath, addr)

	health := pluginapi.Unhealthy
	driver := ""
	if pd != nil {
		driver = pd.Status.KernelDriverInUse
	}
	if ready {
		health = pluginapi.Healthy
		driver = vfioDriverName
	}

	dp.lock.Lock()
	dp.devices[addr] = &managedDevice{
		pciAddress: addr,
		iommuGroup: liveGroup,
		driver:     driver,
		numaNode:   numaNode,
		health:     health,
		claimed:    true,
		claimGen:   1,
		stateSeq:   1,
	}
	dp.lock.Unlock()

	return dp, ready, nil
}

// AddDevice probes live VFIO state and adds or refreshes the claimed PCI device inside dp.
func (dp *PCIDevicePlugin) AddDevice(pd *v1beta1.PCIDevice, pdc *v1beta1.PCIDeviceClaim) (bool, error) {
	if dp == nil {
		return false, fmt.Errorf("device plugin is nil")
	}
	addr, err := resolveClaimAddress(pd, pdc)
	if err != nil {
		return false, err
	}

	liveGroup, ready, reason := dp.probeLiveVFIO(addr)
	if liveGroup == "" {
		dp.lock.Lock()
		if d, ok := dp.devices[addr]; ok && d.claimed {
			changed := d.health != pluginapi.Unhealthy || d.iommuGroup != ""
			d.claimGen++
			d.stateSeq++
			d.health = pluginapi.Unhealthy
			d.iommuGroup = ""
			if changed {
				dp.notifyUpdateLocked()
			}
		}
		dp.lock.Unlock()
		return false, fmt.Errorf("device %s for %s has no live IOMMU group: %s", addr, dp.resourceName, reason)
	}

	h := dp.handler
	if h == nil {
		h = getHandler()
	}
	numaNode := h.GetDeviceNumaNode(dp.pciBasePath, addr)

	health := pluginapi.Unhealthy
	driver := ""
	if pd != nil {
		driver = pd.Status.KernelDriverInUse
	}
	if ready {
		health = pluginapi.Healthy
		driver = vfioDriverName
	}

	dp.lock.Lock()
	defer dp.lock.Unlock()

	if d, exists := dp.devices[addr]; exists {
		oldGroup := d.iommuGroup
		changed := !d.claimed || oldGroup != liveGroup || d.health != health ||
			d.driver != driver || d.numaNode != numaNode
		// Unconditionally bump claimGen & stateSeq so in-flight slow probes cannot overwrite newer AddDevice state.
		d.claimed = true
		d.claimGen++
		d.stateSeq++
		d.iommuGroup = liveGroup
		d.driver = driver
		d.numaNode = numaNode
		d.health = health
		if oldGroup != "" && oldGroup != liveGroup {
			logrus.Warnf("Updated IOMMU group for PCI device %s: %s -> %s", addr, oldGroup, liveGroup)
		}
		if changed {
			dp.notifyUpdateLocked()
		}
	} else {
		logrus.Infof("Adding new claimed %s (%s, group %s) to device plugin", dp.resourceName, addr, liveGroup)
		dp.devices[addr] = &managedDevice{
			pciAddress: addr,
			iommuGroup: liveGroup,
			driver:     driver,
			numaNode:   numaNode,
			health:     health,
			claimed:    true,
			claimGen:   1,
			stateSeq:   1,
		}
		dp.notifyUpdateLocked()
	}
	return ready, nil
}

// RemoveDevice unclaims a PCI device, bumps claimGen and stateSeq, marks it Unhealthy, and notifies subscribers.
func (dp *PCIDevicePlugin) RemoveDevice(pd *v1beta1.PCIDevice, pdc *v1beta1.PCIDeviceClaim) error {
	if dp == nil {
		return nil
	}
	addr, err := resolveClaimAddress(pd, pdc)
	if err != nil {
		return err
	}

	logrus.Infof("Removing %s (%s) from device plugin", dp.resourceName, addr)
	dp.lock.Lock()
	if d, ok := dp.devices[addr]; ok {
		changed := d.claimed || d.health != pluginapi.Unhealthy
		d.claimed = false
		d.claimGen++
		d.stateSeq++
		d.health = pluginapi.Unhealthy
		if changed {
			dp.notifyUpdateLocked()
		}
	}
	dp.lock.Unlock()
	return nil
}

func resolveClaimAddress(pd *v1beta1.PCIDevice, pdc *v1beta1.PCIDeviceClaim) (string, error) {
	pdAddr := ""
	if pd != nil {
		pdAddr = strings.TrimSpace(pd.Status.Address)
	}
	pdcAddr := ""
	if pdc != nil {
		pdcAddr = strings.TrimSpace(pdc.Spec.Address)
	}
	if pdAddr != "" && pdcAddr != "" && pdAddr != pdcAddr {
		return "", fmt.Errorf("PCI address mismatch between device %q and claim %q", pdAddr, pdcAddr)
	}
	if pdAddr != "" {
		return pdAddr, nil
	}
	if pdcAddr != "" {
		return pdcAddr, nil
	}
	return "", fmt.Errorf("PCI device address is empty")
}
