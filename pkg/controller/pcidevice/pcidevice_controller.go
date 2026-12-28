package pcidevice

import (
	"fmt"
	"time"

	ctlnetworkv1beta1 "github.com/harvester/harvester-network-controller/pkg/generated/controllers/network.harvesterhci.io/v1beta1"
	"github.com/jaypipes/ghw"
	ctlcorev1 "github.com/rancher/wrangler/pkg/generated/controllers/core/v1"
	"github.com/sirupsen/logrus"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"

	v1beta1 "github.com/harvester/pcidevices/pkg/apis/devices.harvesterhci.io/v1beta1"
	ctl "github.com/harvester/pcidevices/pkg/generated/controllers/devices.harvesterhci.io/v1beta1"
	"github.com/harvester/pcidevices/pkg/iommu"
)

const (
	reconcilePeriod  = time.Second * 20
	pciBridgeClassID = "0604"
)

type Handler struct {
	client                  ctl.PCIDeviceClient
	pci                     *ghw.PCIInfo
	nodeCache               ctlcorev1.NodeCache
	vlanConfigCache         ctlnetworkv1beta1.VlanConfigCache
	sriovNetworkDeviceCache ctl.SRIOVNetworkDeviceCache
	skipAddresses           []string
	groupPathsFn            func() ([]string, error)
}

func NewHandler(client ctl.PCIDeviceClient, pci *ghw.PCIInfo, nodeCache ctlcorev1.NodeCache,
	vlanConfigCache ctlnetworkv1beta1.VlanConfigCache, sriovNetworkDeviceCache ctl.SRIOVNetworkDeviceCache, skipAddresses []string) *Handler {
	return &Handler{
		client:                  client,
		pci:                     pci,
		nodeCache:               nodeCache,
		vlanConfigCache:         vlanConfigCache,
		sriovNetworkDeviceCache: sriovNetworkDeviceCache,
		skipAddresses:           skipAddresses,
		groupPathsFn:            iommu.GroupPaths,
	}
}

// ReconcilePCIDevices reconciles all local PCI devices, continuing past single-device errors and
// reporting their PCI addresses in failedAddrs so healthy devices still refresh their IOMMU groups.
func (h *Handler) ReconcilePCIDevices(nodename string) (map[string]bool, error) {
	if h.pci == nil || len(h.pci.Devices) == 0 {
		return nil, fmt.Errorf("no PCI devices discovered on node %s", nodename)
	}
	groupPathsFn := h.groupPathsFn
	if groupPathsFn == nil {
		groupPathsFn = iommu.GroupPaths
	}
	iommuGroupPaths, err := groupPathsFn()
	if err != nil {
		return nil, err
	}
	iommuGroupMap := iommu.GroupMapForPCIDevices(iommuGroupPaths)

	commonLabels := map[string]string{"nodename": nodename}
	seenCRNames := make(map[string]bool)
	failedAddrs := make(map[string]bool)
	totalDevices := 0
	succeededDevices := 0
	var firstErr error
	recordDevErr := func(addr string, devErr error) {
		failedAddrs[addr] = true
		if firstErr == nil {
			firstErr = devErr
		}
	}

	for _, dev := range h.pci.Devices {
		if containsString(h.skipAddresses, dev.Address) {
			continue
		}
		totalDevices++
		name := v1beta1.PCIDeviceNameForHostname(dev.Address, nodename)
		seenCRNames[name] = true
		devCR, err := h.client.Get(name, metav1.GetOptions{})
		if err != nil {
			if apierrors.IsNotFound(err) {
				logrus.Infof("[PCIDeviceController] Device %s does not exist", name)

				pdToCreate := v1beta1.NewPCIDeviceForHostname(dev, nodename)
				logrus.Infof("Creating PCI Device: %s\n", pdToCreate.Name)

				logrus.Debugf("querying sriov network device ownership for pcidevice: %s", pdToCreate.Name)
				devLabels := map[string]string{"nodename": nodename}
				devLabels, err = h.QuerySRIOVNetworkDeviceOwnership(pdToCreate, devLabels)
				if err != nil {
					logrus.Errorf("[PCIDeviceController] Failed to query SRIOV ownership for %s: %v", name, err)
					recordDevErr(dev.Address, err)
					continue
				}
				pdToCreate.Labels = devLabels
				devCR, err = h.client.Create(&pdToCreate)
				if err != nil {
					logrus.Errorf("[PCIDeviceController] Failed to create PCI Device %s: %v", name, err)
					recordDevErr(dev.Address, err)
					continue
				}
			} else {
				logrus.Errorf("[PCIDeviceController] error fetching device %s: %v", name, err)
				recordDevErr(dev.Address, err)
				continue
			}
		}

		devCopy := devCR.DeepCopy()
		if devCopy.Status.KernelDriverInUse != dev.Driver {
			devCopy.Status.KernelDriverInUse = dev.Driver
		}
		devCopy.Status.Update(dev, nodename, iommuGroupMap)
		_, err = h.client.UpdateStatus(devCopy)
		if err != nil {
			logrus.Errorf("[PCIDeviceController] Failed to update status sub-resource for %s: %v", name, err)
			recordDevErr(dev.Address, err)
			continue
		}
		succeededDevices++
	}

	// If every device failed (e.g., apiserver 503 on startup), return nil failedAddrs so
	// initial sync barrier does not prematurely burn its one-shot completion.
	if totalDevices > 0 && succeededDevices == 0 {
		return nil, firstErr
	}

	// remove non-existent devices using canonical CR name so newly created CRs whose
	// initial UpdateStatus failed (Status.Address == "") are never deleted.
	selector := labels.SelectorFromValidatedSet(commonLabels)
	pdList, err := h.client.List(metav1.ListOptions{LabelSelector: selector.String()})
	if err != nil {
		logrus.Errorf("[PCIDeviceController] error listing devices for node %s: %v", nodename, err)
		if firstErr == nil {
			firstErr = err
		}
		return failedAddrs, firstErr
	}

	var deleteList []v1beta1.PCIDevice
	for _, v := range pdList.Items {
		if !seenCRNames[v.Name] {
			deleteList = append(deleteList, v)
		}
	}

	for _, v := range deleteList {
		if err := h.client.Delete(v.Name, &metav1.DeleteOptions{}); err != nil {
			logrus.Errorf("[PCIDeviceController] Failed to delete non existent device: %s on node %s: %v", v.Name, v.Status.NodeName, err)
			if firstErr == nil {
				firstErr = err
			}
		}
	}

	return failedAddrs, firstErr
}

func containsString(elements []string, element string) bool {
	for _, v := range elements {
		if v == element {
			return true
		}
	}

	return false
}

// IdentifyPCIBridgeDevices will identify devices which are pci bridges to skip the same
// as these cannot be bound to vfio-pci though share the same iommu group with devices attached
// to the brdige
func IdentifyPCIBridgeDevices(pci *ghw.PCIInfo) []string {
	var pciBridgeAddresses []string
	for _, v := range pci.Devices {
		if fmt.Sprintf("%s%s", v.Class.ID, v.Subclass.ID) == pciBridgeClassID {
			pciBridgeAddresses = append(pciBridgeAddresses, v.Address)
		}
	}
	return pciBridgeAddresses
}

func (h *Handler) QuerySRIOVNetworkDeviceOwnership(device v1beta1.PCIDevice, labels map[string]string) (map[string]string, error) {
	sriovDev, err := h.sriovNetworkDeviceCache.GetByIndex(v1beta1.SRIOVFromVF, device.Name)
	if err != nil {
		return labels, fmt.Errorf("error querying sriov network device: %v", err)
	}

	// expect to find exactly 1 sriovnetworkdevice object in case a pcidevice is VF created by a SriovNetworkDevice
	// no additional labels are added to the pcidevice
	if len(sriovDev) != 1 {
		logrus.Debugf("pcidevice %s is not a VF, no additional labels needed", device.Name)
		return labels, nil
	}
	labels[v1beta1.ParentSRIOVNetworkDevice] = sriovDev[0].Name
	return labels, nil
}
