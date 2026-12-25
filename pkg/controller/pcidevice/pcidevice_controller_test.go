package pcidevice

import (
	"context"
	"errors"
	"testing"

	"github.com/jaypipes/ghw"
	"github.com/jaypipes/ghw/pkg/pci"
	"github.com/jaypipes/pcidb"
	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	k8stesting "k8s.io/client-go/testing"

	"github.com/harvester/pcidevices/pkg/apis/devices.harvesterhci.io/v1beta1"
	"github.com/harvester/pcidevices/pkg/generated/clientset/versioned/fake"
	"github.com/harvester/pcidevices/pkg/util/fakeclients"
)

const (
	defaultPCIDeviceSnapshot = "../../../tests/snapshots/linux-amd64-e147d239df014921c6cbb49fbc3d6c41.tar.gz"
)

func Test_reconcilePCIDevices(t *testing.T) {
	assert := require.New(t)
	client := fake.NewSimpleClientset()

	pciInfo, err := ghw.PCI(ghw.WithSnapshot(ghw.SnapshotOptions{
		Path: defaultPCIDeviceSnapshot,
	}))
	assert.NoError(err, "expected no error during snapshot loading")

	h := Handler{
		client:                  fakeclients.PCIDevicesClient(client.DevicesV1beta1().PCIDevices),
		sriovNetworkDeviceCache: fakeclients.SriovDevicesCache(client.DevicesV1beta1().SRIOVNetworkDevices),
		pci:                     pciInfo,
		skipAddresses:           []string{"0000:04:00.1"}, //address of eno5 interface in the snapshot
	}

	failedAddrs, err := h.ReconcilePCIDevices("TEST_NODE")
	assert.NoError(err, "expected no error during pcidevice reconcile")
	assert.Empty(failedAddrs)
	// check if GPU device is created. Default Name is TEST_NODE-000008000
	gpuDevice, err := client.DevicesV1beta1().PCIDevices().Get(context.TODO(), "TEST_NODE-000008000", metav1.GetOptions{})
	assert.NoError(err, "expected no error while listing GPU")
	assert.NotNil(gpuDevice, "expected to find a GPU device")
	_, err = client.DevicesV1beta1().PCIDevices().Get(context.TODO(), "TEST_NODE-000004001", metav1.GetOptions{})
	assert.True(apierrors.IsNotFound(err), "expected to not find the pci address for 000004001")
	t.Log(gpuDevice.Status)
}

func TestReconcilePCIDevicesSingleDeviceErrorDoesNotBlockOthers(t *testing.T) {
	gpuOld := &v1beta1.PCIDevice{
		ObjectMeta: metav1.ObjectMeta{Name: "node1-000004000", Labels: map[string]string{"nodename": "node1"}},
		Status: v1beta1.PCIDeviceStatus{
			Address: "0000:04:00.0", NodeName: "node1", IOMMUGroup: "118", KernelDriverInUse: "vfio-pci",
		},
	}
	client := fake.NewSimpleClientset(gpuOld)
	client.PrependReactor("create", "pcidevices", func(action k8stesting.Action) (bool, runtime.Object, error) {
		ca := action.(k8stesting.CreateAction)
		obj := ca.GetObject().(*v1beta1.PCIDevice)
		if obj.Name == "node1-000001000" {
			return true, nil, errors.New("simulated transient error on unrelated NIC")
		}
		return false, nil, nil
	})

	pciInfo := &ghw.PCIInfo{
		Devices: []*pci.Device{
			{
				Address:  "0000:01:00.0",
				Vendor:   &pcidb.Vendor{ID: "8086", Name: "Intel Corporation"},
				Product:  &pcidb.Product{ID: "1521", Name: "I350 Gigabit Network Connection"},
				Class:    &pcidb.Class{ID: "02", Name: "Network controller"},
				Subclass: &pcidb.Subclass{ID: "00", Name: "Ethernet controller"},
				Driver:   "igb",
			},
			{
				Address:  "0000:04:00.0",
				Vendor:   &pcidb.Vendor{ID: "10de", Name: "NVIDIA Corporation"},
				Product:  &pcidb.Product{ID: "2204", Name: "GA102 [GeForce RTX 3090]"},
				Class:    &pcidb.Class{ID: "03", Name: "Display controller"},
				Subclass: &pcidb.Subclass{ID: "00", Name: "VGA compatible controller"},
				Driver:   "vfio-pci",
			},
		},
	}

	h := Handler{
		client:                  fakeclients.PCIDevicesClient(client.DevicesV1beta1().PCIDevices),
		sriovNetworkDeviceCache: fakeclients.SriovDevicesCache(client.DevicesV1beta1().SRIOVNetworkDevices),
		pci:                     pciInfo,
		groupPathsFn: func() ([]string, error) {
			return []string{
				"/sys/kernel/iommu_groups/114/devices/0000:04:00.0",
				"/sys/kernel/iommu_groups/12/devices/0000:01:00.0",
			}, nil
		},
	}

	failedAddrs, err := h.ReconcilePCIDevices("node1")
	require.Error(t, err)
	require.True(t, failedAddrs["0000:01:00.0"])
	require.False(t, failedAddrs["0000:04:00.0"])

	gpuUpdated, getErr := client.DevicesV1beta1().PCIDevices().Get(context.TODO(), "node1-000004000", metav1.GetOptions{})
	require.NoError(t, getErr)
	require.Equal(t, "114", gpuUpdated.Status.IOMMUGroup, "GPU IOMMU group must still refresh despite unrelated device error")
}

func TestReconcilePCIDevicesPreservesNewlyCreatedCRWhenUpdateStatusFailsAndDetectsTotalOutage(t *testing.T) {
	pciInfo := &ghw.PCIInfo{
		Devices: []*pci.Device{
			{
				Address:  "0000:01:00.0",
				Vendor:   &pcidb.Vendor{ID: "8086", Name: "Intel Corporation"},
				Product:  &pcidb.Product{ID: "1521", Name: "I350 Gigabit Network Connection"},
				Class:    &pcidb.Class{ID: "02", Name: "Network controller"},
				Subclass: &pcidb.Subclass{ID: "00", Name: "Ethernet controller"},
				Driver:   "igb",
			},
			{
				Address:  "0000:04:00.0",
				Vendor:   &pcidb.Vendor{ID: "10de", Name: "NVIDIA Corporation"},
				Product:  &pcidb.Product{ID: "2204", Name: "GA102 [GeForce RTX 3090]"},
				Class:    &pcidb.Class{ID: "03", Name: "Display controller"},
				Subclass: &pcidb.Subclass{ID: "00", Name: "VGA compatible controller"},
				Driver:   "vfio-pci",
			},
		},
	}

	// 1. Newly created CR with empty Status (simulating K8s status subresource stripped on Create)
	// whose first UpdateStatus fails must NOT be deleted by the cleanup pass!
	client := fake.NewSimpleClientset()
	client.PrependReactor("create", "pcidevices", func(action k8stesting.Action) (bool, runtime.Object, error) {
		ca := action.(k8stesting.CreateAction)
		obj := ca.GetObject().(*v1beta1.PCIDevice).DeepCopy()
		if obj.Name == "node1-000001000" {
			obj.Status = v1beta1.PCIDeviceStatus{} // real apiserver strips Status on Create
			_ = client.Tracker().Add(obj)
			return true, obj, nil
		}
		return false, nil, nil
	})
	client.PrependReactor("update", "pcidevices", func(action k8stesting.Action) (bool, runtime.Object, error) {
		ua := action.(k8stesting.UpdateAction)
		obj := ua.GetObject().(*v1beta1.PCIDevice)
		if obj.Name == "node1-000001000" {
			return true, nil, errors.New("simulated UpdateStatus failure on new CR")
		}
		return false, nil, nil
	})

	h := Handler{
		client:                  fakeclients.PCIDevicesClient(client.DevicesV1beta1().PCIDevices),
		sriovNetworkDeviceCache: fakeclients.SriovDevicesCache(client.DevicesV1beta1().SRIOVNetworkDevices),
		pci:                     pciInfo,
		groupPathsFn: func() ([]string, error) {
			return []string{"/sys/kernel/iommu_groups/114/devices/0000:04:00.0"}, nil
		},
	}

	failedAddrs, err := h.ReconcilePCIDevices("node1")
	require.Error(t, err)
	require.NotNil(t, failedAddrs)
	require.True(t, failedAddrs["0000:01:00.0"])
	require.False(t, failedAddrs["0000:04:00.0"])

	// Newly created CR must still exist (not deleted despite Status.Address == "").
	_, getErr := client.DevicesV1beta1().PCIDevices().Get(context.TODO(), "node1-000001000", metav1.GetOptions{})
	require.NoError(t, getErr, "newly created CR with failed UpdateStatus must not be deleted")

	// 2. Total outage (all devices fail UpdateStatus) returns nil failedAddrs so startup gate stays closed.
	outageClient := fake.NewSimpleClientset(&v1beta1.PCIDevice{
		ObjectMeta: metav1.ObjectMeta{Name: "node1-000004000", Labels: map[string]string{"nodename": "node1"}},
		Status:     v1beta1.PCIDeviceStatus{Address: "0000:04:00.0", NodeName: "node1"},
	})
	outageClient.PrependReactor("update", "pcidevices", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("apiserver 503")
	})
	hOutage := Handler{
		client:                  fakeclients.PCIDevicesClient(outageClient.DevicesV1beta1().PCIDevices),
		sriovNetworkDeviceCache: fakeclients.SriovDevicesCache(outageClient.DevicesV1beta1().SRIOVNetworkDevices),
		pci:                     pciInfo,
		groupPathsFn:            func() ([]string, error) { return []string{}, nil },
	}
	failedAddrs, err = hOutage.ReconcilePCIDevices("node1")
	require.Error(t, err)
	require.Nil(t, failedAddrs, "total outage must return nil failedAddrs so initialSyncOnce is not burned")

	// 3. Codex R2-P1-4: Empty or nil ghw PCI list returns (nil, err) and NEVER deletes existing CRs.
	emptyClient := fake.NewSimpleClientset(&v1beta1.PCIDevice{
		ObjectMeta: metav1.ObjectMeta{Name: "node1-000004000", Labels: map[string]string{"nodename": "node1"}},
		Status:     v1beta1.PCIDeviceStatus{Address: "0000:04:00.0", NodeName: "node1"},
	})
	hEmpty := Handler{
		client:                  fakeclients.PCIDevicesClient(emptyClient.DevicesV1beta1().PCIDevices),
		sriovNetworkDeviceCache: fakeclients.SriovDevicesCache(emptyClient.DevicesV1beta1().SRIOVNetworkDevices),
		pci:                     &ghw.PCIInfo{},
		groupPathsFn:            func() ([]string, error) { return []string{}, nil },
	}
	failedAddrs, err = hEmpty.ReconcilePCIDevices("node1")
	require.Error(t, err)
	require.Nil(t, failedAddrs)
	_, getErr = emptyClient.DevicesV1beta1().PCIDevices().Get(context.TODO(), "node1-000004000", metav1.GetOptions{})
	require.NoError(t, getErr, "empty PCI discovery must never delete existing PCIDevice CRs")

	hEmpty.pci = nil
	failedAddrs, err = hEmpty.ReconcilePCIDevices("node1")
	require.Error(t, err)
	require.Nil(t, failedAddrs)
}

func Test_identifyPCIBridgeAddresses(t *testing.T) {
	assert := require.New(t)
	pci, err := ghw.PCI(ghw.WithSnapshot(ghw.SnapshotOptions{
		Path: defaultPCIDeviceSnapshot,
	}))
	assert.NoError(err, "expected no error during snapshot loading")

	devs := IdentifyPCIBridgeDevices(pci)
	assert.Len(devs, 26, "expected to find 26 devices from the snapshot")
}
