/*
 * This file was part of the KubeVirt project, copied to this project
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
 * Copyright 2024 SUSE, LLC.
 *
 */

package deviceplugins

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"k8s.io/kubelet/pkg/apis/deviceplugin/v1beta1"
	"kubevirt.io/client-go/log"
	"kubevirt.io/kubevirt/pkg/util"
)

const (
	hostProc1Root              = "/host/proc/1/root"
	DefaultPCIBasePath         = "/sys/bus/pci/devices"
	DefaultPCIConfigRetryDelay = 250 * time.Millisecond
)

type DeviceHandler interface {
	GetDeviceIOMMUGroup(basepath string, pciAddress string) (string, error)
	GetDeviceDriver(basepath string, pciAddress string) (string, error)
	GetDeviceNumaNode(basepath string, pciAddress string) (numaNode int)
	GetDevicePCIID(basepath string, pciAddress string) (string, error)
	CharDeviceExists(path string) bool
	// CheckPCIConfigHealthy reads PCI config space header vendor ID (bytes 0..1).
	// Returns (true, nil) for a valid vendor ID, (false, nil) for 0xffff/0x0000
	// (device fallen off PCIe bus / Completer Abort), and (false, err) on I/O errors.
	CheckPCIConfigHealthy(basepath string, pciAddress string) (bool, error)
}

type DeviceUtilsHandler struct{}

var (
	defaultDeviceHandler DeviceHandler = &DeviceUtilsHandler{}
	handlerMu            sync.RWMutex
	handlerOverride      DeviceHandler
)

// getHandler returns the active DeviceHandler safely without racing on a global mutable variable.
func getHandler() DeviceHandler {
	handlerMu.RLock()
	h := handlerOverride
	handlerMu.RUnlock()
	if h != nil {
		return h
	}
	return defaultDeviceHandler
}

// SetHandler overrides the default DeviceHandler (primarily for tests); pass nil to restore default.
func SetHandler(h DeviceHandler) {
	handlerMu.Lock()
	handlerOverride = h
	handlerMu.Unlock()
}

// resolveDefaultDeviceRoot prefers /host/proc/1/root when its /dev directory exists (host /proc mounted
// at /host/proc without hostPID), falling back to util.HostRootMount otherwise.
func resolveDefaultDeviceRoot() string {
	return resolveDefaultDeviceRootWithCheck(hostProc1Root, util.HostRootMount)
}

func resolveDefaultDeviceRootWithCheck(preferredRoot, fallbackRoot string) string {
	if fi, err := os.Stat(filepath.Join(preferredRoot, "dev")); err == nil && fi.IsDir() {
		return preferredRoot
	}
	return fallbackRoot
}

// GetDeviceIOMMUGroup gets a device's live iommu_group from sysfs.
// e.g. /sys/bus/pci/devices/0000:65:00.0/iommu_group -> ../../../../../kernel/iommu_groups/45
func (h *DeviceUtilsHandler) GetDeviceIOMMUGroup(basepath string, pciAddress string) (string, error) {
	iommuLink := filepath.Join(basepath, pciAddress, "iommu_group")
	iommuPath, err := os.Readlink(iommuLink)
	if err != nil {
		log.DefaultLogger().Reason(err).Errorf("failed to read iommu_group link %s for device %s", iommuLink, pciAddress)
		return "", err
	}
	_, iommuGroup := filepath.Split(iommuPath)
	return iommuGroup, nil
}

// GetDeviceDriver gets a device's live bound kernel driver from sysfs.
func (h *DeviceUtilsHandler) GetDeviceDriver(basepath string, pciAddress string) (string, error) {
	driverLink := filepath.Join(basepath, pciAddress, "driver")
	driverPath, err := os.Readlink(driverLink)
	if err != nil {
		log.DefaultLogger().Reason(err).Errorf("failed to read driver link %s for device %s", driverLink, pciAddress)
		return "", err
	}
	_, driver := filepath.Split(driverPath)
	return driver, nil
}

func (h *DeviceUtilsHandler) GetDeviceNumaNode(basepath string, pciAddress string) (numaNode int) {
	numaNode = -1
	numaNodePath := filepath.Join(basepath, pciAddress, "numa_node")
	// #nosec No risk for path injection. Reading static path of NUMA node info
	numaNodeStr, err := os.ReadFile(numaNodePath)
	if err != nil {
		log.DefaultLogger().Reason(err).Errorf("failed to read numa_node %s for device %s", numaNodePath, pciAddress)
		return
	}
	numaNodeStr = bytes.TrimSpace(numaNodeStr)
	numaNode, err = strconv.Atoi(string(numaNodeStr))
	if err != nil {
		log.DefaultLogger().Reason(err).Errorf("failed to convert numa node value %v of device %s", numaNodeStr, pciAddress)
		return
	}
	return
}

func (h *DeviceUtilsHandler) GetDevicePCIID(basepath string, pciAddress string) (string, error) {
	// #nosec No risk for path injection. Reading static path of PCI data
	file, err := os.Open(filepath.Join(basepath, pciAddress, "uevent"))
	if err != nil {
		return "", err
	}
	defer file.Close()

	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		line := scanner.Text()
		if strings.HasPrefix(line, "PCI_ID") {
			equal := strings.Index(line, "=")
			value := strings.TrimSpace(line[equal+1:])
			return strings.ToLower(value), nil
		}
	}
	return "", fmt.Errorf("no pci_id is found")
}

// CharDeviceExists reports whether path exists and is a character device node.
func (h *DeviceUtilsHandler) CharDeviceExists(path string) bool {
	fi, err := os.Stat(path)
	if err != nil {
		return false
	}
	return fi.Mode()&os.ModeCharDevice != 0
}

// CheckPCIConfigHealthy reads bytes 0..1 (PCI Vendor ID) from <basepath>/<pciAddress>/config.
func (h *DeviceUtilsHandler) CheckPCIConfigHealthy(basepath string, pciAddress string) (bool, error) {
	cfgPath := filepath.Join(basepath, pciAddress, "config")
	f, err := os.Open(cfgPath)
	if err != nil {
		return false, err
	}
	defer f.Close()

	var hdr [2]byte
	if _, err := io.ReadFull(f, hdr[:]); err != nil {
		return false, err
	}
	vendorID := binary.LittleEndian.Uint16(hdr[:])
	if vendorID == 0xffff || vendorID == 0x0000 {
		return false, nil
	}
	return true, nil
}

// CheckPCIConfigAccessibleWithRetry checks PCI config space liveness using the active DeviceHandler,
// retrying once after retryDelay on invalid vendor ID (0xffff/0x0000) to filter transient PCIe FLR.
func CheckPCIConfigAccessibleWithRetry(
	ctx context.Context,
	basepath string,
	pciAddress string,
	retryDelay time.Duration,
) (bool, error) {
	ok, _, err := checkPCIConfigWithRetry(ctx, nil, getHandler(), basepath, pciAddress, retryDelay)
	return ok, err
}

func checkPCIConfigWithRetry(
	ctx context.Context,
	stopCh <-chan struct{},
	h DeviceHandler,
	basepath string,
	pciAddress string,
	retryDelay time.Duration,
) (bool, bool, error) {
	if h == nil {
		h = getHandler()
	}
	if ctx == nil {
		ctx = context.Background()
	}
	checkCanceled := func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if stopCh != nil && IsChanClosed(stopCh) {
			return context.Canceled
		}
		return nil
	}
	if err := checkCanceled(); err != nil {
		return false, false, err
	}

	ok, err := h.CheckPCIConfigHealthy(basepath, pciAddress)
	if cerr := checkCanceled(); cerr != nil {
		return false, false, cerr
	}
	if ok || err != nil {
		return ok, false, err
	}
	if retryDelay <= 0 {
		return false, false, nil
	}

	timer := time.NewTimer(retryDelay)
	select {
	case <-ctx.Done():
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		return false, false, ctx.Err()
	case <-stopCh:
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		return false, false, context.Canceled
	case <-timer.C:
	}

	if err := checkCanceled(); err != nil {
		return false, true, err
	}
	ok, err = h.CheckPCIConfigHealthy(basepath, pciAddress)
	if cerr := checkCanceled(); cerr != nil {
		return false, true, cerr
	}
	return ok, true, err
}

func waitForGRPCServer(ctx context.Context, socketPath string, timeout time.Duration) error {
	conn, err := gRPCConnect(ctx, socketPath, timeout)
	if err != nil {
		return err
	}
	conn.Close()
	return nil
}

// dial establishes the gRPC communication with the registered device plugin.
func gRPCConnect(existingCtx context.Context, socketPath string, timeout time.Duration) (*grpc.ClientConn, error) {
	ctx, cancel := context.WithTimeout(existingCtx, timeout)
	defer cancel()
	c, err := grpc.DialContext(ctx, socketPath,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithBlock(),
		grpc.WithContextDialer(func(dialCtx context.Context, addr string) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(dialCtx, "unix", addr)
		}),
	)

	return c, err
}

func SocketPath(deviceName string) string {
	return filepath.Join(v1beta1.DevicePluginPath, fmt.Sprintf("kubevirt-%s.sock", deviceName))
}

func IsChanClosed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
	}

	return false
}

func formatVFIODeviceSpecs(devID string) []*v1beta1.DeviceSpec {
	// always add /dev/vfio/vfio device as well
	devSpecs := make([]*v1beta1.DeviceSpec, 0, 2)
	devSpecs = append(devSpecs, &v1beta1.DeviceSpec{
		HostPath:      vfioMount,
		ContainerPath: vfioMount,
		Permissions:   "mrw",
	})

	vfioDevice := filepath.Join(vfioDevicePath, devID)
	devSpecs = append(devSpecs, &v1beta1.DeviceSpec{
		HostPath:      vfioDevice,
		ContainerPath: vfioDevice,
		Permissions:   "mrw",
	})
	return devSpecs
}

type deviceHealth struct {
	DevID  string
	Health string
}
