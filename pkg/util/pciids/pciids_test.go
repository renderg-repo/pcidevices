package pciids

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/jaypipes/ghw"
	"github.com/jaypipes/ghw/pkg/pci"
	ghwutil "github.com/jaypipes/ghw/pkg/util"
	"github.com/jaypipes/pcidb"
	"github.com/stretchr/testify/require"

	"github.com/harvester/pcidevices/pkg/apis/devices.harvesterhci.io/v1beta1"
)

func baselinePCIIDsPath(t *testing.T) string {
	t.Helper()
	_, thisFile, _, ok := runtime.Caller(0)
	require.True(t, ok)
	p := filepath.Clean(filepath.Join(filepath.Dir(thisFile), "..", "..", "..", "package", "pci.ids"))
	_, err := os.Stat(p)
	require.NoError(t, err)
	return p
}

func resolveResourceName(db *pcidb.PCIDB, vendorID, deviceID string) string {
	vendor := &pcidb.Vendor{ID: vendorID, Name: ghwutil.UNKNOWN}
	if v, ok := db.Vendors[vendorID]; ok && v != nil {
		vendor = v
	}
	product := &pcidb.Product{VendorID: vendorID, ID: deviceID, Name: ghwutil.UNKNOWN}
	if p, ok := db.Products[vendorID+deviceID]; ok && p != nil {
		product = p
	}
	dev := &pci.Device{
		Address:  "0000:04:00.0",
		Vendor:   vendor,
		Product:  product,
		Class:    &pcidb.Class{ID: "03", Name: "Display controller"},
		Subclass: &pcidb.Subclass{ID: "00", Name: "VGA compatible controller"},
		Driver:   "vfio-pci",
	}
	var status v1beta1.PCIDeviceStatus
	status.Update(dev, "test-node", map[string]int{"0000:04:00.0": 42})
	return status.ResourceName
}

func TestBaselineGoldenMatrixAll12GPUsAnd7AudioMappings(t *testing.T) {
	db, err := pcidb.New(pcidb.WithDirectPath(baselinePCIIDsPath(t)))
	require.NoError(t, err)
	require.NotEmpty(t, db.Classes, "C class block must remain parsed")

	gpuGolden := []struct {
		vendorID string
		deviceID string
		want     string
	}{
		{"10de", "1b38", "nvidia.com/GP102GL_TESLA_P40"},
		{"10de", "1db1", "nvidia.com/GV100GL_TESLA_V100_SXM2_16GB"},
		{"10de", "1db5", "nvidia.com/GV100GL_TESLA_V100_SXM2_32GB"},
		{"10de", "20b2", "nvidia.com/GA100_A100_SXM4_80GB"},
		{"10de", "20b5", "nvidia.com/GA100_A100_PCIE_80GB"},
		{"10de", "2204", "nvidia.com/GA102_GEFORCE_RTX_3090"},
		{"10de", "2503", "nvidia.com/GA106_GEFORCE_RTX_3060"},
		{"10de", "2504", "nvidia.com/GA106_GEFORCE_RTX_3060_LITE_HASH_RATE"},
		{"10de", "2684", "nvidia.com/AD102_GEFORCE_RTX_4090"},
		{"10de", "2685", "nvidia.com/AD102_GEFORCE_RTX_4090_D"},
		{"10de", "2702", "nvidia.com/AD103_GEFORCE_RTX_4080_SUPER"},
		{"10de", "2c02", "nvidia.com/GB203_GEFORCE_RTX_5080"},
	}
	for _, tc := range gpuGolden {
		got := resolveResourceName(db, tc.vendorID, tc.deviceID)
		require.Equal(t, tc.want, got, "GPU %s:%s", tc.vendorID, tc.deviceID)
	}

	// All 7 GPU -> Audio mappings from orbit-operator/internal/config/gpu_audio.go.
	audioPairs := []struct {
		gpuDID    string
		wantGPU   string
		audioDID  string
		wantAudio string
	}{
		{"2503", "nvidia.com/GA106_GEFORCE_RTX_3060", "228e", "nvidia.com/GA106_HIGH_DEFINITION_AUDIO_CONTROLLER"},
		{"2504", "nvidia.com/GA106_GEFORCE_RTX_3060_LITE_HASH_RATE", "228e", "nvidia.com/GA106_HIGH_DEFINITION_AUDIO_CONTROLLER"},
		{"2204", "nvidia.com/GA102_GEFORCE_RTX_3090", "1aef", "nvidia.com/GA102_HIGH_DEFINITION_AUDIO_CONTROLLER"},
		{"2685", "nvidia.com/AD102_GEFORCE_RTX_4090_D", "22ba", "nvidia.com/AD102_HIGH_DEFINITION_AUDIO_CONTROLLER"},
		{"2702", "nvidia.com/AD103_GEFORCE_RTX_4080_SUPER", "22bb", "nvidia.com/22bb"},
		{"2684", "nvidia.com/AD102_GEFORCE_RTX_4090", "22ba", "nvidia.com/AD102_HIGH_DEFINITION_AUDIO_CONTROLLER"},
		{"2c02", "nvidia.com/GB203_GEFORCE_RTX_5080", "22e9", "nvidia.com/GB203_HIGH_DEFINITION_AUDIO_CONTROLLER"},
	}
	for _, tc := range audioPairs {
		require.Equal(t, tc.wantGPU, resolveResourceName(db, "10de", tc.gpuDID))
		require.Equal(t, tc.wantAudio, resolveResourceName(db, "10de", tc.audioDID))
	}

	// 10de:22bb must be absent from baseline so it resolves to raw hex nvidia.com/22bb.
	_, found22bb := db.Products["10de22bb"]
	require.False(t, found22bb, "10de:22bb must stay absent from baseline pci.ids")
}

func TestMergeAndVerifyCustomOverridesAndProtections(t *testing.T) {
	basePath := baselinePCIIDsPath(t)
	tmpDir := t.TempDir()

	customContent := strings.Join([]string{
		"# custom overrides with mixed valid, protected, and malformed entries",
		"\t9999  Orphan Device Before Vendor",
		"\t\t19e5 0001  Orphan Subdevice",
		"ab",
		"10DE  Evil Renamed NVIDIA",
		"\t22BB  AD103 High Definition Audio Controller",
		"\t2204  Overwritten RTX 3090",
		"19E5  Custom Renamed Huawei",
		"\tD805 Ascend 950PR",
		"\t\t19E5 0100 Ascend 950PR Subboard",
		"f9e8  Acme Accelerator Corp",
		"\t1234  Acme Tensor X1",
		"C 03  Disallowed Class Block",
		"\t99  Disallowed Subclass",
	}, "\r\n") + "\r\n"

	customPath := filepath.Join(tmpDir, "custom.ids")
	require.NoError(t, os.WriteFile(customPath, []byte(customContent), 0644))

	mergedPath, err := MergeAndVerify(basePath, customPath, tmpDir)
	require.NoError(t, err)
	require.NotEqual(t, basePath, mergedPath)

	db, err := pcidb.New(pcidb.WithDirectPath(mergedPath))
	require.NoError(t, err)

	// New Huawei device resolves properly and keeps baseline Huawei vendor name + existing subdevices.
	require.Equal(t, "Huawei Technologies Co., Ltd.", db.Vendors["19e5"].Name)
	require.Equal(t, "huawei.com/ASCEND_950PR", resolveResourceName(db, "19e5", "d805"))
	existingHuawei := db.Products["19e50123"]
	require.NotNil(t, existingHuawei)
	require.NotEmpty(t, existingHuawei.Subsystems, "existing 19e5 subdevices must be preserved intact")
	newHuawei := db.Products["19e5d805"]
	require.NotNil(t, newHuawei)
	require.Len(t, newHuawei.Subsystems, 1)
	require.Equal(t, "Ascend 950PR Subboard", newHuawei.Subsystems[0].Name)

	// New vendor inserted before C class block without losing C class block.
	require.Equal(t, "acme.com/ACME_TENSOR_X1", resolveResourceName(db, "f9e8", "1234"))
	require.NotEmpty(t, db.Classes["03"])

	// Reserved 10de:22bb rejected, baseline NVIDIA name & 10de:2204 preserved.
	require.Equal(t, "NVIDIA Corporation", db.Vendors["10de"].Name)
	require.Equal(t, "nvidia.com/22bb", resolveResourceName(db, "10de", "22bb"))
	require.Equal(t, "nvidia.com/GA102_GEFORCE_RTX_3090", resolveResourceName(db, "10de", "2204"))
	require.Equal(t, "nvidia.com/GB203_GEFORCE_RTX_5080", resolveResourceName(db, "10de", "2c02"))
}

func TestMergeAndVerifyUnwritableDirFallbackAndNoOp(t *testing.T) {
	basePath := baselinePCIIDsPath(t)
	tmpDir := t.TempDir()

	// Unwritable tempDir fails cleanly and ApplyCustomOverrides leaves PCIDB_PATH unchanged.
	customPath := filepath.Join(tmpDir, "valid.ids")
	require.NoError(t, os.WriteFile(customPath, []byte("19e5  Huawei\n\td805  Ascend 950PR\n"), 0644))

	roDir := filepath.Join(tmpDir, "readonly")
	require.NoError(t, os.Mkdir(roDir, 0555))
	t.Cleanup(func() { _ = os.Chmod(roDir, 0755) })

	if os.Geteuid() != 0 {
		_, err := MergeAndVerify(basePath, customPath, roDir)
		require.Error(t, err)
	}
	_, err := MergeAndVerify(basePath, customPath, filepath.Join(tmpDir, "nonexistent-dir"))
	require.Error(t, err)

	// Custom file with only malformed / blocked lines returns basePath without creating temp files.
	onlyBlocked := filepath.Join(tmpDir, "blocked.ids")
	require.NoError(t, os.WriteFile(onlyBlocked, []byte("10de  NVIDIA\n\t22bb  Blocked\nmalformed\n"), 0644))
	gotPath, err := MergeAndVerify(basePath, onlyBlocked, tmpDir)
	require.NoError(t, err)
	require.Equal(t, basePath, gotPath)
}

func TestApplyCustomOverridesEnvLifecycle(t *testing.T) {
	basePath := baselinePCIIDsPath(t)
	tmpDir := t.TempDir()

	// 1. Missing custom file leaves PCIDB_PATH at baseline.
	t.Setenv(EnvPCIDBPath, basePath)
	t.Setenv(EnvCustomPCIIDs, filepath.Join(tmpDir, "does-not-exist.ids"))
	ApplyCustomOverrides()
	require.Equal(t, basePath, os.Getenv(EnvPCIDBPath))

	// 2. Valid custom file updates PCIDB_PATH to a verified merged file readable by pcidb.New().
	customPath := filepath.Join(tmpDir, "ascend.ids")
	require.NoError(t, os.WriteFile(customPath, []byte("19e5  Huawei\n\td805  Ascend 950PR\n"), 0644))
	t.Setenv(EnvCustomPCIIDs, customPath)
	ApplyCustomOverrides()

	merged := os.Getenv(EnvPCIDBPath)
	require.NotEqual(t, basePath, merged)
	t.Cleanup(func() { _ = os.Remove(merged) })

	db, err := pcidb.New()
	require.NoError(t, err)
	require.Equal(t, "huawei.com/ASCEND_950PR", resolveResourceName(db, "19e5", "d805"))
	require.Equal(t, "nvidia.com/22bb", resolveResourceName(db, "10de", "22bb"))

	// 3. Directory path for CUSTOM_PCI_IDS_PATH safely falls back to baseline.
	t.Setenv(EnvPCIDBPath, basePath)
	t.Setenv(EnvCustomPCIIDs, tmpDir)
	ApplyCustomOverrides()
	require.Equal(t, basePath, os.Getenv(EnvPCIDBPath))
}

func TestOversizedLinesSkippedWithoutTruncatingVendorsOrClassesAndGHWEndToEnd(t *testing.T) {
	basePath := baselinePCIIDsPath(t)
	tmpDir := t.TempDir()

	hugeName := strings.Repeat("X", 70*1024)
	customContent := strings.Join([]string{
		"19e5  Huawei Technologies Co., Ltd.",
		"\td805  Ascend 950PR",
		"\t\t19e5 0100  " + hugeName,
		"\td806  " + hugeName,
		"f9e8  Acme Accelerator Corp",
		"\t1234  Acme Tensor X1",
	}, "\n") + "\n"

	customPath := filepath.Join(tmpDir, "oversized.ids")
	require.NoError(t, os.WriteFile(customPath, []byte(customContent), 0644))

	mergedPath, err := MergeAndVerify(basePath, customPath, tmpDir)
	require.NoError(t, err)
	require.NotEqual(t, basePath, mergedPath)

	db, err := pcidb.New(pcidb.WithDirectPath(mergedPath))
	require.NoError(t, err)
	require.NotEmpty(t, db.Classes, "oversized custom lines must not truncate PCI class blocks")
	require.NotNil(t, db.Products["19e5d805"])
	require.Nil(t, db.Products["19e5d806"], "oversized device line must be skipped")
	require.Empty(t, db.Products["19e5d805"].Subsystems, "oversized subdevice line must be skipped")
	require.Equal(t, "acme.com/ACME_TENSOR_X1", resolveResourceName(db, "f9e8", "1234"))

	// Real ghw.PCI() reading merged PCIDB_PATH via synthetic sysfs chroot:
	// verify unknown product fallback (10de:22bb -> nvidia.com/22bb) and custom 19e5:d805 resolution.
	t.Setenv(EnvPCIDBPath, mergedPath)
	t.Setenv("GHW_DISABLE_WARNINGS", "1")
	chroot := filepath.Join(tmpDir, "chroot")
	devAudioDir := filepath.Join(chroot, "sys", "bus", "pci", "devices", "0000:04:00.1")
	devAscendDir := filepath.Join(chroot, "sys", "bus", "pci", "devices", "0000:05:00.0")
	require.NoError(t, os.MkdirAll(devAudioDir, 0755))
	require.NoError(t, os.MkdirAll(devAscendDir, 0755))
	require.NoError(t, os.WriteFile(filepath.Join(devAudioDir, "modalias"), []byte("pci:v000010DEd000022BBsv00000000sd00000000bc04sc03i00\n"), 0644))
	require.NoError(t, os.WriteFile(filepath.Join(devAscendDir, "modalias"), []byte("pci:v000019E5d0000D805sv000019E5sd00000100bc12sc00i00\n"), 0644))

	pciInfo, err := ghw.PCI(ghw.WithChroot(chroot))
	require.NoError(t, err)

	got := make(map[string]string)
	for _, dev := range pciInfo.Devices {
		var status v1beta1.PCIDeviceStatus
		status.Update(dev, "node1", map[string]int{dev.Address: 10})
		got[dev.Address] = status.ResourceName
	}
	require.Equal(t, "nvidia.com/22bb", got["0000:04:00.1"])
	require.Equal(t, "huawei.com/ASCEND_950PR", got["0000:05:00.0"])
}
