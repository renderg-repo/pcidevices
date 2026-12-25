package pciids

import (
	"bufio"
	"fmt"
	"os"
	"strings"

	"github.com/jaypipes/pcidb"
	"github.com/sirupsen/logrus"
)

const (
	EnvPCIDBPath         = "PCIDB_PATH"
	EnvCustomPCIIDs      = "CUSTOM_PCI_IDS_PATH"
	DefaultPCIDBPath     = "/usr/share/hwdata/pci.ids"
	maxScannerLineSize   = 1024 * 1024
	maxRenderedLineBytes = 60 * 1024
)

// reservedAbsentIDs protects PCI IDs that orbit-operator expects to fall back to raw hex IDs.
var reservedAbsentIDs = map[string]bool{
	"10de:22bb": true,
}

type customDevice struct {
	id         string
	name       string
	subdevices []string
}

type parsedCustom struct {
	vendorOrder   []string
	vendorNames   map[string]string
	vendorDevices map[string][]*customDevice
	addedKeys     map[string]string
}

// ApplyCustomOverrides merges optional CUSTOM_PCI_IDS_PATH additions onto PCIDB_PATH, self-checks
// the merged file with pcidb, and updates PCIDB_PATH; on any failure it falls back to the baseline.
func ApplyCustomOverrides() {
	basePath := strings.TrimSpace(os.Getenv(EnvPCIDBPath))
	if basePath == "" {
		basePath = DefaultPCIDBPath
	}
	customPath := strings.TrimSpace(os.Getenv(EnvCustomPCIIDs))
	if customPath == "" {
		logrus.Infof("pciids: %s not set, using baseline %s", EnvCustomPCIIDs, basePath)
		return
	}
	fi, err := os.Stat(customPath)
	if err != nil {
		if os.IsNotExist(err) {
			logrus.Infof("pciids: custom file %s does not exist, using baseline %s", customPath, basePath)
			return
		}
		logrus.Errorf("pciids: failed to stat custom file %s, falling back to baseline %s: %v", customPath, basePath, err)
		return
	}
	if fi.IsDir() {
		logrus.Warnf("pciids: custom path %s is a directory, falling back to baseline %s", customPath, basePath)
		return
	}

	mergedPath, err := MergeAndVerify(basePath, customPath, "")
	if err != nil {
		logrus.Errorf("pciids: failed to apply custom overrides from %s, falling back to baseline %s: %v", customPath, basePath, err)
		return
	}
	if mergedPath == "" || mergedPath == basePath {
		logrus.Infof("pciids: no valid new entries in %s, keeping baseline %s", customPath, basePath)
		return
	}
	if err := os.Setenv(EnvPCIDBPath, mergedPath); err != nil {
		_ = os.Remove(mergedPath)
		logrus.Errorf("pciids: failed to set %s=%s, falling back to baseline %s: %v", EnvPCIDBPath, mergedPath, basePath, err)
		return
	}
	logrus.Infof("pciids: applied custom overrides from %s to %s", customPath, mergedPath)
}

// MergeAndVerify merges validated custom additions onto basePath into a temp file under tempDir
// and self-checks the output via pcidb. Returns basePath when no new entries were added.
func MergeAndVerify(basePath, customPath, tempDir string) (string, error) {
	baseLines, baseVendors, baseDevices, vendorEndLine, firstClassLine, err := parseBaseline(basePath)
	if err != nil {
		return "", fmt.Errorf("read baseline %s: %w", basePath, err)
	}
	custom, err := parseCustom(customPath, baseVendors, baseDevices)
	if err != nil {
		return "", fmt.Errorf("read custom %s: %w", customPath, err)
	}

	hasAdditions := len(custom.addedKeys) > 0
	if !hasAdditions {
		for _, vid := range custom.vendorOrder {
			if _, exists := baseVendors[vid]; !exists {
				hasAdditions = true
				break
			}
		}
	}
	if !hasAdditions {
		return basePath, nil
	}

	mergedLines := buildMergedLines(baseLines, baseVendors, vendorEndLine, firstClassLine, custom)

	tmpFile, err := os.CreateTemp(tempDir, "pcidevices-pci-*.ids")
	if err != nil {
		return "", fmt.Errorf("create temp pci.ids: %w", err)
	}
	tmpPath := tmpFile.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	writer := bufio.NewWriter(tmpFile)
	for _, line := range mergedLines {
		if _, err := writer.WriteString(line); err != nil {
			_ = tmpFile.Close()
			return "", fmt.Errorf("write merged pci.ids: %w", err)
		}
		if err := writer.WriteByte('\n'); err != nil {
			_ = tmpFile.Close()
			return "", fmt.Errorf("write newline to merged pci.ids: %w", err)
		}
	}
	if err := writer.Flush(); err != nil {
		_ = tmpFile.Close()
		return "", fmt.Errorf("flush merged pci.ids: %w", err)
	}
	if err := tmpFile.Chmod(0644); err != nil {
		_ = tmpFile.Close()
		return "", fmt.Errorf("chmod merged pci.ids: %w", err)
	}
	if err := tmpFile.Close(); err != nil {
		return "", fmt.Errorf("close merged pci.ids: %w", err)
	}

	if err := verifyMergedDB(tmpPath, baseVendors, baseDevices, custom.addedKeys, firstClassLine < len(baseLines)); err != nil {
		return "", fmt.Errorf("self-check merged pci.ids: %w", err)
	}

	cleanup = false
	return tmpPath, nil
}

func parseBaseline(path string) (
	lines []string,
	vendors map[string]string,
	devices map[string]string,
	vendorEndLine map[string]int,
	firstClassLine int,
	err error,
) {
	f, err := os.Open(path)
	if err != nil {
		return nil, nil, nil, nil, 0, err
	}
	defer f.Close()

	vendors = make(map[string]string)
	devices = make(map[string]string)
	vendorEndLine = make(map[string]int)
	firstClassLine = -1

	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 64*1024), maxScannerLineSize)

	inClassBlock := false
	curVendor := ""

	for scanner.Scan() {
		line := strings.TrimSuffix(scanner.Text(), "\r")
		idx := len(lines)
		lines = append(lines, line)

		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if strings.HasPrefix(line, "C ") {
			inClassBlock = true
			curVendor = ""
			if firstClassLine < 0 {
				firstClassLine = idx
			}
			continue
		}
		if inClassBlock {
			continue
		}
		if !strings.HasPrefix(line, "\t") {
			vid, name, ok := parseIDAndName(line)
			if !ok {
				curVendor = ""
				continue
			}
			curVendor = vid
			vendors[vid] = name
			vendorEndLine[vid] = idx + 1
			continue
		}
		if curVendor == "" {
			continue
		}
		if strings.HasPrefix(line, "\t\t") {
			vendorEndLine[curVendor] = idx + 1
			continue
		}
		did, name, ok := parseIDAndName(line[1:])
		if ok {
			devices[curVendor+":"+did] = name
			vendorEndLine[curVendor] = idx + 1
		}
	}
	if err := scanner.Err(); err != nil {
		return nil, nil, nil, nil, 0, err
	}
	if firstClassLine < 0 {
		firstClassLine = len(lines)
	}
	return lines, vendors, devices, vendorEndLine, firstClassLine, nil
}

func parseCustom(path string, baseVendors, baseDevices map[string]string) (*parsedCustom, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	if fi, statErr := f.Stat(); statErr == nil && fi.IsDir() {
		return nil, fmt.Errorf("custom path %s is a directory", path)
	}

	res := &parsedCustom{
		vendorNames:   make(map[string]string),
		vendorDevices: make(map[string][]*customDevice),
		addedKeys:     make(map[string]string),
	}

	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 64*1024), maxScannerLineSize)

	var (
		curVendor       string
		curDev          *customDevice
		inRejectedClass bool
		lineNo          int
	)

	for scanner.Scan() {
		lineNo++
		line := strings.TrimSuffix(scanner.Text(), "\r")
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		if line == "C" || strings.HasPrefix(line, "C ") || strings.HasPrefix(line, "C\t") {
			logrus.Warnf("pciids: custom line %d rejected class block entry", lineNo)
			inRejectedClass = true
			curVendor = ""
			curDev = nil
			continue
		}

		if strings.HasPrefix(line, "\t\t") {
			if inRejectedClass || curVendor == "" || curDev == nil {
				logrus.Warnf("pciids: custom line %d skipped orphan subdevice", lineNo)
				continue
			}
			svid, sdid, name, ok := parseSubdeviceLine(line[2:])
			if !ok {
				logrus.Warnf("pciids: custom line %d skipped malformed subdevice", lineNo)
				continue
			}
			rendered := fmt.Sprintf("\t\t%s %s  %s", svid, sdid, name)
			if len(rendered) > maxRenderedLineBytes {
				logrus.Warnf("pciids: custom line %d skipped oversized subdevice line (%d bytes)", lineNo, len(rendered))
				continue
			}
			curDev.subdevices = append(curDev.subdevices, rendered)
			continue
		}

		if strings.HasPrefix(line, "\t") {
			curDev = nil
			if inRejectedClass || curVendor == "" {
				logrus.Warnf("pciids: custom line %d skipped orphan device without valid vendor", lineNo)
				continue
			}
			did, name, ok := parseIDAndName(line[1:])
			if !ok {
				logrus.Warnf("pciids: custom line %d skipped malformed device", lineNo)
				continue
			}
			if renderedLen := len(fmt.Sprintf("\t%s  %s", did, name)); renderedLen > maxRenderedLineBytes {
				logrus.Warnf("pciids: custom line %d skipped oversized device line (%d bytes)", lineNo, renderedLen)
				continue
			}
			key := curVendor + ":" + did
			if reservedAbsentIDs[key] {
				logrus.Warnf("pciids: custom line %d rejected reserved absent PCI ID %s", lineNo, key)
				continue
			}
			if _, exists := baseDevices[key]; exists {
				logrus.Warnf("pciids: custom line %d skipped baseline PCI device %s", lineNo, key)
				continue
			}
			if _, dup := res.addedKeys[key]; dup {
				logrus.Warnf("pciids: custom line %d skipped duplicate custom PCI device %s", lineNo, key)
				continue
			}
			dev := &customDevice{id: did, name: name}
			res.vendorDevices[curVendor] = append(res.vendorDevices[curVendor], dev)
			res.addedKeys[key] = name
			curDev = dev
			continue
		}

		inRejectedClass = false
		curDev = nil
		vid, name, ok := parseIDAndName(line)
		if !ok {
			logrus.Warnf("pciids: custom line %d skipped malformed vendor line", lineNo)
			curVendor = ""
			continue
		}
		if renderedLen := len(fmt.Sprintf("%s  %s", vid, name)); renderedLen > maxRenderedLineBytes {
			logrus.Warnf("pciids: custom line %d skipped oversized vendor line (%d bytes)", lineNo, renderedLen)
			curVendor = ""
			continue
		}
		if baseName, exists := baseVendors[vid]; exists {
			if name != baseName {
				logrus.Warnf("pciids: custom line %d preserving baseline vendor %s name %q (ignored %q)", lineNo, vid, baseName, name)
			}
			curVendor = vid
			continue
		}
		if prevName, exists := res.vendorNames[vid]; exists {
			if name != prevName {
				logrus.Warnf("pciids: custom line %d keeping first custom vendor %s name %q (ignored %q)", lineNo, vid, prevName, name)
			}
		} else {
			res.vendorNames[vid] = name
			res.vendorOrder = append(res.vendorOrder, vid)
		}
		curVendor = vid
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	return res, nil
}

func buildMergedLines(
	baseLines []string,
	baseVendors map[string]string,
	vendorEndLine map[string]int,
	firstClassLine int,
	custom *parsedCustom,
) []string {
	insertAfterLine := make(map[int][]*customDevice)
	for vid, devs := range custom.vendorDevices {
		if _, exists := baseVendors[vid]; !exists || len(devs) == 0 {
			continue
		}
		endIdx := vendorEndLine[vid]
		insertAfterLine[endIdx] = append(insertAfterLine[endIdx], devs...)
	}

	out := make([]string, 0, len(baseLines)+len(custom.addedKeys)*2+len(custom.vendorOrder))
	emitNewVendors := func() {
		for _, vid := range custom.vendorOrder {
			if _, exists := baseVendors[vid]; exists {
				continue
			}
			out = append(out, fmt.Sprintf("%s  %s", vid, custom.vendorNames[vid]))
			for _, dev := range custom.vendorDevices[vid] {
				out = append(out, fmt.Sprintf("\t%s  %s", dev.id, dev.name))
				out = append(out, dev.subdevices...)
			}
		}
	}

	emittedNewVendors := false
	for i, line := range baseLines {
		if i == firstClassLine && !emittedNewVendors {
			emitNewVendors()
			emittedNewVendors = true
		}
		out = append(out, line)
		if devs := insertAfterLine[i+1]; len(devs) > 0 {
			for _, dev := range devs {
				out = append(out, fmt.Sprintf("\t%s  %s", dev.id, dev.name))
				out = append(out, dev.subdevices...)
			}
		}
	}
	if !emittedNewVendors {
		emitNewVendors()
	}
	return out
}

func verifyMergedDB(
	mergedPath string,
	baseVendors, baseDevices, addedKeys map[string]string,
	expectClasses bool,
) (retErr error) {
	defer func() {
		if r := recover(); r != nil {
			retErr = fmt.Errorf("pcidb panicked while parsing %s: %v", mergedPath, r)
		}
	}()

	db, err := pcidb.New(pcidb.WithDirectPath(mergedPath))
	if err != nil {
		return err
	}
	if expectClasses && len(db.Classes) == 0 {
		return fmt.Errorf("merged pci.ids truncated: missing PCI class blocks")
	}
	if len(db.Vendors) < len(baseVendors) {
		return fmt.Errorf("merged pci.ids truncated: vendors %d < baseline %d", len(db.Vendors), len(baseVendors))
	}

	for key := range reservedAbsentIDs {
		parts := strings.SplitN(key, ":", 2)
		if len(parts) == 2 {
			if _, found := db.Products[parts[0]+parts[1]]; found {
				return fmt.Errorf("reserved absent PCI ID %s unexpectedly present", key)
			}
		}
	}

	for _, spot := range []string{"10de:2c02", "10de:2204", "10de:2684", "10de:2702", "10de:22e9"} {
		expectedName, inBase := baseDevices[spot]
		if !inBase {
			continue
		}
		parts := strings.SplitN(spot, ":", 2)
		prod, ok := db.Products[parts[0]+parts[1]]
		if !ok || prod == nil || prod.Name != expectedName {
			return fmt.Errorf("baseline PCI device %s integrity check failed", spot)
		}
	}
	if expectedNVIDIA, ok := baseVendors["10de"]; ok {
		if v := db.Vendors["10de"]; v == nil || v.Name != expectedNVIDIA {
			return fmt.Errorf("baseline vendor 10de integrity check failed")
		}
	}

	for key, expectedName := range addedKeys {
		parts := strings.SplitN(key, ":", 2)
		if len(parts) != 2 {
			continue
		}
		prod, ok := db.Products[parts[0]+parts[1]]
		if !ok || prod == nil || prod.Name != expectedName {
			return fmt.Errorf("custom PCI device %s missing after merge", key)
		}
	}
	return nil
}

func parseIDAndName(s string) (string, string, bool) {
	if len(s) < 6 {
		return "", "", false
	}
	if s[0] == ' ' || s[0] == '\t' {
		return "", "", false
	}
	id := strings.ToLower(s[:4])
	if !isHex4(id) {
		return "", "", false
	}
	if s[4] != ' ' && s[4] != '\t' {
		return "", "", false
	}
	name := strings.TrimSpace(s[4:])
	if name == "" || hasControlChar(name) {
		return "", "", false
	}
	return id, name, true
}

func parseSubdeviceLine(s string) (string, string, string, bool) {
	if len(s) < 11 {
		return "", "", "", false
	}
	if s[0] == ' ' || s[0] == '\t' {
		return "", "", "", false
	}
	svid := strings.ToLower(s[:4])
	if !isHex4(svid) || (s[4] != ' ' && s[4] != '\t') {
		return "", "", "", false
	}
	rest := strings.TrimLeft(s[4:], " \t")
	if len(rest) < 6 {
		return "", "", "", false
	}
	sdid := strings.ToLower(rest[:4])
	if !isHex4(sdid) || (rest[4] != ' ' && rest[4] != '\t') {
		return "", "", "", false
	}
	name := strings.TrimSpace(rest[4:])
	if name == "" || hasControlChar(name) {
		return "", "", "", false
	}
	return svid, sdid, name, true
}

func isHex4(s string) bool {
	if len(s) != 4 {
		return false
	}
	for i := 0; i < 4; i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

func hasControlChar(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] < 0x20 || s[i] == 0x7f {
			return true
		}
	}
	return false
}
