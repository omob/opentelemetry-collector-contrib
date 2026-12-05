// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//go:build linux

package networkscraper

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/shirou/gopsutil/v4/common"
	"github.com/shirou/gopsutil/v4/net"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/scraper/scrapertest"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"

	"github.com/open-telemetry/opentelemetry-collector-contrib/receiver/hostmetricsreceiver/internal/scraper/networkscraper/internal/metadata"
)

// TestGetTCPConnectionStatusCountsMatchesGopsutilLinuxStateNames guards against the
// state name strings in allTCPStates drifting from what gopsutil's Linux
// implementation actually reports (e.g. "FIN_WAIT1", not "FIN_WAIT_1" - that's the
// Windows spelling). A mismatch doesn't drop real connections (map indexing still
// works via the real, correctly-spelled key), but it does mean the mismatched state
// never gets an explicit zero when idle, and the wrongly-spelled key sits in the
// map permanently pinned at zero.
func TestGetTCPConnectionStatusCountsMatchesGopsutilLinuxStateNames(t *testing.T) {
	connections := []net.ConnectionStat{
		{Status: "FIN_WAIT1"},
		{Status: "FIN_WAIT1"},
		{Status: "FIN_WAIT2"},
		{Status: "ESTABLISHED"},
	}

	counts := getTCPConnectionStatusCounts(connections)

	assert.Equal(t, int64(2), counts["FIN_WAIT1"])
	assert.Equal(t, int64(1), counts["FIN_WAIT2"])
	assert.Equal(t, int64(1), counts["ESTABLISHED"])

	// Every other known state should still be pre-seeded at zero.
	assert.Equal(t, int64(0), counts["LISTEN"])
	assert.Equal(t, int64(0), counts["TIME_WAIT"])

	// The old, wrongly-spelled Windows-style keys must not appear at all.
	_, hasUnderscoreVariant1 := counts["FIN_WAIT_1"]
	_, hasUnderscoreVariant2 := counts["FIN_WAIT_2"]
	assert.False(t, hasUnderscoreVariant1, "FIN_WAIT_1 (Windows spelling) should not appear in Linux TCP state counts")
	assert.False(t, hasUnderscoreVariant2, "FIN_WAIT_2 (Windows spelling) should not appear in Linux TCP state counts")

	// "DELETE" is a Windows-only state (see gopsutil's net_windows.go); gopsutil's
	// Linux tcpStatuses map never produces it, so it must not be pre-seeded either.
	_, hasDelete := counts["DELETE"]
	assert.False(t, hasDelete, "DELETE (Windows-only state) should not appear in Linux TCP state counts")

	assert.Len(t, counts, len(allTCPStates), "no extra, unexpected keys should be present")
}

const netDevHeader = `Inter-|   Receive                                                |  Transmit
 face |bytes    packets errs drop fifo frame compressed multicast|bytes    packets errs drop fifo colls carrier compressed
`

const tcpHeader = "  sl  local_address rem_address   st tx_queue rx_queue tr tm->when retrnsmt   uid  timeout inode\n"

// A listener on 0.0.0.0:8080.
const tcpListen = "   0: 00000000:1F90 00000000:0000 0A 00000000:00000000 00:00000000 00000000     0        0 1001 1 0000000000000000 100 0 0 10 0\n"

// fakeRoot lays out a root_path whose proc/net links to self/net, as on a real host: self/net holds the
// reader's namespace, proc/1/net the host's.
func fakeRoot(t *testing.T, withPID1 bool) string {
	t.Helper()
	root := t.TempDir()
	proc := filepath.Join(root, "proc")
	writeNet(t, filepath.Join(proc, "self", "net"), "eth0", "")
	require.NoError(t, os.Symlink("self/net", filepath.Join(proc, "net")))
	if withPID1 {
		writeNet(t, filepath.Join(proc, "1", "net"), "ens3", tcpListen)
	}
	return root
}

func writeNet(t *testing.T, dir, iface, tcp string) {
	t.Helper()
	require.NoError(t, os.MkdirAll(dir, 0o755))
	dev := netDevHeader + "    lo: 10 1 0 0 0 0 0 0 10 1 0 0 0 0 0 0\n  " + iface + ": 100 2 0 0 0 0 0 0 200 3 0 0 0 0 0 0\n"
	require.NoError(t, os.WriteFile(filepath.Join(dir, "dev"), []byte(dev), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "tcp"), []byte(tcpHeader+tcp), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "tcp6"), []byte(tcpHeader), 0o600))
}

func scrapeUnderRoot(t *testing.T, root string, logger *zap.Logger) pmetric.Metrics {
	t.Helper()
	settings := scrapertest.NewNopSettings(metadata.Type)
	settings.Logger = logger
	scraper, err := newNetworkScraper(t.Context(), settings, &Config{MetricsBuilderConfig: metadata.NewDefaultMetricsBuilderConfig()})
	require.NoError(t, err)
	scraper.bootTime = func(context.Context) (uint64, error) { return 100, nil }

	ctx := context.WithValue(t.Context(), common.EnvKey, common.EnvMap{common.HostProcEnvKey: filepath.Join(root, "proc")})
	require.NoError(t, scraper.start(ctx, componenttest.NewNopHost()))
	md, _ := scraper.scrape(ctx)
	return md
}

func devices(md pmetric.Metrics) []string {
	var found []string
	metrics := md.ResourceMetrics().At(0).ScopeMetrics().At(0).Metrics()
	for i := range metrics.Len() {
		if metrics.At(i).Name() != "system.network.io" {
			continue
		}
		points := metrics.At(i).Sum().DataPoints()
		for j := range points.Len() {
			device, _ := points.At(j).Attributes().Get("device")
			if !slices.Contains(found, device.Str()) {
				found = append(found, device.Str())
			}
		}
	}
	return found
}

func listening(md pmetric.Metrics) int64 {
	metrics := md.ResourceMetrics().At(0).ScopeMetrics().At(0).Metrics()
	for i := range metrics.Len() {
		if metrics.At(i).Name() != "system.network.connections" {
			continue
		}
		points := metrics.At(i).Sum().DataPoints()
		for j := range points.Len() {
			if state, _ := points.At(j).Attributes().Get("state"); state.Str() == "LISTEN" {
				return points.At(j).IntValue()
			}
		}
	}
	return -1
}

func TestScrapeUnderRootPathReadsHostNetworkNamespace(t *testing.T) {
	core, logs := observer.New(zap.WarnLevel)
	md := scrapeUnderRoot(t, fakeRoot(t, true), zap.New(core))

	assert.ElementsMatch(t, []string{"lo", "ens3"}, devices(md))
	assert.Equal(t, int64(1), listening(md))
	assert.Zero(t, logs.Len())
}

func TestScrapeUnderRootPathFallsBackWhenPID1IsUnreadable(t *testing.T) {
	core, logs := observer.New(zap.WarnLevel)
	md := scrapeUnderRoot(t, fakeRoot(t, false), zap.New(core))

	assert.ElementsMatch(t, []string{"lo", "eth0"}, devices(md))
	assert.Equal(t, int64(0), listening(md))
	require.Equal(t, 1, logs.Len())
	assert.Contains(t, logs.All()[0].Message, "host's network namespace")
}
