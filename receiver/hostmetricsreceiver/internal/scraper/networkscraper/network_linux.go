// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//go:build linux

package networkscraper // import "github.com/open-telemetry/opentelemetry-collector-contrib/receiver/hostmetricsreceiver/internal/scraper/networkscraper"

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/shirou/gopsutil/v4/common"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.uber.org/zap"

	"github.com/open-telemetry/opentelemetry-collector-contrib/internal/gopsutilenv"
)

const (
	conntrackMetricsLen = 2
)

// allTCPStates lists the TCP connection state names gopsutil's Linux implementation
// reports (see shirou/gopsutil/v4/net/net_linux.go's tcpStatuses map), so that states
// with zero current connections are still reported as an explicit zero.
var allTCPStates = []string{
	"CLOSE_WAIT",
	"CLOSE",
	"CLOSING",
	"ESTABLISHED",
	"FIN_WAIT1",
	"FIN_WAIT2",
	"LAST_ACK",
	"LISTEN",
	"SYN_SENT",
	"SYN_RECV",
	"TIME_WAIT",
}

func (s *networkScraper) recordNetworkConntrackMetrics(ctx context.Context) error {
	if !s.config.MetricsBuilderConfig.Metrics.SystemNetworkConntrackCount.Enabled && !s.config.MetricsBuilderConfig.Metrics.SystemNetworkConntrackMax.Enabled {
		return nil
	}
	now := pcommon.NewTimestampFromTime(time.Now())
	conntrack, err := s.conntrack(ctx)
	if err != nil {
		return fmt.Errorf("failed to read conntrack info: %w", err)
	}
	s.mb.RecordSystemNetworkConntrackCountDataPoint(now, conntrack[0].ConnTrackCount)
	s.mb.RecordSystemNetworkConntrackMaxDataPoint(now, conntrack[0].ConnTrackMax)
	return nil
}

// hostNetworkProc returns <root_path>/proc/1 when root_path is set and PID 1's net/dev can be read.
// <root_path>/proc/net is a link to self/net, the network namespace of the process reading it, so in a
// container it holds the container's interfaces rather than the host's. PID 1 is in the host's.
func hostNetworkProc(ctx context.Context, logger *zap.Logger) string {
	procPath := gopsutilenv.GetEnvWithContext(ctx, string(common.HostProcEnvKey), "/proc")
	if procPath == "/proc" {
		return ""
	}
	pid1 := filepath.Join(procPath, "1")
	f, err := os.Open(filepath.Join(pid1, "net", "dev"))
	if err != nil {
		logger.Warn("Cannot read the host's network namespace through PID 1; network metrics will describe the Collector's own namespace. Run the Collector in the host's network namespace to report the host's interfaces.", zap.Error(err))
		return ""
	}
	_ = f.Close()
	return pid1
}
