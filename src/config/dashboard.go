package config

import (
	"fmt"
	"net"
	"regexp"
	"strconv"
	"strings"
	"time"
)

const (
	defaultDashboardAddress         = "127.0.0.1:8081"
	defaultDashboardDatabasePath    = "./data/dashboard.sqlite"
	defaultDashboardRetention       = 30 * 24 * time.Hour
	defaultDashboardMaxStorageBytes = 1 << 30
	defaultDashboardMaxOutputBytes  = 10 << 20
	defaultDashboardMetricsWindow   = time.Hour
	defaultDashboardSampleInterval  = 10 * time.Second
)

// ValidateDashboardConfig checks dashboard settings without opening its store.
func ValidateDashboardConfig(cfg DashboardConfig) error {
	return normalizeDashboardConfig(&cfg)
}

func normalizeDashboardConfig(cfg *DashboardConfig) error {
	if cfg.Address == "" {
		cfg.Address = defaultDashboardAddress
	}
	if cfg.DatabasePath == "" {
		cfg.DatabasePath = defaultDashboardDatabasePath
	}
	if cfg.Retention == "" {
		cfg.Retention = defaultDashboardRetention.String()
	}
	if cfg.MaxStorageBytes == 0 {
		cfg.MaxStorageBytes = defaultDashboardMaxStorageBytes
	}
	if cfg.MaxOutputBytes == 0 {
		cfg.MaxOutputBytes = defaultDashboardMaxOutputBytes
	}
	if cfg.MetricsWindow == "" {
		cfg.MetricsWindow = defaultDashboardMetricsWindow.String()
	}
	if cfg.SampleInterval == "" {
		cfg.SampleInterval = defaultDashboardSampleInterval.String()
	}

	if !cfg.Enabled {
		return nil
	}
	for _, host := range cfg.AllowedHosts {
		if !allowedHostPattern.MatchString(host) {
			return fmt.Errorf("dashboard allowedHosts entry %q must be a host name without scheme, port, path or wildcard", host)
		}
	}
	host, port, err := net.SplitHostPort(cfg.Address)
	if err != nil || net.ParseIP(host) == nil || host != "0.0.0.0" && host != "::" && !net.ParseIP(host).IsLoopback() {
		return fmt.Errorf("dashboard address must use a loopback or unspecified IP address")
	}
	portNumber, err := strconv.Atoi(port)
	if err != nil || portNumber < 1 || portNumber > 65535 {
		return fmt.Errorf("dashboard address must include a valid TCP port")
	}
	if strings.TrimSpace(cfg.DatabasePath) == "" {
		return fmt.Errorf("dashboard databasePath cannot be empty")
	}
	if _, err := positiveDuration("dashboard retention", cfg.Retention); err != nil {
		return err
	}
	window, err := positiveDuration("dashboard metricsWindow", cfg.MetricsWindow)
	if err != nil {
		return err
	}
	interval, err := positiveDuration("dashboard sampleInterval", cfg.SampleInterval)
	if err != nil {
		return err
	}
	if interval > window {
		return fmt.Errorf("dashboard sampleInterval must not exceed metricsWindow")
	}
	if cfg.MaxStorageBytes < 1 || cfg.MaxOutputBytes < 1 {
		return fmt.Errorf("dashboard maxStorageBytes and maxOutputBytes must be positive")
	}
	return nil
}

// allowedHostPattern accepts a host name without port. Underscores occur in container names.
var allowedHostPattern = regexp.MustCompile(`^[A-Za-z0-9_]([A-Za-z0-9_-]*[A-Za-z0-9_])?(\.[A-Za-z0-9_]([A-Za-z0-9_-]*[A-Za-z0-9_])?)*$`)

func positiveDuration(name, value string) (time.Duration, error) {
	duration, err := time.ParseDuration(value)
	if err != nil || duration <= 0 {
		return 0, fmt.Errorf("%s must be a positive duration", name)
	}
	return duration, nil
}
