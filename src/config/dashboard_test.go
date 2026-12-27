package config

import (
	"strings"
	"testing"
)

func TestLoadConfigContentDashboardDefaults(t *testing.T) {
	cfg, err := loadConfigContent("source:\n  type: http\n", "yaml")
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Dashboard.Enabled {
		t.Fatal("dashboard.enabled = true; want false by default")
	}
	if cfg.Dashboard.EventManagement {
		t.Fatal("dashboard.eventManagement = true; want false by default")
	}
	if cfg.Dashboard.Address != defaultDashboardAddress || cfg.Dashboard.DatabasePath != defaultDashboardDatabasePath {
		t.Fatalf("dashboard address/path = %q/%q; want defaults", cfg.Dashboard.Address, cfg.Dashboard.DatabasePath)
	}
	if cfg.Dashboard.Retention != "720h0m0s" || cfg.Dashboard.MaxStorageBytes != 1<<30 || cfg.Dashboard.MaxOutputBytes != 10<<20 {
		t.Fatalf("dashboard retention/limits = %q/%d/%d; want 30 days, 1 GiB and 10 MiB", cfg.Dashboard.Retention, cfg.Dashboard.MaxStorageBytes, cfg.Dashboard.MaxOutputBytes)
	}
	if cfg.Dashboard.MetricsWindow != "1h0m0s" || cfg.Dashboard.SampleInterval != "10s" {
		t.Fatalf("dashboard metric window/interval = %q/%q; want 1h/10s", cfg.Dashboard.MetricsWindow, cfg.Dashboard.SampleInterval)
	}
}

func TestLoadConfigContentDashboardEnvironmentOverrides(t *testing.T) {
	t.Setenv("EB_DASHBOARD__ENABLED", "true")
	t.Setenv("EB_DASHBOARD__DATABASEPATH", "/var/lib/events-bridge/dashboard.sqlite")
	t.Setenv("EB_DASHBOARD__METRICSWINDOW", "20m")
	t.Setenv("EB_DASHBOARD__EVENTMANAGEMENT", "true")

	cfg, err := loadConfigContent("source:\n  type: http\ndashboard:\n  enabled: false\n  metricsWindow: 1h\n", "yaml")
	if err != nil {
		t.Fatal(err)
	}
	if !cfg.Dashboard.Enabled || !cfg.Dashboard.EventManagement || cfg.Dashboard.DatabasePath != "/var/lib/events-bridge/dashboard.sqlite" || cfg.Dashboard.MetricsWindow != "20m" {
		t.Fatalf("dashboard config = %+v; want environment overrides", cfg.Dashboard)
	}
}

func TestLoadConfigContentRejectsUnsafeDashboardBindAndInvalidLimits(t *testing.T) {
	tests := []struct {
		name    string
		config  string
		wantErr string
	}{
		{
			name:    "non-local bind",
			config:  "source:\n  type: http\ndashboard:\n  enabled: true\n  address: 192.168.1.10:8081\n",
			wantErr: "loopback or unspecified IP",
		},
		{
			name:    "interval exceeds window",
			config:  "source:\n  type: http\ndashboard:\n  enabled: true\n  metricsWindow: 5s\n  sampleInterval: 10s\n",
			wantErr: "sampleInterval must not exceed metricsWindow",
		},
		{
			name:    "zero storage limit",
			config:  "source:\n  type: http\ndashboard:\n  enabled: true\n  maxStorageBytes: -1\n",
			wantErr: "maxStorageBytes and maxOutputBytes must be positive",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, err := loadConfigContent(test.config, "yaml")
			if err == nil || !strings.Contains(err.Error(), test.wantErr) {
				t.Fatalf("loadConfigContent() error = %v; want substring %q", err, test.wantErr)
			}
		})
	}
}

func TestLoadConfigContentAllowsExplicitContainerWildcardBind(t *testing.T) {
	cfg, err := loadConfigContent("source:\n  type: http\ndashboard:\n  enabled: true\n  address: 0.0.0.0:8081\n", "yaml")
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Dashboard.Address != "0.0.0.0:8081" {
		t.Fatalf("dashboard.address = %q; want configured wildcard", cfg.Dashboard.Address)
	}
}
