package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestCronPolicyConfig(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.toml")
	loadPolicy := func(settings string) (*Config, error) {
		t.Helper()
		data := settings + `
[[projects]]
name = "test"
[projects.agent]
type = "demo"
[[projects.platforms]]
type = "chat"
`
		if err := os.WriteFile(path, []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
		return Load(path)
	}
	cfg, err := loadPolicy("")
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Cron.Enforce != nil || cfg.Cron.RequireNewPerRun != nil || cfg.Cron.MinIntervalMins != nil {
		t.Fatalf("absent settings must inherit scheduler defaults: %+v", cfg.Cron)
	}
	cfg, err = loadPolicy(`[cron]
enforce = false
require_new_per_run = false
min_interval_mins = 45
allowlist_ids = ["job-12"]
allowlist_desc_tokens = ["[ops]"]
session_mode = "reuse"
silent = true
`)
	if err != nil {
		t.Fatal(err)
	}
	c := cfg.Cron
	if c.Enforce == nil || *c.Enforce || c.RequireNewPerRun == nil || *c.RequireNewPerRun ||
		c.MinIntervalMins == nil || *c.MinIntervalMins != 45 || len(c.AllowlistIDs) != 1 || c.AllowlistIDs[0] != "job-12" ||
		len(c.AllowlistDescTokens) != 1 || c.AllowlistDescTokens[0] != "[ops]" ||
		c.SessionMode != "reuse" || c.Silent == nil || !*c.Silent {
		t.Fatalf("bad cron settings: %+v", c)
	}
	for _, value := range []string{"0", "-1"} {
		if _, err := loadPolicy("[cron]\nmin_interval_mins = " + value); err == nil || !strings.Contains(err.Error(), "cron.min_interval_mins") {
			t.Errorf("bad threshold %s: %v", value, err)
		}
	}
}
