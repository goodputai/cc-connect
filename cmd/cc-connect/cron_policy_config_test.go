package main

import (
	"reflect"
	"testing"

	"github.com/chenhg5/cc-connect/config"
	"github.com/chenhg5/cc-connect/core"
)

func TestResolveCronPolicy(t *testing.T) {
	p := resolveCronPolicy(config.CronConfig{SessionMode: "new_per_run"})
	if !reflect.DeepEqual(p, core.DefaultCronPolicy()) {
		t.Fatalf("unexpected defaults: %+v", p)
	}
	if p.Validate(&core.CronJob{CronExpr: "@daily"}, false) == nil {
		t.Fatal("global session default must not satisfy explicit per-job mode")
	}
	off, mins := false, 60
	p = resolveCronPolicy(config.CronConfig{
		MinIntervalMins: &mins, RequireNewPerRun: &off,
		AllowlistIDs: []string{"a"}, AllowlistDescTokens: []string{"[ops]"},
	})
	for _, tc := range []struct {
		job  core.CronJob
		deny bool
	}{
		{core.CronJob{CronExpr: "@hourly"}, false},
		{core.CronJob{CronExpr: "@every 59m"}, true},
		{core.CronJob{ID: "a", CronExpr: "@every 1m"}, false},
		{core.CronJob{Description: "poll [ops]", CronExpr: "@every 1m"}, false},
	} {
		if err := p.Validate(&tc.job, false); (err != nil) != tc.deny {
			t.Errorf("job=%+v, deny=%t, got %v", tc.job, tc.deny, err)
		}
	}
	if resolveCronPolicy(config.CronConfig{Enforce: &off}).Enforce {
		t.Fatal("explicit enforce=false ignored")
	}
}
