package main

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/chenhg5/cc-connect/config"
)

func TestProjectMaxToolStepsPerTurn(t *testing.T) {
	for _, tc := range []struct {
		agent, setting string
		want           int
	}{
		{"antigravity", "", 20}, {"antigravity", "0", 0}, {"antigravity", "-1", 0}, {"antigravity", "5", 5},
		{"codex", "", 0}, {"codex", "5", 5}, {"claudecode", "", 0}, {"claudecode", "5", 5},
	} {
		t.Run(tc.agent+"/"+tc.setting, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "config.toml")
			text := "[[projects]]\nname = \"test-project\"\n"
			if tc.setting != "" {
				text += fmt.Sprintf("max_tool_steps_per_turn = %s\n", tc.setting)
			}
			text += fmt.Sprintf("[projects.agent]\ntype = %q\n[projects.agent.options]\nwork_dir = %q\n[[projects.platforms]]\ntype = \"feishu\"\n", tc.agent, dir)
			if err := os.WriteFile(path, []byte(text), 0600); err != nil {
				t.Fatal(err)
			}
			cfg, err := config.Load(path)
			if err != nil {
				t.Fatal(err)
			}
			project := cfg.Projects[0]
			if (project.MaxToolStepsPerTurn == nil) != (tc.setting == "") {
				t.Fatal("unset and explicit tool step limits were not distinguished")
			}
			if got := resolveMaxToolStepsPerTurn(project); got != tc.want {
				t.Fatalf("limit = %d, want %d", got, tc.want)
			}
		})
	}
}
