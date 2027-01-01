package main

import (
	"io"
	"os"
	"strings"
	"testing"
)

// TestParseCronEditValue covers the value-coercion that runCronEdit applies
// before sending the JSON body to the management API. The server's
// updateJobField type-switch (core/cron.go) requires bools as JSON booleans
// and timeout_mins as a JSON number.
//
// Pre-fix bug: `silent` was missing from the bool case, so
// `cc-connect cron edit <id> silent true` shipped {"value": "true"} and the
// server rejected it. printCronEditUsage already documents `silent` as a
// bool, so the CLI parsing has to match.
func TestParseCronEditValue(t *testing.T) {
	tests := []struct {
		name      string
		field     string
		input     string
		want      any
		wantError bool
	}{
		// Boolean fields must round-trip as JSON booleans.
		{"enabled true", "enabled", "true", true, false},
		{"enabled false", "enabled", "false", false, false},
		{"mute true", "mute", "true", true, false},
		{"silent true (regression)", "silent", "true", true, false},
		{"silent false (regression)", "silent", "false", false, false},
		{"silent invalid", "silent", "yes please", nil, true},
		{"queue dispatch true", "queue_dispatch", "true", true, false},
		{"queue dispatch false", "queue_dispatch", "false", false, false},
		{"queue dispatch invalid", "queue_dispatch", "maybe", nil, true},

		// Numeric field.
		{"timeout_mins zero", "timeout_mins", "0", 0, false},
		{"timeout_mins positive", "timeout_mins", "60", 60, false},
		{"timeout_mins invalid", "timeout_mins", "soon", nil, true},

		// String fields fall through unchanged.
		{"cron_expr string", "cron_expr", "0 6 * * *", "0 6 * * *", false},
		{"description string", "description", "Daily standup", "Daily standup", false},
		{"session_mode string", "session_mode", "reuse", "reuse", false},
		{"queue board snapshot", "queue_board_snapshot", "A", "A", false},
		{"clear queue board snapshot", "queue_board_snapshot", "", "", false},
		{"primary executor clear", "primary_executor", "", "", false},
		{"fallback executors clear", "fallback_executors", "", "", false},
		{"fallback key clear", "fallback_key", "", "", false},
		{"unknown field defaults to string", "made_up_field", "anything", "anything", false},
	}

	for _, field := range []string{"queue_board_snapshot", "primary_executor", "fallback_executors", "fallback_key"} {
		if !cronEditAllowsEmpty(field) {
			t.Errorf("cronEditAllowsEmpty(%q) = false, want true", field)
		}
	}
	if cronEditAllowsEmpty("prompt") {
		t.Errorf("cronEditAllowsEmpty(prompt) = true, want false")
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := parseCronEditValue(tt.field, tt.input)
			if tt.wantError {
				if err == nil {
					t.Fatalf("parseCronEditValue(%q, %q) = (%v, nil), want error", tt.field, tt.input, got)
				}
				return
			}
			if err != nil {
				t.Fatalf("parseCronEditValue(%q, %q) returned unexpected error: %v", tt.field, tt.input, err)
			}
			if got != tt.want {
				t.Errorf("parseCronEditValue(%q, %q) = %v (%T), want %v (%T)",
					tt.field, tt.input, got, got, tt.want, tt.want)
			}
		})
	}
}

func TestCronEditUsageListsBoardSnapshotAsString(t *testing.T) {
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	stdout := os.Stdout
	os.Stdout = writer
	defer func() { os.Stdout = stdout }()
	printCronEditUsage()
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	raw, err := io.ReadAll(reader)
	if err != nil {
		t.Fatal(err)
	}
	_, fields, found := strings.Cut(string(raw), "Editable Fields (string):")
	if !strings.Contains(string(raw), "--override-policy") || !strings.Contains(string(raw), "last_started_at") {
		t.Errorf("missing override option or read-only start field:\n%s", raw)
	}
	textFields, _, _ := strings.Cut(fields, "Editable Fields (bool:")
	if !found || !strings.Contains(textFields, "queue_board_snapshot") || strings.Contains(textFields, "queue_dispatch") {
		t.Fatalf("snapshot is not listed as a string field:\n%s", raw)
	}
}
