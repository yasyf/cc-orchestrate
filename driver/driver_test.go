package driver

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestRegistryDefaults(t *testing.T) {
	want := []Name{Claude, CursorAgent, CursorCloud}
	if !reflect.DeepEqual(Precedence, want) {
		t.Fatalf("Precedence = %v, want %v", Precedence, want)
	}
	for _, name := range want {
		d, ok := Get(name)
		if !ok {
			t.Fatalf("driver %q not registered", name)
		}
		if d.Name() != name {
			t.Errorf("Get(%q).Name() = %q", name, d.Name())
		}
	}
	if _, ok := Get("nonexistent"); ok {
		t.Fatal("expected nonexistent driver lookup to fail")
	}
	if err := Validate("nonexistent"); err == nil {
		t.Fatal("expected Validate(nonexistent) to fail")
	}
}

func TestNormalizeGitRemoteURL(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{"git@github.com:yasyf/cc-orchestrate.git", "https://github.com/yasyf/cc-orchestrate"},
		{"ssh://git@github.com/yasyf/cc-orchestrate.git", "https://github.com/yasyf/cc-orchestrate"},
		{"https://github.com/yasyf/cc-orchestrate.git", "https://github.com/yasyf/cc-orchestrate"},
		{"https://github.com/yasyf/cc-orchestrate", "https://github.com/yasyf/cc-orchestrate"},
		{"git@gitlab.example.com:group/sub/repo.git", "https://gitlab.example.com/group/sub/repo"},
		{"   ", ""},
	}
	for _, tc := range cases {
		t.Run(tc.in, func(t *testing.T) {
			if got := NormalizeGitRemoteURL(tc.in); got != tc.want {
				t.Errorf("NormalizeGitRemoteURL(%q) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}
}

func TestClaudeDriverCommandsAndTranscript(t *testing.T) {
	orig := lookupPath
	t.Cleanup(func() { lookupPath = orig })

	d := &ClaudeDriver{}
	lookupPath = func(file string) (string, error) {
		if file == "claude" {
			return "/usr/local/bin/claude", nil
		}
		return "", errors.New("not found")
	}
	if !d.Available() {
		t.Fatal("expected ClaudeDriver to be available when claude is on PATH")
	}
	got := d.SpawnCommand(SpawnSpec{
		SessionID:    "sid-1",
		ChannelID:    "plugin:cc-orchestrate@marketplace",
		SettingsJSON: `{"hooks":{}}`,
		SystemBrief:  "brief",
		Prompt:       "fix tests",
	})
	want := []string{
		"claude", "--permission-mode", "bypassPermissions",
		"--session-id", "sid-1",
		"--channels", "plugin:cc-orchestrate@marketplace",
		"--settings", `{"hooks":{}}`,
		"--append-system-prompt", "brief",
		"fix tests",
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("SpawnCommand = %v, want %v", got, want)
	}

	lookupPath = func(file string) (string, error) {
		if file == "ccp" {
			return "/opt/bin/ccp", nil
		}
		return "", errors.New("not found")
	}
	resumed := d.ResumeCommand(ResumeSpec{
		SessionID:    "sid-1",
		ChannelID:    "chan",
		SettingsJSON: `{}`,
		SystemBrief:  "brief",
		Model:        "opus",
	})
	wantResume := []string{
		"/opt/bin/ccp", "run", "--permission-mode", "bypassPermissions",
		"--resume", "sid-1",
		"--channels", "chan",
		"--settings", `{}`,
		"--append-system-prompt", "brief",
		"--model", "opus",
	}
	if !reflect.DeepEqual(resumed, wantResume) {
		t.Fatalf("ResumeCommand = %v, want %v", resumed, wantResume)
	}

	tmp := t.TempDir()
	t.Setenv("CLAUDE_CONFIG_DIR", tmp)
	p := filepath.Join(tmp, "projects", "slug-a", "sid-1.jsonl")
	if err := os.MkdirAll(filepath.Dir(p), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte("{}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	foundPath, ok, err := d.FindTranscript("sid-1")
	if err != nil || !ok || foundPath != p {
		t.Fatalf("FindTranscript = (%q, %v, %v), want (%q, true, nil)", foundPath, ok, err, p)
	}
}

func TestCursorAgentDriverCommandsAndTranscript(t *testing.T) {
	orig := lookupPath
	t.Cleanup(func() { lookupPath = orig })

	lookupPath = func(file string) (string, error) {
		if file == "cursor-agent" {
			return "/usr/local/bin/cursor-agent", nil
		}
		return "", errors.New("not found")
	}
	d := &CursorAgentDriver{}
	if !d.Available() {
		t.Fatal("expected CursorAgentDriver to be available")
	}
	got := d.SpawnCommand(SpawnSpec{
		Scope:  "/work/repo",
		Model:  "claude-4-sonnet",
		Prompt: "implement feature",
	})
	want := []string{"cursor-agent", "--always-approve", "--workspace", "/work/repo", "--model", "claude-4-sonnet", "implement feature"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("SpawnCommand = %v, want %v", got, want)
	}

	resumed := d.ResumeCommand(ResumeSpec{
		Scope:     "/work/repo",
		SessionID: "conv-123",
	})
	wantResume := []string{"cursor-agent", "--always-approve", "--workspace", "/work/repo", "--resume", "conv-123"}
	if !reflect.DeepEqual(resumed, wantResume) {
		t.Fatalf("ResumeCommand = %v, want %v", resumed, wantResume)
	}

	tmp := t.TempDir()
	t.Setenv(CursorConfigDirEnv, tmp)
	older := filepath.Join(tmp, "projects", "proj-a", "agent-transcripts", "conv-123.jsonl")
	newer := filepath.Join(tmp, "projects", "proj-b", "agent-transcripts", "conv-123", "conv-123.jsonl")
	for _, path := range []string{older, newer} {
		if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte("{}\n"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	oldTime := time.Now().Add(-time.Minute)
	if err := os.Chtimes(older, oldTime, oldTime); err != nil {
		t.Fatal(err)
	}
	foundPath, ok, err := d.FindTranscript("conv-123")
	if err != nil || !ok || foundPath != newer {
		t.Fatalf("FindTranscript = (%q, %v, %v), want (%q, true, nil)", foundPath, ok, err, newer)
	}
}

func TestCursorCloudDriverLifecycle(t *testing.T) {
	var (
		gotAuth        string
		gotLastEventID string
		steerKeys      map[string]json.RawMessage
		archived       bool
		unarchived     bool
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v1/agents":
			var body map[string]any
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Errorf("decode create body: %v", err)
			}
			repos, _ := body["repos"].([]any)
			if len(repos) != 1 {
				t.Errorf("expected 1 repo in create payload, got %v", body["repos"])
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{
				"agent": {
					"id": "bc-test-1",
					"name": "worker-1",
					"status": "ACTIVE",
					"url": "https://cursor.com/agents/bc-test-1",
					"latestRunId": "run-1"
				},
				"run": {
					"id": "run-1",
					"agentId": "bc-test-1",
					"status": "CREATING"
				}
			}`))
		case r.Method == http.MethodPost && r.URL.Path == "/v1/agents/bc-test-1/runs":
			if err := json.NewDecoder(r.Body).Decode(&steerKeys); err != nil {
				t.Errorf("decode steer body: %v", err)
			}
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte(`{"delivery":"steered","runId":"run-1"}`))
		case r.Method == http.MethodGet && r.URL.Path == "/v1/agents/bc-test-1":
			_, _ = w.Write([]byte(`{
				"id": "bc-test-1",
				"status": "ACTIVE",
				"url": "https://cursor.com/agents/bc-test-1",
				"latestRunId": "run-1"
			}`))
		case r.Method == http.MethodGet && r.URL.Path == "/v1/agents/bc-test-1/runs/run-1":
			_, _ = w.Write([]byte(`{"id":"run-1","agentId":"bc-test-1","status":"RUNNING","summary":"editing tests"}`))
		case r.Method == http.MethodGet && r.URL.Path == "/v1/agents/bc-test-1/usage":
			_, _ = w.Write([]byte(`{"total":{"inputTokens":1200,"outputTokens":300}}`))
		case r.Method == http.MethodGet && r.URL.Path == "/v1/agents/bc-test-1/stream":
			gotLastEventID = r.Header.Get("Last-Event-ID")
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = fmt.Fprint(w, strings.Join([]string{
				`event: status`,
				`data: {"agentId":"bc-test-1","status":"RUNNING"}`,
				``,
				`id: ev-1`,
				`event: tool_call`,
				`data: {"callId":"c1","name":"run_terminal_cmd","status":"running","args":{"command":"go test ./..."}}`,
				``,
				`id: ev-2`,
				`event: assistant`,
				`data: {"text":"All tests pass."}`,
				``,
				`id: ev-3`,
				`event: status`,
				`data: {"agentId":"bc-test-1","status":"FINISHED"}`,
				``,
			}, "\n")+"\n")
		case r.Method == http.MethodPost && r.URL.Path == "/v1/agents/bc-test-1/archive":
			archived = true
			_, _ = w.Write([]byte(`{"id":"bc-test-1"}`))
		case r.Method == http.MethodPost && r.URL.Path == "/v1/agents/bc-test-1/unarchive":
			unarchived = true
			_, _ = w.Write([]byte(`{"id":"bc-test-1"}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	d := &CursorCloudDriver{BaseURL: srv.URL, APIKey: "secret-key", HTTPClient: srv.Client()}
	ctx := context.Background()

	if !d.Available() {
		t.Fatal("expected driver with API key to be available")
	}

	spawned, err := d.Spawn(ctx, SpawnSpec{
		Name:         "worker-1",
		Prompt:       "fix the flaky test",
		Model:        "composer-2",
		RepoURL:      "git@github.com:yasyf/cc-orchestrate.git",
		Ref:          "main",
		AutoCreatePR: true,
	})
	if err != nil {
		t.Fatalf("Spawn: %v", err)
	}
	if gotAuth != "Bearer secret-key" {
		t.Errorf("Authorization = %q, want Bearer secret-key", gotAuth)
	}
	if spawned.RemoteID != "bc-test-1" || spawned.URL != "https://cursor.com/agents/bc-test-1" || spawned.RunID != "run-1" {
		t.Fatalf("unexpected spawn result: %+v", spawned)
	}

	steer, err := d.SendMessage(ctx, "bc-test-1", "also update docs")
	if err != nil {
		t.Fatalf("SendMessage: %v", err)
	}
	if steer.Delivery != "steered" || steer.RunID != "run-1" {
		t.Fatalf("unexpected steer result: %+v", steer)
	}
	if len(steerKeys) != 2 || string(steerKeys["delivery"]) != `"steer"` {
		t.Fatalf("steer payload must contain strictly prompt + delivery=steer, got: %v", steerKeys)
	}

	st, err := d.Status(ctx, "bc-test-1")
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	if st.AgentStatus != "ACTIVE" || st.RunStatus != "RUNNING" || st.Tokens != 1500 || st.Summary != "editing tests" {
		t.Fatalf("unexpected status: %+v", st)
	}

	var events []StreamEvent
	if err := d.Stream(ctx, "bc-test-1", "ev-0", func(ev StreamEvent) error {
		events = append(events, ev)
		return nil
	}); err != nil {
		t.Fatalf("Stream: %v", err)
	}
	if gotLastEventID != "ev-0" {
		t.Errorf("Last-Event-ID = %q, want ev-0", gotLastEventID)
	}
	if len(events) != 4 {
		t.Fatalf("got %d SSE events, want 4: %+v", len(events), events)
	}
	if events[1].ToolName != "run_terminal_cmd" || events[1].ToolTarget != "go test ./..." {
		t.Errorf("unexpected tool_call event: %+v", events[1])
	}
	if events[2].Text != "All tests pass." {
		t.Errorf("unexpected assistant event: %+v", events[2])
	}
	if events[3].ID != "ev-3" || events[3].Status != "FINISHED" {
		t.Errorf("unexpected final status event: %+v", events[3])
	}

	if err := d.Stop(ctx, "bc-test-1"); err != nil || !archived {
		t.Fatalf("Stop: err=%v archived=%v", err, archived)
	}
	if err := d.Resume(ctx, "bc-test-1"); err != nil || !unarchived {
		t.Fatalf("Resume: err=%v unarchived=%v", err, unarchived)
	}
}

func TestCursorCloudDriverErrors(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/agents/bc-archived/stream":
			w.WriteHeader(http.StatusConflict)
			_, _ = w.Write([]byte(`{"error":{"code":"agent_archived","message":"Agent is archived"}}`))
		case "/v1/agents/bc-expired/stream":
			w.WriteHeader(http.StatusGone)
			_, _ = w.Write([]byte(`{"error":{"code":"stream_expired","message":"Last-Event-ID expired"}}`))
		default:
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":{"code":"validation_error","message":"bad payload"}}`))
		}
	}))
	defer srv.Close()

	t.Setenv(CursorAPIKeyEnv, "")
	noKey := &CursorCloudDriver{BaseURL: srv.URL, HTTPClient: srv.Client()}
	if noKey.Available() {
		t.Fatal("expected Available() == false when API key missing")
	}
	if err := noKey.EnsureReady(context.Background()); err == nil {
		t.Fatal("expected EnsureReady error when API key missing")
	}

	d := &CursorCloudDriver{BaseURL: srv.URL, APIKey: "k", HTTPClient: srv.Client()}
	if _, err := d.Spawn(context.Background(), SpawnSpec{}); err == nil {
		t.Fatal("expected empty prompt error")
	}
	if err := d.Stream(context.Background(), "bc-archived", "", func(StreamEvent) error { return nil }); !errors.Is(err, ErrAgentArchived) {
		t.Fatalf("archived stream err = %v, want ErrAgentArchived", err)
	}
	if err := d.Stream(context.Background(), "bc-expired", "old", func(StreamEvent) error { return nil }); !errors.Is(err, ErrStreamExpired) {
		t.Fatalf("expired stream err = %v, want ErrStreamExpired", err)
	}
	_, err := d.SendMessage(context.Background(), "bc-bad", "hi")
	var apiErr *APIError
	if !errors.As(err, &apiErr) || apiErr.Code != "validation_error" || apiErr.StatusCode != http.StatusBadRequest {
		t.Fatalf("unexpected api error: %v", err)
	}
}
