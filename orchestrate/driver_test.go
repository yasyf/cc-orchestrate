package orchestrate

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/yasyf/cc-interact/daemon"
	"github.com/yasyf/cc-interact/event"
	"github.com/yasyf/cc-interact/store"
	"github.com/yasyf/cc-interact/subject"

	"github.com/yasyf/cc-orchestrate/backend"
	"github.com/yasyf/cc-orchestrate/driver"
)

type driverTestBackend struct {
	mu      sync.Mutex
	spawned []backend.SpawnSpec
	killed  []backend.AgentHandle
}

func (b *driverTestBackend) Name() backend.Name                { return "drivertest" }
func (b *driverTestBackend) Available() bool                   { return true }
func (b *driverTestBackend) Caps() backend.Caps                { return backend.Capabilities(backend.CanEnumerate) }
func (b *driverTestBackend) EnsureReady(context.Context) error { return nil }
func (b *driverTestBackend) CreateWorkstream(context.Context, backend.WorkstreamSpec) (backend.WorkstreamHandle, error) {
	return backend.WorkstreamHandle{Backend: b.Name(), ID: "ws-dt"}, nil
}

func (b *driverTestBackend) KillWorkstream(context.Context, backend.WorkstreamHandle) error {
	return nil
}

func (b *driverTestBackend) ListWorkstreams(context.Context) ([]backend.WorkstreamHandle, error) {
	return []backend.WorkstreamHandle{{Backend: b.Name(), ID: "ws-dt"}}, nil
}

func (b *driverTestBackend) Spawn(_ context.Context, spec backend.SpawnSpec) (backend.AgentHandle, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.spawned = append(b.spawned, spec)
	return backend.AgentHandle{Backend: b.Name(), ID: fmt.Sprintf("term-%d", len(b.spawned)), Name: spec.Name, SessionID: spec.SessionID}, nil
}

func (b *driverTestBackend) Kill(_ context.Context, h backend.AgentHandle) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.killed = append(b.killed, h)
	return nil
}

func (b *driverTestBackend) ListAgents(context.Context, backend.WorkstreamHandle) ([]backend.AgentHandle, error) {
	return nil, nil
}

func (b *driverTestBackend) Attach(context.Context, backend.WorkstreamHandle, backend.AgentHandle) error {
	return nil
}

func setupDriverFixture(t *testing.T) (context.Context, *sql.DB, *driverTestBackend, func(json.RawMessage) daemon.HandlerCtx) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	tailers = newTestTailerManager(ctx)

	b := &driverTestBackend{}
	backend.Register(b)

	st, err := store.Open(ctx, filepath.Join(t.TempDir(), "state.db"), databaseStoreSchema())
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	db := st.DB()

	if err := insertRepo(ctx, db, repoRow{
		ID: "p1", Name: "alpha", Backend: b.Name(),
		Cwd: "/tmp/alpha", Status: StatusActive, CreatedAt: "t0",
	}); err != nil {
		t.Fatal(err)
	}
	if err := insertWorkstream(ctx, db, workstreamRow{
		ID: "w1", RepoID: "p1", Name: "main", Backend: b.Name(), WorkspaceHandle: "ws-dt",
		Branch: "main", Worktree: "/tmp/alpha", IsPrimary: true, Status: StatusActive, CreatedAt: "t0",
	}); err != nil {
		t.Fatal(err)
	}
	if err := insertSprint(ctx, db, sprintRow{
		ID: "s1", WorkstreamID: "w1", Name: "main", Status: StatusActive, CreatedAt: "t0",
	}); err != nil {
		t.Fatal(err)
	}

	subjects := subject.Resolver{Store: store.NewSubjectStore(db)}
	var evMu sync.Mutex
	var seq int64
	appendFn := func(_ context.Context, _ *event.Event) (int64, error) {
		evMu.Lock()
		defer evMu.Unlock()
		seq++
		return seq, nil
	}
	makeHC := func(body json.RawMessage) daemon.HandlerCtx {
		return daemon.HandlerCtx{
			Ctx: ctx, Env: daemon.Envelope{Body: body},
			Window: subject.Window{Session: "parent", ClaudePID: 4242},
			Scope:  "/tmp/alpha", Subjects: subjects, DB: db, Append: appendFn,
		}
	}
	return ctx, db, b, makeHC
}

func TestHandleSpawnCursorAgentDriver(t *testing.T) {
	ctx, db, b, makeHC := setupDriverFixture(t)

	reply := runTyped(handleSpawn, makeHC(mustJSON(t, map[string]any{
		"sprint": "s1",
		"name":   "cursor-worker",
		"driver": "cursor-agent",
		"model":  "claude-4-sonnet",
		"prompt": "fix the bug",
	})))
	if !reply.OK {
		t.Fatalf("handleSpawn(cursor-agent) failed: %s", reply.Error)
	}
	var res agentSpawnResult
	if err := json.Unmarshal(reply.Body, &res); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { tailers.stop(res.ID) })

	if res.Driver != "cursor-agent" {
		t.Errorf("res.Driver = %q, want cursor-agent", res.Driver)
	}
	b.mu.Lock()
	spawnCount := len(b.spawned)
	var cmd []string
	if spawnCount > 0 {
		cmd = b.spawned[0].Command
	}
	b.mu.Unlock()
	if spawnCount != 1 {
		t.Fatalf("expected 1 local backend spawn, got %d", spawnCount)
	}
	if !slices.Contains(cmd, "cursor-agent") || !slices.Contains(cmd, "--workspace") || !slices.Contains(cmd, "--model") || !slices.Contains(cmd, "claude-4-sonnet") || !slices.Contains(cmd, "fix the bug") {
		t.Fatalf("unexpected cursor-agent command argv: %v", cmd)
	}
	if slices.Contains(cmd, "--channels") {
		t.Fatalf("cursor-agent argv must not include Claude --channels flag: %v", cmd)
	}

	// Internal per-agent metadata must stay hidden from user-facing config list.
	entries, err := listConfig(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if strings.HasPrefix(e.Key, agentMetaKeyPrefix) {
			t.Fatalf("listConfig leaked internal metadata key %q", e.Key)
		}
	}

	showReply := runTyped(handleStatus, makeHC(mustJSON(t, map[string]string{"agent_id": res.ID})))
	if !showReply.OK {
		t.Fatalf("handleStatus failed: %s", showReply.Error)
	}
	var view agentView
	if err := json.Unmarshal(showReply.Body, &view); err != nil {
		t.Fatal(err)
	}
	if view.Driver != "cursor-agent" {
		t.Errorf("agentView.Driver = %q, want cursor-agent", view.Driver)
	}
}

func TestCursorCloudEndToEndLifecycle(t *testing.T) {
	ctx, db, b, makeHC := setupDriverFixture(t)

	var (
		mu         sync.Mutex
		steered    []string
		archived   bool
		unarchived bool
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v1/agents":
			_, _ = w.Write([]byte(`{
				"agent": {
					"id": "bc-cloud-42",
					"name": "cloud-worker",
					"status": "ACTIVE",
					"url": "https://cursor.com/agents/bc-cloud-42",
					"latestRunId": "run-42"
				},
				"run": {
					"id": "run-42",
					"agentId": "bc-cloud-42",
					"status": "RUNNING"
				}
			}`))
		case r.Method == http.MethodPost && r.URL.Path == "/v1/agents/bc-cloud-42/runs":
			var body struct {
				Prompt struct {
					Text string `json:"text"`
				} `json:"prompt"`
				Delivery string `json:"delivery"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			mu.Lock()
			steered = append(steered, body.Delivery+":"+body.Prompt.Text)
			mu.Unlock()
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte(`{"delivery":"steered","runId":"run-42"}`))
		case r.Method == http.MethodGet && r.URL.Path == "/v1/agents/bc-cloud-42":
			_, _ = w.Write([]byte(`{"id":"bc-cloud-42","status":"ACTIVE","url":"https://cursor.com/agents/bc-cloud-42","latestRunId":"run-42"}`))
		case r.Method == http.MethodGet && r.URL.Path == "/v1/agents/bc-cloud-42/runs/run-42":
			_, _ = w.Write([]byte(`{"id":"run-42","agentId":"bc-cloud-42","status":"RUNNING","summary":"running tests"}`))
		case r.Method == http.MethodGet && r.URL.Path == "/v1/agents/bc-cloud-42/usage":
			_, _ = w.Write([]byte(`{"total":{"totalTokens":4200}}`))
		case r.Method == http.MethodGet && r.URL.Path == "/v1/agents/bc-cloud-42/stream":
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = fmt.Fprint(w, "event: status\ndata: {\"agentId\":\"bc-cloud-42\",\"status\":\"RUNNING\"}\n\n")
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
			<-r.Context().Done()
		case r.Method == http.MethodPost && r.URL.Path == "/v1/agents/bc-cloud-42/archive":
			mu.Lock()
			archived = true
			mu.Unlock()
			_, _ = w.Write([]byte(`{"id":"bc-cloud-42"}`))
		case r.Method == http.MethodPost && r.URL.Path == "/v1/agents/bc-cloud-42/unarchive":
			mu.Lock()
			unarchived = true
			mu.Unlock()
			_, _ = w.Write([]byte(`{"id":"bc-cloud-42"}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	origCloud, _ := driver.Get(driver.CursorCloud)
	driver.Register(&driver.CursorCloudDriver{BaseURL: srv.URL, APIKey: "test-key", HTTPClient: srv.Client()})
	t.Cleanup(func() { driver.Register(origCloud) })

	// Spawn remote cloud agent — must NOT spawn a local multiplexer terminal.
	spawnReply := runTyped(handleSpawn, makeHC(mustJSON(t, map[string]any{
		"sprint":   "s1",
		"name":     "cloud-worker",
		"driver":   "cursor-cloud",
		"repo_url": "https://github.com/yasyf/cc-orchestrate",
		"ref":      "main",
		"prompt":   "investigate flaky test",
	})))
	if !spawnReply.OK {
		t.Fatalf("handleSpawn(cursor-cloud) failed: %s", spawnReply.Error)
	}
	var spawned agentSpawnResult
	if err := json.Unmarshal(spawnReply.Body, &spawned); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { tailers.stop(spawned.ID) })

	b.mu.Lock()
	localSpawns := len(b.spawned)
	b.mu.Unlock()
	if localSpawns != 0 {
		t.Fatalf("expected 0 local backend spawns for cursor-cloud, got %d", localSpawns)
	}
	if spawned.Driver != "cursor-cloud" || spawned.RemoteID != "bc-cloud-42" || spawned.RemoteURL != "https://cursor.com/agents/bc-cloud-42" {
		t.Fatalf("unexpected cloud spawn result: %+v", spawned)
	}

	// Boot reconcile must NOT prune or respawn the remote agent even though the local backend lists 0 terminals.
	var appended []*event.Event
	appendFn := func(_ context.Context, ev *event.Event) (int64, error) {
		appended = append(appended, ev)
		return int64(len(appended)), nil
	}
	if err := reconcileAgents(ctx, db, appendFn); err != nil {
		t.Fatalf("reconcileAgents: %v", err)
	}
	agAfterReconcile, err := getAgent(ctx, db, spawned.ID)
	if err != nil {
		t.Fatal(err)
	}
	if agAfterReconcile.Status != StatusActive {
		t.Fatalf("reconcileAgents pruned cursor-cloud agent: status=%s", agAfterReconcile.Status)
	}

	// Send message must append to event log AND steer via Cloud Agents API v1.
	msgReply := runTyped(handleSendMessage, makeHC(mustJSON(t, map[string]string{
		"agent_id": spawned.ID,
		"text":     "focus on race detector",
	})))
	if !msgReply.OK {
		t.Fatalf("handleSendMessage failed: %s", msgReply.Error)
	}
	var msgRes agentSendMessageResult
	if err := json.Unmarshal(msgReply.Body, &msgRes); err != nil {
		t.Fatal(err)
	}
	if msgRes.Delivery != "steered" {
		t.Errorf("sendMessage delivery = %q, want steered", msgRes.Delivery)
	}
	mu.Lock()
	gotSteered := slices.Clone(steered)
	mu.Unlock()
	if !slices.Equal(gotSteered, []string{"steer:focus on race detector"}) {
		t.Errorf("steered calls = %v, want [steer:focus on race detector]", gotSteered)
	}

	// Capture must return the Cloud Agent status summary.
	capReply := runTyped(handleAgentCapture, makeHC(mustJSON(t, map[string]string{"agent_id": spawned.ID})))
	if !capReply.OK {
		t.Fatalf("handleAgentCapture failed: %s", capReply.Error)
	}
	var capRes agentCaptureResult
	if err := json.Unmarshal(capReply.Body, &capRes); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(capRes.Content, "bc-cloud-42") || !strings.Contains(capRes.Content, "running tests") {
		t.Errorf("unexpected capture content: %q", capRes.Content)
	}

	// Kill must archive the Cloud Agent instead of calling local backend Kill.
	killReply := runTyped(handleAgentKill, makeHC(mustJSON(t, map[string]string{"agent_id": spawned.ID})))
	if !killReply.OK {
		t.Fatalf("handleAgentKill failed: %s", killReply.Error)
	}
	mu.Lock()
	wasArchived := archived
	mu.Unlock()
	if !wasArchived {
		t.Fatal("expected handleAgentKill to archive cursor-cloud agent")
	}

	// Respawn must unarchive the Cloud Agent and restore StatusActive.
	respawnReply := runTyped(handleAgentRespawn, makeHC(mustJSON(t, map[string]any{"agent_id": spawned.ID})))
	if !respawnReply.OK {
		t.Fatalf("handleAgentRespawn failed: %s", respawnReply.Error)
	}
	mu.Lock()
	wasUnarchived := unarchived
	mu.Unlock()
	if !wasUnarchived {
		t.Fatal("expected handleAgentRespawn to unarchive cursor-cloud agent")
	}
	tailers.stop(spawned.ID)
}

func TestCloudMonitorArchivedSoftExits(t *testing.T) {
	ctx := context.Background()
	db := newTestDB(ctx, t)
	tailers = newTestTailerManager(ctx)
	ag := agentRow{
		ID: "ag-cloud-exit", SprintID: "s1", Backend: backend.Name(driver.CursorCloud),
		TerminalHandle: "bc-arch", SessionID: "bc-arch", Scope: "/repo", Name: "arch",
		SubjectID: "subj-arch", Status: StatusActive, State: StateWorking, CreatedAt: nowStamp(),
	}
	mustInsertAgent(ctx, t, db, ag)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusConflict)
		_, _ = w.Write([]byte(`{"error":{"code":"agent_archived","message":"archived"}}`))
	}))
	defer srv.Close()

	remote := &driver.CursorCloudDriver{BaseURL: srv.URL, APIKey: "k", HTTPClient: srv.Client()}
	var exited int
	appendFn := func(_ context.Context, ev *event.Event) (int64, error) {
		if ev.Type == EventExited {
			exited++
		}
		return 1, nil
	}
	err := runCloudMonitor(ctx, db, appendFn, ag, agentDriverMeta{Driver: driver.CursorCloud, RemoteID: "bc-arch"}, remote, 10*time.Millisecond, func(Status, bool) error {
		return nil
	})
	if err != nil {
		t.Fatalf("runCloudMonitor: %v", err)
	}
	after, err := getAgent(ctx, db, ag.ID)
	if err != nil {
		t.Fatal(err)
	}
	if after.Status != StatusExited || exited != 1 {
		t.Fatalf("after archive: status=%s exited_events=%d, want exited / 1", after.Status, exited)
	}
}

func TestFleetCanvasSnapshot(t *testing.T) {
	ctx := context.Background()
	db := newTestDB(ctx, t)

	if err := insertRepo(ctx, db, repoRow{ID: "r1", Name: "cc-orchestrate", Backend: "tmux", Cwd: "/workspace", Status: StatusActive, CreatedAt: "t0"}); err != nil {
		t.Fatal(err)
	}
	if err := insertWorkstream(ctx, db, workstreamRow{ID: "w1", RepoID: "r1", Name: "feat", Backend: "tmux", Branch: "feat/cursor", Worktree: "/workspace", IsPrimary: true, Status: StatusActive, CreatedAt: "t0"}); err != nil {
		t.Fatal(err)
	}
	if err := insertSprint(ctx, db, sprintRow{ID: "s1", WorkstreamID: "w1", Name: "main", Status: StatusActive, CreatedAt: "t0"}); err != nil {
		t.Fatal(err)
	}
	mustInsertAgent(ctx, t, db, agentRow{
		ID: "a-claude", SprintID: "s1", Backend: "tmux", TerminalHandle: "%1", SessionID: "sess-claude",
		Scope: "/workspace", Name: "claude-1", SubjectID: "sub1", Status: StatusActive, State: StateWorking, Tokens: 1000, CreatedAt: "t0",
	})
	mustInsertAgent(ctx, t, db, agentRow{
		ID: "a-cursor", SprintID: "s1", Backend: "tmux", TerminalHandle: "%2", SessionID: "conv-cursor-local",
		Scope: "/workspace", Name: "cursor-1", SubjectID: "sub2", Status: StatusActive, State: StateIdle, Tokens: 500, CreatedAt: "t0",
	})
	if err := setAgentMeta(ctx, db, "a-cursor", agentDriverMeta{Driver: driver.CursorAgent}); err != nil {
		t.Fatal(err)
	}
	mustInsertAgent(ctx, t, db, agentRow{
		ID: "a-cloud", SprintID: "s1", Backend: backend.Name(driver.CursorCloud), TerminalHandle: "bc-999", SessionID: "bc-999",
		Scope: "/workspace", Name: "cloud-1", SubjectID: "sub3", Status: StatusActive, State: StateWorking, Tokens: 2500, CreatedAt: "t0",
	})
	if err := setAgentMeta(ctx, db, "a-cloud", agentDriverMeta{
		Driver: driver.CursorCloud, RemoteID: "bc-999", RemoteURL: "https://cursor.com/agents/bc-999",
	}); err != nil {
		t.Fatal(err)
	}

	reply := runTyped(handleFleetCanvas, daemon.HandlerCtx{Ctx: ctx, DB: db, HTTPPort: 7777})
	if !reply.OK {
		t.Fatalf("handleFleetCanvas failed: %s", reply.Error)
	}
	var snap fleetCanvasSnapshot
	if err := json.Unmarshal(reply.Body, &snap); err != nil {
		t.Fatal(err)
	}

	if snap.SchemaVersion != fleetCanvasSchemaVersion {
		t.Errorf("schema_version = %d, want %d", snap.SchemaVersion, fleetCanvasSchemaVersion)
	}
	if snap.Summary.TotalAgents != 3 || snap.Summary.ActiveAgents != 3 || snap.Summary.WorkingAgents != 2 || snap.Summary.IdleAgents != 1 || snap.Summary.TotalTokens != 4000 {
		t.Fatalf("unexpected summary: %+v", snap.Summary)
	}
	if snap.Summary.ByDriver["claude"] != 1 || snap.Summary.ByDriver["cursor-agent"] != 1 || snap.Summary.ByDriver["cursor-cloud"] != 1 {
		t.Fatalf("unexpected by_driver counts: %+v", snap.Summary.ByDriver)
	}
	byID := map[string]fleetCanvasAgent{}
	for _, a := range snap.Agents {
		byID[a.ID] = a
	}
	if byID["a-claude"].Driver != "claude" || byID["a-claude"].OpenAgentID != "" || byID["a-claude"].Branch != "feat/cursor" {
		t.Errorf("unexpected claude canvas row: %+v", byID["a-claude"])
	}
	if byID["a-cursor"].Driver != "cursor-agent" || byID["a-cursor"].OpenAgentID != "conv-cursor-local" || byID["a-cursor"].Kind != "local" {
		t.Errorf("unexpected cursor-agent canvas row: %+v", byID["a-cursor"])
	}
	if byID["a-cloud"].Driver != "cursor-cloud" || byID["a-cloud"].OpenAgentID != "bc-999" || byID["a-cloud"].RemoteURL != "https://cursor.com/agents/bc-999" || byID["a-cloud"].Kind != "remote" {
		t.Errorf("unexpected cursor-cloud canvas row: %+v", byID["a-cloud"])
	}
}

func TestMCPStdioServer(t *testing.T) {
	sandboxHome(t)

	requests := strings.Join([]string{
		`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26"}}`,
		`{"jsonrpc":"2.0","method":"notifications/initialized"}`,
		`{"jsonrpc":"2.0","id":2,"method":"ping"}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/list","params":{}}`,
		`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"drivers_list","arguments":{}}}`,
		`{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"no_such_tool","arguments":{}}}`,
	}, "\n") + "\n"

	var out bytes.Buffer
	if err := runMCPStdio(context.Background(), strings.NewReader(requests), &out); err != nil {
		t.Fatalf("runMCPStdio: %v", err)
	}

	lines := strings.Split(strings.TrimRight(out.String(), "\n"), "\n")
	if len(lines) != 5 {
		t.Fatalf("got %d reply lines, want 5 (notification has no reply):\n%s", len(lines), out.String())
	}

	// Verify initialize omits Claude-specific experimental channel capability.
	var initReply map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &initReply); err != nil {
		t.Fatal(err)
	}
	result := initReply["result"].(map[string]any)
	if result["protocolVersion"] != "2025-03-26" {
		t.Errorf("protocolVersion = %v, want 2025-03-26", result["protocolVersion"])
	}
	caps := result["capabilities"].(map[string]any)
	if _, hasExp := caps["experimental"]; hasExp {
		t.Errorf("mcp-stdio must not advertise claude experimental capabilities: %v", caps)
	}

	// Verify drivers_list tool response contains all three drivers.
	var callReply struct {
		Result struct {
			IsError bool `json:"isError"`
			Content []struct {
				Text string `json:"text"`
			} `json:"content"`
		} `json:"result"`
	}
	if err := json.Unmarshal([]byte(lines[3]), &callReply); err != nil {
		t.Fatal(err)
	}
	if callReply.Result.IsError || len(callReply.Result.Content) == 0 {
		t.Fatalf("drivers_list failed: %+v", callReply.Result)
	}
	text := callReply.Result.Content[0].Text
	for _, want := range []string{"DRIVER", "claude", "cursor-agent", "cursor-cloud"} {
		if !strings.Contains(text, want) {
			t.Errorf("drivers_list output missing %q:\n%s", want, text)
		}
	}

	// Verify unknown tool returns JSON-RPC error -32602.
	var errReply struct {
		Error *jsonRPCError `json:"error"`
	}
	if err := json.Unmarshal([]byte(lines[4]), &errReply); err != nil {
		t.Fatal(err)
	}
	if errReply.Error == nil || errReply.Error.Code != -32602 {
		t.Fatalf("expected -32602 error for unknown tool, got %+v", errReply.Error)
	}
}

func TestStatusAccCursorTools(t *testing.T) {
	acc := newStatusAcc()
	acc.feed([]byte(`{"type":"assistant","message":{"id":"m1","content":[{"type":"tool_use","id":"t1","name":"Shell","input":{"command":"go test ./..."}}]}}`))
	if st := acc.status(); st.State != StateWorking || st.Tool != "Shell" || st.Target != "go test ./..." {
		t.Fatalf("Shell tool status = %+v", st)
	}
	acc.feed([]byte(`{"type":"user","message":{"content":[{"type":"tool_result","tool_use_id":"t1"}]}}`))
	acc.feed([]byte(`{"type":"assistant","message":{"id":"m2","content":[{"type":"tool_use","id":"t2","name":"AskQuestion","input":{"title":"Confirm"}}]}}`))
	if st := acc.status(); st.State != StateAwaiting {
		t.Fatalf("AskQuestion status = %+v, want awaiting-input", st)
	}
}
