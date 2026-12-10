package orchestrate

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"log"
	"os"
	"os/exec"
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
)

func TestChildSettings(t *testing.T) {
	cases := []struct {
		name        string
		self        string
		wantSession string
		wantGuard   string
	}{
		{
			name:        "plain path",
			self:        "/opt/cc-orchestrate",
			wantSession: "/opt/cc-orchestrate session-record",
			wantGuard:   "/opt/cc-orchestrate guard-edit",
		},
		{
			name:        "path with spaces is shell-quoted",
			self:        "/Applications/My Tools/cc-orchestrate",
			wantSession: "'/Applications/My Tools/cc-orchestrate' session-record",
			wantGuard:   "'/Applications/My Tools/cc-orchestrate' guard-edit",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			raw := childSettings(tc.self)
			var got struct {
				Hooks map[string][]hookMatcher `json:"hooks"`
			}
			if err := json.Unmarshal([]byte(raw), &got); err != nil {
				t.Fatalf("childSettings produced invalid JSON: %v\n%s", err, raw)
			}

			session := got.Hooks["SessionStart"]
			if len(session) != 1 || session[0].Matcher != "" {
				t.Fatalf("SessionStart = %+v, want one matcher-less entry", session)
			}
			if len(session[0].Hooks) != 1 || session[0].Hooks[0].Type != "command" ||
				session[0].Hooks[0].Command != tc.wantSession {
				t.Errorf("SessionStart hook = %+v, want command %q", session[0].Hooks, tc.wantSession)
			}

			guard := got.Hooks["PreToolUse"]
			if len(guard) != 1 || guard[0].Matcher != "Edit|Write|NotebookEdit" {
				t.Fatalf("PreToolUse = %+v, want matcher Edit|Write|NotebookEdit", guard)
			}
			if len(guard[0].Hooks) != 1 || guard[0].Hooks[0].Type != "command" ||
				guard[0].Hooks[0].Command != tc.wantGuard {
				t.Errorf("PreToolUse hook = %+v, want command %q", guard[0].Hooks, tc.wantGuard)
			}
			if strings.Contains(raw, "channels") {
				t.Errorf("childSettings carries a channels key (opt-in rides --channels): %s", raw)
			}
		})
	}
}

func TestClaudeCommand(t *testing.T) {
	old := lookupPath
	lookupPath = func(string) (string, error) { return "", exec.ErrNotFound }
	t.Cleanup(func() { lookupPath = old })

	const (
		self  = "/opt/cc-orchestrate"
		sid   = "sid-1"
		scope = "/work"
	)

	t.Run("with prompt", func(t *testing.T) {
		got := claudeCommand(self, sid, scope, "fix the bug")
		want := []string{
			"claude", "--permission-mode", "bypassPermissions",
			"--session-id", sid,
			"--channels", channelPlugin.ChannelID(),
			"--settings", childSettings(self),
			"--append-system-prompt", spawnBrief(self, sid, scope),
			"fix the bug",
		}
		if !slices.Equal(got, want) {
			t.Fatalf("argv =\n  %v\nwant\n  %v", got, want)
		}
	})
	t.Run("empty prompt omits the trailing arg", func(t *testing.T) {
		got := claudeCommand(self, sid, scope, "")
		want := []string{
			"claude", "--permission-mode", "bypassPermissions",
			"--session-id", sid,
			"--channels", channelPlugin.ChannelID(),
			"--settings", childSettings(self),
			"--append-system-prompt", spawnBrief(self, sid, scope),
		}
		if !slices.Equal(got, want) {
			t.Fatalf("argv =\n  %v\nwant\n  %v", got, want)
		}
	})
}

func TestResumeCommand(t *testing.T) {
	old := lookupPath
	lookupPath = func(string) (string, error) { return "", exec.ErrNotFound }
	t.Cleanup(func() { lookupPath = old })

	const (
		self  = "/opt/cc-orchestrate"
		sid   = "sid-1"
		scope = "/work"
	)
	got := resumeCommand(self, sid, scope)
	want := []string{
		"claude", "--permission-mode", "bypassPermissions",
		"--resume", sid,
		"--channels", channelPlugin.ChannelID(),
		"--settings", childSettings(self),
		"--append-system-prompt", spawnBrief(self, sid, scope),
	}
	if !slices.Equal(got, want) {
		t.Fatalf("argv =\n  %v\nwant\n  %v", got, want)
	}
}

func TestPooledClaudeCommands(t *testing.T) {
	const (
		self  = "/opt/cc-orchestrate"
		sid   = "sid-1"
		scope = "/work"
	)
	tests := []struct {
		name    string
		command func() []string
		want    []string
	}{
		{
			name:    "spawn",
			command: func() []string { return claudeCommand(self, sid, scope, "fix the bug") },
			want: []string{
				"/opt/homebrew/bin/ccp", "run", "--permission-mode", "bypassPermissions",
				"--session-id", sid,
				"--channels", channelPlugin.ChannelID(),
				"--settings", childSettings(self),
				"--append-system-prompt", spawnBrief(self, sid, scope),
				"fix the bug",
			},
		},
		{
			name:    "resume",
			command: func() []string { return resumeCommand(self, sid, scope) },
			want: []string{
				"/opt/homebrew/bin/ccp", "run", "--permission-mode", "bypassPermissions",
				"--resume", sid,
				"--channels", channelPlugin.ChannelID(),
				"--settings", childSettings(self),
				"--append-system-prompt", spawnBrief(self, sid, scope),
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			old := lookupPath
			calls := 0
			lookupPath = func(bin string) (string, error) {
				calls++
				if bin != "ccp" {
					t.Fatalf("lookup binary = %q, want ccp", bin)
				}
				return "/opt/homebrew/bin/ccp", nil
			}
			t.Cleanup(func() { lookupPath = old })

			got := tc.command()
			if calls != 1 {
				t.Errorf("lookup calls = %d, want 1", calls)
			}
			if !slices.Equal(got, tc.want) {
				t.Fatalf("argv =\n  %v\nwant\n  %v", got, tc.want)
			}
		})
	}
}

func TestChildLauncher(t *testing.T) {
	ctx := context.Background()
	db := newTestDB(ctx, t)

	t.Run("unset yields no prefix", func(t *testing.T) {
		got, err := childLauncher(ctx, db)
		if err != nil {
			t.Fatalf("childLauncher: %v", err)
		}
		if got != nil {
			t.Fatalf("prefix = %v, want nil", got)
		}
	})
	t.Run("empty value yields no prefix", func(t *testing.T) {
		if err := setConfig(ctx, db, childLauncherKey, ""); err != nil {
			t.Fatal(err)
		}
		got, err := childLauncher(ctx, db)
		if err != nil {
			t.Fatalf("childLauncher: %v", err)
		}
		if got != nil {
			t.Fatalf("prefix = %v, want nil", got)
		}
	})
	t.Run("json array decodes to the argv prefix", func(t *testing.T) {
		if err := setConfig(ctx, db, childLauncherKey, `["cc-runtime","wrap","--"]`); err != nil {
			t.Fatal(err)
		}
		got, err := childLauncher(ctx, db)
		if err != nil {
			t.Fatalf("childLauncher: %v", err)
		}
		want := []string{"cc-runtime", "wrap", "--"}
		if !slices.Equal(got, want) {
			t.Fatalf("prefix = %v, want %v", got, want)
		}
	})
	t.Run("malformed value is a loud error", func(t *testing.T) {
		if err := setConfig(ctx, db, childLauncherKey, "cc-runtime wrap --"); err != nil {
			t.Fatal(err)
		}
		if _, err := childLauncher(ctx, db); err == nil {
			t.Fatal("childLauncher accepted non-JSON value, want error")
		}
	})
	t.Run("json null is a loud error", func(t *testing.T) {
		if err := setConfig(ctx, db, childLauncherKey, "null"); err != nil {
			t.Fatal(err)
		}
		if _, err := childLauncher(ctx, db); err == nil {
			t.Fatal("childLauncher accepted JSON null, want error")
		}
	})
	t.Run("null element is a loud error", func(t *testing.T) {
		if err := setConfig(ctx, db, childLauncherKey, `["cc-runtime",null]`); err != nil {
			t.Fatal(err)
		}
		if _, err := childLauncher(ctx, db); err == nil {
			t.Fatal("childLauncher accepted a null argv element, want error")
		}
	})
}

// TestChildLauncherComposition pins the wrapping order the spawn path builds: the
// launcher wraps the claude invocation inside the pty-host, and scrub-exec stays
// outermost — scrub-exec / pty-host / launcher / claude — with the launcher head
// and the claude token both resolved for the pty-host's foreign PATH.
func TestChildLauncherComposition(t *testing.T) {
	bin := t.TempDir()
	for _, name := range []string{"claude", "cc-runtime"} {
		//nolint:gosec // the fakes must be executable for PATH resolution to find them
		if err := os.WriteFile(filepath.Join(bin, name), []byte("#!/bin/sh\n"), 0o700); err != nil {
			t.Fatalf("write fake %s: %v", name, err)
		}
	}
	t.Setenv("PATH", bin)
	sandboxHome(t)

	const (
		self  = "/opt/cc-orchestrate"
		sid   = "sid-1"
		scope = "/work"
	)
	launcher := []string{"cc-runtime", "wrap", "--"}
	claudePath := filepath.Join(bin, "claude")
	launcherPath := filepath.Join(bin, "cc-runtime")

	build := func(inner []string) []string {
		wrapped, err := wrapForCapture(self, sid, "nonce-1", launcher, inner, backend.Capabilities())
		if err != nil {
			t.Fatalf("wrapForCapture: %v", err)
		}
		return wrapScrubExec(self, wrapped)
	}

	t.Run("spawn nests scrub-exec / pty-host / launcher / claude", func(t *testing.T) {
		got := build(claudeCommand(self, sid, scope, ""))
		want := []string{
			self, scrubExecCmdName, "--",
			self, ptyHostCmdName, "--session-id", sid, "--spawn-nonce", "nonce-1", "--",
			launcherPath, "wrap", "--",
			claudePath, "--permission-mode", "bypassPermissions",
			"--session-id", sid,
			"--channels", channelPlugin.ChannelID(),
			"--settings", childSettings(self),
			"--append-system-prompt", spawnBrief(self, sid, scope),
		}
		if !slices.Equal(got, want) {
			t.Fatalf("composed argv =\n  %v\nwant\n  %v", got, want)
		}
	})
	t.Run("resume nests the same order", func(t *testing.T) {
		got := build(resumeCommand(self, sid, scope))
		want := []string{
			self, scrubExecCmdName, "--",
			self, ptyHostCmdName, "--session-id", sid, "--spawn-nonce", "nonce-1", "--",
			launcherPath, "wrap", "--",
			claudePath, "--permission-mode", "bypassPermissions",
			"--resume", sid,
			"--channels", channelPlugin.ChannelID(),
			"--settings", childSettings(self),
			"--append-system-prompt", spawnBrief(self, sid, scope),
		}
		if !slices.Equal(got, want) {
			t.Fatalf("composed argv =\n  %v\nwant\n  %v", got, want)
		}
	})
}

func TestSpawnBrief(t *testing.T) {
	brief := spawnBrief("/opt/cc-orchestrate", "sid-1", "/work")
	tests := []struct {
		name string
		want string
	}{
		{name: "watch command", want: "/opt/cc-orchestrate watch --session sid-1 --cwd /work"},
		{name: "channel ack command", want: "/opt/cc-orchestrate channel-ack --session sid-1 --cwd /work"},
		{name: "channel tag", want: `<channel source="plugin:cc-orchestrate:channel">`},
		{name: "directive event", want: "orchestrate.message"},
		{name: "report tool", want: `"report"`},
		{name: "message id dedupe", want: `Deduplicate by the message's "id" field`},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if !strings.Contains(brief, tc.want) {
				t.Errorf("brief missing %q:\n%s", tc.want, brief)
			}
		})
	}
}

func TestSpawnBriefShellQuotesSpaces(t *testing.T) {
	brief := spawnBrief("/Apps/My Tools/cc-orchestrate", "sid-1", "/my work")
	tests := []struct {
		name string
		want string
	}{
		{name: "watch", want: "'/Apps/My Tools/cc-orchestrate' watch --session sid-1 --cwd '/my work'"},
		{name: "channel ack", want: "'/Apps/My Tools/cc-orchestrate' channel-ack --session sid-1 --cwd '/my work'"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if !strings.Contains(brief, tc.want) {
				t.Errorf("brief missing shell-quoted command %q:\n%s", tc.want, brief)
			}
		})
	}
}

func TestTailerManagerStartStop(t *testing.T) {
	old := pollInterval
	pollInterval = 5 * time.Millisecond
	t.Cleanup(func() { pollInterval = old })
	sandboxHome(t) // no transcript will ever resolve, so tailers just poll

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	m := newTestTailerManager(ctx)
	db := newTestDB(ctx, t)
	noopAppend := func(context.Context, *event.Event) (int64, error) { return 0, nil }

	ag := agentRow{ID: "a1", SessionID: "sess-x", Scope: "/s", SubjectID: "subj-1"}

	m.start(db, noopAppend, ag)
	if _, ok := m.cancels["a1"]; !ok || len(m.cancels) != 1 {
		t.Fatalf("after start cancels = %v, want one entry for a1", keysOf(m.cancels))
	}

	// A sessionless agent has no transcript, so start is a no-op.
	m.start(db, noopAppend, agentRow{ID: "a2"})
	if _, ok := m.cancels["a2"]; ok || len(m.cancels) != 1 {
		t.Fatalf("sessionless start registered a tailer: %v", keysOf(m.cancels))
	}

	// Restarting the same id cancels-and-replaces rather than doubling up.
	m.start(db, noopAppend, ag)
	if len(m.cancels) != 1 {
		t.Fatalf("restart doubled the registration: %v", keysOf(m.cancels))
	}

	m.stop("a1")
	if _, ok := m.cancels["a1"]; ok || len(m.cancels) != 0 {
		t.Fatalf("after stop cancels = %v, want empty", keysOf(m.cancels))
	}
	m.stop("a1") // idempotent: stopping an unknown id is a no-op
}

// spawnBackend is a registered test backend that records the SpawnSpec it
// receives, so handleSpawn's wiring can be asserted without a live claude.
type spawnBackend struct {
	spec    *backend.SpawnSpec
	killed  *[]backend.AgentHandle
	onSpawn func(backend.SpawnSpec)
}

func (spawnBackend) Name() backend.Name                { return "spawntest" }
func (spawnBackend) Available() bool                   { return true }
func (spawnBackend) EnsureReady(context.Context) error { return nil }
func (spawnBackend) ListWorkstreams(context.Context) ([]backend.WorkstreamHandle, error) {
	return nil, nil
}

func (spawnBackend) CreateWorkstream(context.Context, backend.WorkstreamSpec) (backend.WorkstreamHandle, error) {
	return backend.WorkstreamHandle{}, nil
}

func (b spawnBackend) Spawn(_ context.Context, spec backend.SpawnSpec) (backend.AgentHandle, error) {
	if b.spec != nil {
		*b.spec = spec
	}
	if b.onSpawn != nil {
		b.onSpawn(spec)
	}
	return backend.AgentHandle{Backend: "spawntest", ID: "term-1", SessionID: spec.SessionID}, nil
}

func (spawnBackend) ListAgents(context.Context, backend.WorkstreamHandle) ([]backend.AgentHandle, error) {
	return nil, nil
}

func (b spawnBackend) Kill(_ context.Context, agent backend.AgentHandle) error {
	if b.killed != nil {
		*b.killed = append(*b.killed, agent)
	}
	return nil
}
func (spawnBackend) KillWorkstream(context.Context, backend.WorkstreamHandle) error { return nil }

// Capture + CanCapture make spawnBackend a capturing backend (like tmux), the common
// case spawned without the pty-host wrapper; the wrapped path is covered by
// TestWrapForCapture.
func (spawnBackend) Capture(context.Context, backend.AgentHandle) (string, error) { return "", nil }

func (spawnBackend) Caps() backend.Caps { return backend.Capabilities(backend.CanCapture) }

type nonCapturingSpawnBackend struct {
	spawnBackend
}

func (nonCapturingSpawnBackend) Caps() backend.Caps { return backend.Caps{} }

func TestHandleSpawnUnresolvableLauncherLeavesNoSubjectOrAgent(t *testing.T) {
	sandboxHome(t)
	oldLookup := lookupPath
	lookupPath = func(name string) (string, error) {
		if name == "ccp" {
			return "/test/ccp", nil
		}
		if name == "missing-launcher" {
			return "", exec.ErrNotFound
		}
		return exec.LookPath(name)
	}
	t.Cleanup(func() { lookupPath = oldLookup })

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	tailers = newTestTailerManager(ctx)

	var gotSpec backend.SpawnSpec
	backend.Register(nonCapturingSpawnBackend{spawnBackend{spec: &gotSpec}})

	st, err := store.Open(context.Background(), filepath.Join(t.TempDir(), "state.db"), databaseStoreSchema())
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	db := st.DB()

	if err := insertRepo(ctx, db, repoRow{
		ID: "p1", Name: "alpha", Backend: "spawntest",
		Cwd: "/tmp/alpha", Status: StatusActive, CreatedAt: "t0",
	}); err != nil {
		t.Fatalf("insertRepo: %v", err)
	}
	if err := insertWorkstream(ctx, db, workstreamRow{
		ID: "w1", RepoID: "p1", Name: "main", Backend: "spawntest", WorkspaceHandle: "ws-1",
		Branch: "main", Worktree: "/tmp/alpha", IsPrimary: true, Status: StatusActive, CreatedAt: "t0",
	}); err != nil {
		t.Fatalf("insertWorkstream: %v", err)
	}
	if err := insertSprint(ctx, db, sprintRow{
		ID: "s1", WorkstreamID: "w1", Name: "main", Status: StatusActive, CreatedAt: "t0",
	}); err != nil {
		t.Fatalf("insertSprint: %v", err)
	}
	if err := setConfig(ctx, db, childLauncherKey, `["missing-launcher","wrap","--"]`); err != nil {
		t.Fatalf("set child launcher: %v", err)
	}

	subjects := subject.Resolver{Store: store.NewSubjectStore(db)}
	appendFn := func(context.Context, *event.Event) (int64, error) {
		t.Fatal("Append must not run when launcher resolution fails before the subject is started")
		return 0, nil
	}
	hc := daemon.HandlerCtx{
		Ctx: ctx, Env: daemon.Envelope{Body: mustJSON(t, map[string]string{"repo": "p1", "name": "worker"})},
		Window: subject.Window{Session: "parent"}, Scope: "/tmp/alpha",
		Subjects: subjects, DB: db, Append: appendFn,
	}

	reply := runTyped(handleSpawn, hc)
	if reply.OK || reply.Error == "" {
		t.Fatalf("reply = %+v, want ok=false when launcher resolution fails", reply)
	}
	if !strings.Contains(reply.Error, `resolve launcher "missing-launcher"`) {
		t.Fatalf("reply error = %q, want launcher resolution error", reply.Error)
	}
	if gotSpec.SessionID != "" {
		t.Fatalf("backend.Spawn was called despite launcher resolution failure: %+v", gotSpec)
	}
	agents, err := listAgents(ctx, db, "", "")
	if err != nil {
		t.Fatalf("listAgents: %v", err)
	}
	if len(agents) != 0 {
		t.Fatalf("agents = %d, want 0", len(agents))
	}
	var subjectCount int
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM subjects`).Scan(&subjectCount); err != nil {
		t.Fatalf("count subjects: %v", err)
	}
	if subjectCount != 0 {
		t.Fatalf("subjects = %d, want 0 (launcher resolution failed before Subjects.Start)", subjectCount)
	}
}

func TestHandleSpawn(t *testing.T) {
	old := pollInterval
	pollInterval = 5 * time.Millisecond
	t.Cleanup(func() { pollInterval = old })
	oldLookup := lookupPath
	lookupPath = func(string) (string, error) { return "", exec.ErrNotFound }
	t.Cleanup(func() { lookupPath = oldLookup })
	sandboxHome(t)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	tailers = newTestTailerManager(ctx)

	var gotSpec backend.SpawnSpec
	backend.Register(spawnBackend{spec: &gotSpec})

	// store.Open applies cc-interact's core schema (subjects/events) plus the
	// orchestrate schema, so the subject resolver has a real table to write.
	st, err := store.Open(context.Background(), filepath.Join(t.TempDir(), "state.db"), databaseStoreSchema())
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	db := st.DB()

	if err := insertRepo(ctx, db, repoRow{
		ID: "p1", Name: "alpha", Backend: "spawntest",
		Cwd: "/tmp/alpha", Status: "active", CreatedAt: "t0",
	}); err != nil {
		t.Fatalf("insertRepo: %v", err)
	}
	if err := insertWorkstream(ctx, db, workstreamRow{
		ID: "w1", RepoID: "p1", Name: "main", Backend: "spawntest", WorkspaceHandle: "ws-1",
		Branch: "main", Worktree: "/tmp/alpha", IsPrimary: true, Status: "active", CreatedAt: "t0",
	}); err != nil {
		t.Fatalf("insertWorkstream: %v", err)
	}
	// The primary workstream's default sprint: a spawn keyed only to --repo resolves
	// the repo's primary workstream and then its default sprint.
	if err := insertSprint(ctx, db, sprintRow{
		ID: "s1", WorkstreamID: "w1", Name: "main", Status: "active", CreatedAt: "t0",
	}); err != nil {
		t.Fatalf("insertSprint: %v", err)
	}

	subjects := subject.Resolver{Store: store.NewSubjectStore(db)}
	// Capture appended events under a mutex: the agent's transcript tailer runs in
	// a background goroutine sharing this appendFn.
	var mu sync.Mutex
	var events []*event.Event
	appendFn := func(_ context.Context, e *event.Event) (int64, error) {
		mu.Lock()
		events = append(events, e)
		mu.Unlock()
		return 1, nil
	}
	body := mustJSON(t, map[string]string{"repo": "p1", "name": "worker", "prompt": "fix it"})
	hc := daemon.HandlerCtx{
		Ctx: ctx, Env: daemon.Envelope{Body: body},
		Window: subject.Window{Session: "parent", ClaudePID: 4242},
		Scope:  "/parent", Subjects: subjects, DB: db, Append: appendFn,
	}

	reply := runTyped(handleSpawn, hc)
	if !reply.OK {
		t.Fatalf("reply not ok: %s", reply.Error)
	}
	var out struct {
		AgentID   string `json:"id"`
		SubjectID string `json:"subject_id"`
		Terminal  string `json:"terminal"`
		Backend   string `json:"backend"`
	}
	if err := json.Unmarshal(reply.Body, &out); err != nil {
		t.Fatalf("reply body: %v", err)
	}
	if out.AgentID == "" || out.SubjectID == "" {
		t.Fatalf("reply ids empty: %+v", out)
	}
	if out.Terminal != "term-1" || out.Backend != "spawntest" {
		t.Fatalf("reply = %+v, want terminal term-1 backend spawntest", out)
	}

	// The agent row is keyed by the generated session id and bound to the subject.
	ag, err := getAgent(ctx, db, out.AgentID)
	if err != nil {
		t.Fatalf("getAgent: %v", err)
	}
	want := agentRow{
		ID: out.AgentID, SprintID: "s1", Backend: "spawntest", TerminalHandle: "term-1",
		SessionID: out.AgentID, Scope: "/tmp/alpha", Name: "worker", Prompt: "fix it",
		SubjectID: out.SubjectID, Status: "active", State: StateUnknown,
		CreatedAt: ag.CreatedAt, SpawnNonce: ag.SpawnNonce,
	}
	if ag != want {
		t.Fatalf("agent row = %+v, want %+v", ag, want)
	}
	if ag.CreatedAt == "" {
		t.Error("created_at not stamped")
	}
	if ag.SpawnNonce == "" {
		t.Error("spawn_nonce not stamped; the wrapper's childExited report could not be matched to this incarnation")
	}

	// The subject was created for the child session with claude_pid 0 (unknown
	// until the child's SessionStart hook rebinds it) — never the parent's pid.
	var session string
	var pid int
	if err := db.QueryRowContext(ctx,
		`SELECT COALESCE(session_id, ''), claude_pid FROM subjects WHERE id = ?`, out.SubjectID,
	).Scan(&session, &pid); err != nil {
		t.Fatalf("query subject: %v", err)
	}
	if session != out.AgentID || pid != 0 {
		t.Fatalf("subject session=%q pid=%d, want session=%s pid=0", session, pid, out.AgentID)
	}

	// A lifecycle EventSpawned was appended on the child's subject log, symmetric
	// with the EventExited on kill.
	mu.Lock()
	var spawned *event.Event
	for _, e := range events {
		if e.Type == EventSpawned {
			spawned = e
		}
	}
	mu.Unlock()
	if spawned == nil {
		t.Fatal("no EventSpawned appended on spawn")
	}
	if spawned.SubjectID != out.SubjectID || spawned.Origin != event.OriginSystem {
		t.Fatalf("spawned event = subject %q origin %q, want %s/system", spawned.SubjectID, spawned.Origin, out.SubjectID)
	}
	var spl struct {
		Type     string `json:"type"`
		AgentID  string `json:"agent_id"`
		Backend  string `json:"backend"`
		Terminal string `json:"terminal"`
	}
	if err := json.Unmarshal(spawned.Payload, &spl); err != nil {
		t.Fatalf("spawned payload: %v", err)
	}
	if spl.Type != EventSpawned || spl.AgentID != out.AgentID || spl.Backend != "spawntest" || spl.Terminal != "term-1" {
		t.Fatalf("spawned payload = %+v, want agent %s backend spawntest terminal term-1", spl, out.AgentID)
	}

	// The backend received the assembled claude argv keyed to the same session,
	// wrapped outermost by scrub-exec so the child sheds the host's Claude markers.
	if gotSpec.SessionID != out.AgentID {
		t.Errorf("spawn spec session = %q, want %s", gotSpec.SessionID, out.AgentID)
	}
	self, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}
	wantPrefix := []string{self, scrubExecCmdName, "--", "claude"}
	if len(gotSpec.Command) < len(wantPrefix) || !slices.Equal(gotSpec.Command[:len(wantPrefix)], wantPrefix) {
		t.Fatalf("spawn command = %v, want prefix %v", gotSpec.Command, wantPrefix)
	}
	if last := gotSpec.Command[len(gotSpec.Command)-1]; last != "fix it" {
		t.Errorf("spawn command trailing arg = %q, want the prompt", last)
	}
}

// TestHandleSpawnKillsTerminalOnInsertFailure proves the fix-11 stewardship gap is closed
// for handleSpawn too: a post-spawn insert failure tears down the just-spawned terminal so
// no unmanaged claude is left running without a row.
func TestHandleSpawnKillsTerminalOnInsertFailure(t *testing.T) {
	old := pollInterval
	pollInterval = 5 * time.Millisecond
	t.Cleanup(func() { pollInterval = old })
	oldLookup := lookupPath
	lookupPath = func(string) (string, error) { return "", exec.ErrNotFound }
	t.Cleanup(func() { lookupPath = oldLookup })
	sandboxHome(t)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	tailers = newTestTailerManager(ctx)

	st, err := store.Open(context.Background(), filepath.Join(t.TempDir(), "state.db"), databaseStoreSchema())
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	db := st.DB()

	if err := insertRepo(ctx, db, repoRow{ID: "p1", Name: "alpha", Backend: "spawntest", Cwd: "/tmp/alpha", Status: "active", CreatedAt: "t0"}); err != nil {
		t.Fatalf("insertRepo: %v", err)
	}
	if err := insertWorkstream(ctx, db, workstreamRow{ID: "w1", RepoID: "p1", Name: "main", Backend: "spawntest", WorkspaceHandle: "ws-1", Branch: "main", Worktree: "/tmp/alpha", IsPrimary: true, Status: "active", CreatedAt: "t0"}); err != nil {
		t.Fatalf("insertWorkstream: %v", err)
	}
	if err := insertSprint(ctx, db, sprintRow{ID: "s1", WorkstreamID: "w1", Name: "main", Status: "active", CreatedAt: "t0"}); err != nil {
		t.Fatalf("insertSprint: %v", err)
	}

	killed := &[]backend.AgentHandle{}
	backend.Register(spawnBackend{
		killed: killed,
		onSpawn: func(backend.SpawnSpec) {
			if _, err := db.ExecContext(ctx, `DROP TABLE orchestrate_agents`); err != nil {
				t.Errorf("drop agents: %v", err)
			}
		},
	})

	subjects := subject.Resolver{Store: store.NewSubjectStore(db)}
	appendFn := func(context.Context, *event.Event) (int64, error) { return 1, nil }
	body := mustJSON(t, map[string]string{"repo": "p1", "prompt": "fix it"})
	hc := daemon.HandlerCtx{
		Ctx: ctx, Env: daemon.Envelope{Body: body},
		Window: subject.Window{Session: "parent", ClaudePID: 4242},
		Scope:  "/parent", Subjects: subjects, DB: db, Append: appendFn,
	}

	if reply := runTyped(handleSpawn, hc); reply.OK {
		t.Fatal("handleSpawn succeeded despite a dropped agents table")
	}
	if len(*killed) != 1 {
		t.Errorf("terminal kills = %d, want 1 (the orphaned terminal was torn down)", len(*killed))
	}
}

// TestHandleSpawnDefaultsEmptyName proves an omitted name defaults deterministically
// to "agent-" + the session id's first 8 chars, before it reaches SpawnSpec or the
// DB row — herd rejects an empty --name, so every backend and the DB must agree on
// one non-empty name.
func TestHandleSpawnDefaultsEmptyName(t *testing.T) {
	old := pollInterval
	pollInterval = 5 * time.Millisecond
	t.Cleanup(func() { pollInterval = old })
	oldLookup := lookupPath
	lookupPath = func(string) (string, error) { return "", exec.ErrNotFound }
	t.Cleanup(func() { lookupPath = oldLookup })
	sandboxHome(t)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	tailers = newTestTailerManager(ctx)

	var gotSpec backend.SpawnSpec
	backend.Register(spawnBackend{spec: &gotSpec})

	st, err := store.Open(context.Background(), filepath.Join(t.TempDir(), "state.db"), databaseStoreSchema())
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	db := st.DB()
	spawnPoolingHierarchy(ctx, t, db)

	subjects := subject.Resolver{Store: store.NewSubjectStore(db)}
	appendFn := func(context.Context, *event.Event) (int64, error) { return 1, nil }
	body := mustJSON(t, map[string]string{"repo": "p1", "prompt": "fix it"})
	hc := daemon.HandlerCtx{
		Ctx: ctx, Env: daemon.Envelope{Body: body},
		Window: subject.Window{Session: "parent", ClaudePID: 4242},
		Scope:  "/parent", Subjects: subjects, DB: db, Append: appendFn,
	}

	reply := runTyped(handleSpawn, hc)
	if !reply.OK {
		t.Fatalf("reply not ok: %s", reply.Error)
	}
	var out struct {
		AgentID string `json:"id"`
	}
	if err := json.Unmarshal(reply.Body, &out); err != nil {
		t.Fatalf("reply body: %v", err)
	}

	want := "agent-" + out.AgentID[:8]
	if gotSpec.Name != want {
		t.Errorf("spawn spec name = %q, want %q", gotSpec.Name, want)
	}
	ag, err := getAgent(ctx, db, out.AgentID)
	if err != nil {
		t.Fatalf("getAgent: %v", err)
	}
	if ag.Name != want {
		t.Errorf("agent row name = %q, want %q", ag.Name, want)
	}
}

// TestResolveSpawnSprintNoTarget asserts a bare spawn with nothing active to default to
// fails InvalidRequest, not InternalError.
func TestResolveSpawnSprintNoTarget(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	db := newTestDB(ctx, t)

	hc := opCtx(db, nil, nil)
	_, err := resolveSpawnSprint(hc, "", "", "")
	if err == nil {
		t.Fatal("resolveSpawnSprint with no target did not error")
	}
	if !strings.HasPrefix(err.Error(), "InvalidRequest: ") {
		t.Fatalf("resolveSpawnSprint error = %q, want InvalidRequest prefix", err.Error())
	}
}

// spawnPoolingHierarchy inserts the repo/workstream/sprint a pooling test spawns into.
func spawnPoolingHierarchy(ctx context.Context, t *testing.T, db *sql.DB) {
	t.Helper()
	if err := insertRepo(ctx, db, repoRow{
		ID: "p1", Name: "alpha", Backend: "spawntest",
		Cwd: "/tmp/alpha", Status: StatusActive, CreatedAt: "t0",
	}); err != nil {
		t.Fatalf("insertRepo: %v", err)
	}
	if err := insertWorkstream(ctx, db, workstreamRow{
		ID: "w1", RepoID: "p1", Name: "main", Backend: "spawntest", WorkspaceHandle: "ws-1",
		Branch: "main", Worktree: "/tmp/alpha", IsPrimary: true, Status: StatusActive, CreatedAt: "t0",
	}); err != nil {
		t.Fatalf("insertWorkstream: %v", err)
	}
	if err := insertSprint(ctx, db, sprintRow{
		ID: "s1", WorkstreamID: "w1", Name: "main", Status: StatusActive, CreatedAt: "t0",
	}); err != nil {
		t.Fatalf("insertSprint: %v", err)
	}
}

// pooledLookupCases is the shared {fallback, pooled} lookupPath table for the
// handleSpawn and respawnAgent pooling tests.
var pooledLookupCases = []struct {
	name     string
	lookup   func(string) (string, error)
	wantHead []string
}{
	{"fallback", func(string) (string, error) { return "", exec.ErrNotFound }, []string{"claude", "--permission-mode", "bypassPermissions"}},
	{"pooled", func(string) (string, error) { return "/opt/homebrew/bin/ccp", nil }, []string{"/opt/homebrew/bin/ccp", "run", "--permission-mode", "bypassPermissions"}},
}

// TestHandleSpawnPooling proves the argv handleSpawn hands the backend carries
// claudeInvocation's ccp/claude decision, head and all.
func TestHandleSpawnPooling(t *testing.T) {
	old := pollInterval
	pollInterval = 5 * time.Millisecond
	t.Cleanup(func() { pollInterval = old })
	sandboxHome(t)

	for _, tc := range pooledLookupCases {
		t.Run(tc.name, func(t *testing.T) {
			oldLookup := lookupPath
			lookupPath = tc.lookup
			t.Cleanup(func() { lookupPath = oldLookup })

			ctx, cancel := context.WithCancel(context.Background())
			t.Cleanup(cancel)
			tailers = newTestTailerManager(ctx)

			var gotSpec backend.SpawnSpec
			backend.Register(spawnBackend{spec: &gotSpec})

			st, err := store.Open(context.Background(), filepath.Join(t.TempDir(), "state.db"), databaseStoreSchema())
			if err != nil {
				t.Fatalf("store.Open: %v", err)
			}
			t.Cleanup(func() { _ = st.Close() })
			db := st.DB()
			spawnPoolingHierarchy(ctx, t, db)

			subjects := subject.Resolver{Store: store.NewSubjectStore(db)}
			appendFn := func(context.Context, *event.Event) (int64, error) { return 1, nil }
			body := mustJSON(t, map[string]string{"repo": "p1", "name": "worker", "prompt": "fix it"})
			hc := daemon.HandlerCtx{
				Ctx: ctx, Env: daemon.Envelope{Body: body},
				Window: subject.Window{Session: "parent", ClaudePID: 4242},
				Scope:  "/parent", Subjects: subjects, DB: db, Append: appendFn,
			}

			reply := runTyped(handleSpawn, hc)
			if !reply.OK {
				t.Fatalf("reply not ok: %s", reply.Error)
			}
			self, err := os.Executable()
			if err != nil {
				t.Fatalf("os.Executable: %v", err)
			}
			wantHead := append([]string{self, scrubExecCmdName, "--"}, tc.wantHead...)
			if len(gotSpec.Command) < len(wantHead) || !slices.Equal(gotSpec.Command[:len(wantHead)], wantHead) {
				t.Fatalf("spawn command head = %v, want %v", gotSpec.Command, wantHead)
			}
		})
	}
}

// TestRespawnAgentPooling proves respawnAgent's resumeCommand argv reflects the
// same claudeInvocation ccp/claude decision handleSpawn's claudeCommand does.
func TestRespawnAgentPooling(t *testing.T) {
	old := pollInterval
	pollInterval = 5 * time.Millisecond
	t.Cleanup(func() { pollInterval = old })
	sandboxHome(t)

	for _, tc := range pooledLookupCases {
		t.Run(tc.name, func(t *testing.T) {
			oldLookup := lookupPath
			lookupPath = tc.lookup
			t.Cleanup(func() { lookupPath = oldLookup })

			ctx, cancel := context.WithCancel(context.Background())
			t.Cleanup(cancel)
			tailers = newTestTailerManager(ctx)

			var gotSpec backend.SpawnSpec
			backend.Register(spawnBackend{spec: &gotSpec})

			db := newTestDB(ctx, t)
			spawnPoolingHierarchy(ctx, t, db)
			ag := agentRow{
				ID: "a1", SprintID: "s1", Backend: "spawntest", TerminalHandle: "term-0",
				SessionID: "sess-1", Scope: "/tmp/alpha", Name: "worker",
				Status: StatusActive, State: StateUnknown, CreatedAt: "t0",
			}
			mustInsertAgent(ctx, t, db, ag)

			appendFn := func(context.Context, *event.Event) (int64, error) { return 1, nil }
			if _, err := respawnAgent(ctx, db, appendFn, ag); err != nil {
				t.Fatalf("respawnAgent: %v", err)
			}
			self, err := os.Executable()
			if err != nil {
				t.Fatalf("os.Executable: %v", err)
			}
			wantHead := append([]string{self, scrubExecCmdName, "--"}, tc.wantHead...)
			if len(gotSpec.Command) < len(wantHead) || !slices.Equal(gotSpec.Command[:len(wantHead)], wantHead) {
				t.Fatalf("respawn command head = %v, want %v", gotSpec.Command, wantHead)
			}
		})
	}
}

// respawnPersistFixture builds the world respawnAgent's persist-failure tests
// share: a short poll interval, a test tailer manager, and a DB carrying the
// spawn-pooling hierarchy plus one active spawntest agent.
func respawnPersistFixture(t *testing.T) (context.Context, context.CancelFunc, *sql.DB, agentRow) {
	t.Helper()
	old := pollInterval
	pollInterval = 5 * time.Millisecond
	t.Cleanup(func() { pollInterval = old })
	sandboxHome(t)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	tailers = newTestTailerManager(ctx)

	db := newTestDB(ctx, t)
	spawnPoolingHierarchy(ctx, t, db)
	ag := agentRow{
		ID: "a1", SprintID: "s1", Backend: "spawntest", TerminalHandle: "term-0",
		SessionID: "sess-1", Scope: "/tmp/alpha", Name: "worker",
		Status: StatusActive, State: StateUnknown, CreatedAt: "t0",
	}
	mustInsertAgent(ctx, t, db, ag)
	return ctx, cancel, db, ag
}

// ctxKillBackend fails Kill under a canceled context, the way a real RPC-backed
// backend would, so the compensation kill's cancel-detachment is observable.
type ctxKillBackend struct {
	spawnBackend
}

func (b ctxKillBackend) Kill(ctx context.Context, agent backend.AgentHandle) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return b.spawnBackend.Kill(ctx, agent)
}

// failingKillBackend fails every Kill, driving respawnAgent's leaked-terminal path.
type failingKillBackend struct {
	spawnBackend
	killErr error
}

func (b failingKillBackend) Kill(context.Context, backend.AgentHandle) error { return b.killErr }

// TestRespawnAgentKillsTerminalOnPersistFailure proves respawnAgent compensates a
// spawn that succeeds but fails to persist: the just-spawned terminal (not the
// prior incarnation's) is killed, so it never survives untracked.
func TestRespawnAgentKillsTerminalOnPersistFailure(t *testing.T) {
	ctx, _, db, ag := respawnPersistFixture(t)

	killed := &[]backend.AgentHandle{}
	backend.Register(spawnBackend{
		killed: killed,
		onSpawn: func(backend.SpawnSpec) {
			if _, err := db.ExecContext(ctx, `DROP TABLE orchestrate_agents`); err != nil {
				t.Errorf("drop agents: %v", err)
			}
		},
	})

	appendFn := func(context.Context, *event.Event) (int64, error) { return 1, nil }
	if _, err := respawnAgent(ctx, db, appendFn, ag); err == nil {
		t.Fatal("respawnAgent succeeded despite a dropped agents table")
	}
	if len(*killed) != 1 {
		t.Fatalf("terminal kills = %d, want 1 (the orphaned new terminal was torn down)", len(*killed))
	}
	if got, want := (*killed)[0].ID, "term-1"; got != want {
		t.Errorf("killed terminal = %q, want %q (the new terminal, not the prior %q)", got, want, ag.TerminalHandle)
	}
}

// TestRespawnAgentCanceledCtxPersistFailureStillKills proves the compensating kill
// shares no fate with the failed persist: with the caller's ctx canceled mid-spawn
// (failing the persist and any DB read), the kill still lands on the fresh terminal
// from in-hand values under a cancel-detached ctx.
func TestRespawnAgentCanceledCtxPersistFailureStillKills(t *testing.T) {
	ctx, cancel, db, ag := respawnPersistFixture(t)

	killed := &[]backend.AgentHandle{}
	backend.Register(ctxKillBackend{spawnBackend{
		killed:  killed,
		onSpawn: func(backend.SpawnSpec) { cancel() },
	}})

	appendFn := func(context.Context, *event.Event) (int64, error) { return 1, nil }
	_, err := respawnAgent(ctx, db, appendFn, ag)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("respawnAgent error = %v, want context.Canceled", err)
	}
	if len(*killed) != 1 {
		t.Fatalf("terminal kills = %d, want 1 despite the canceled ctx", len(*killed))
	}
	if got, want := (*killed)[0].ID, "term-1"; got != want {
		t.Errorf("killed terminal = %q, want the fresh %q", got, want)
	}
	if got, want := (*killed)[0].WorkstreamID, "ws-1"; got != want {
		t.Errorf("kill WorkstreamID = %q, want the backend workspace %q resolved without DB reads", got, want)
	}
}

// TestRespawnAgentKillFailureSurfacesLeakedTerminal proves a compensation kill that
// itself fails is never silent: both errors come back joined, carrying the leaked
// terminal's id, and the leak is logged with enough identity for manual cleanup.
func TestRespawnAgentKillFailureSurfacesLeakedTerminal(t *testing.T) {
	ctx, _, db, ag := respawnPersistFixture(t)

	var logs bytes.Buffer
	oldOut := log.Writer()
	log.SetOutput(&logs)
	t.Cleanup(func() { log.SetOutput(oldOut) })

	killErr := errors.New("cmux gone")
	backend.Register(failingKillBackend{spawnBackend{onSpawn: func(backend.SpawnSpec) {
		if _, err := db.ExecContext(ctx, `DROP TABLE orchestrate_agents`); err != nil {
			t.Errorf("drop agents: %v", err)
		}
	}}, killErr})

	appendFn := func(context.Context, *event.Event) (int64, error) { return 1, nil }
	_, err := respawnAgent(ctx, db, appendFn, ag)
	if !errors.Is(err, killErr) {
		t.Fatalf("respawnAgent error = %v, want it to join the kill failure %v", err, killErr)
	}
	if !strings.Contains(err.Error(), "no such table") {
		t.Errorf("error %q lacks the persist failure", err)
	}
	if !strings.Contains(err.Error(), "term-1") {
		t.Errorf("error %q lacks the leaked terminal id term-1", err)
	}
	for _, want := range []string{`"a1"`, "spawntest/term-1", "workspace ws-1", "session sess-1"} {
		if !strings.Contains(logs.String(), want) {
			t.Errorf("leak log %q lacks %q", logs.String(), want)
		}
	}
}

// TestSpawnedPayloadTerminalKey guards the map→struct conversion of the
// EventSpawned body: the "terminal" key must survive serialization even when the
// agent has no terminal handle yet, proving the struct field carries no omitempty.
func TestSpawnedPayloadTerminalKey(t *testing.T) {
	for _, tc := range []struct {
		name     string
		ag       agentRow
		wantTerm string
	}{
		{"with terminal handle", agentRow{ID: "a1", Backend: "spawntest", TerminalHandle: "term-1"}, "term-1"},
		{"empty terminal handle still emits the key", agentRow{ID: "a2", Backend: "spawntest", TerminalHandle: ""}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var got map[string]json.RawMessage
			if err := json.Unmarshal(spawnedPayload(tc.ag), &got); err != nil {
				t.Fatalf("spawnedPayload produced invalid JSON: %v", err)
			}
			raw, ok := got["terminal"]
			if !ok {
				t.Fatalf("spawned payload missing \"terminal\" key: %v", got)
			}
			var term string
			if err := json.Unmarshal(raw, &term); err != nil {
				t.Fatalf("terminal value not a string: %v", err)
			}
			if term != tc.wantTerm {
				t.Errorf("terminal = %q, want %q", term, tc.wantTerm)
			}
		})
	}
}

func keysOf(m map[string]*tailerCancel) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}

// TestHandleSpawnRejectsKilledHierarchy proves a spawn fails loud when any level of
// the resolved hierarchy — sprint, workstream, or repo — is no longer active, so a
// live agent can never attach to a soft-killed target. The guard fires before the
// backend or subject is touched, so no event is ever appended.
func TestHandleSpawnRejectsKilledHierarchy(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name                           string
		repoStatus, wsStatus, spStatus LifecycleStatus
	}{
		{"killed sprint", StatusActive, StatusActive, StatusKilled},
		{"killed workstream", StatusActive, StatusKilled, StatusActive},
		{"killed repo", StatusKilled, StatusActive, StatusActive},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := newTestDB(ctx, t)
			if err := insertRepo(ctx, db, repoRow{ID: "p1", Name: "alpha", Backend: "spawntest", Cwd: "/tmp/a", Status: tc.repoStatus, CreatedAt: "t0"}); err != nil {
				t.Fatalf("insertRepo: %v", err)
			}
			if err := insertWorkstream(ctx, db, workstreamRow{
				ID: "w1", RepoID: "p1", Name: "main", Backend: "spawntest", WorkspaceHandle: "ws-1",
				Branch: "main", Worktree: "/tmp/a", IsPrimary: true, Status: tc.wsStatus, CreatedAt: "t0",
			}); err != nil {
				t.Fatalf("insertWorkstream: %v", err)
			}
			if err := insertSprint(ctx, db, sprintRow{ID: "s1", WorkstreamID: "w1", Name: "main", Status: tc.spStatus, CreatedAt: "t0"}); err != nil {
				t.Fatalf("insertSprint: %v", err)
			}
			appendFn := func(context.Context, *event.Event) (int64, error) {
				t.Fatal("Append must not be called when the hierarchy is not active")
				return 0, nil
			}
			//nolint:contextcheck // handleSpawn's tailer derives from the daemon-lifetime base ctx by design (see tailerManager doc)
			reply := runTyped(handleSpawn, opCtx(db, mustJSON(t, map[string]string{"sprint": "s1"}), appendFn))
			if reply.OK || reply.Error == "" {
				t.Fatalf("reply = %+v, want ok=false for a non-active hierarchy", reply)
			}
		})
	}
}

// TestHandleSpawnRejectsRelativeCwdWithNoScope proves a relative --cwd fails loud
// over a scopeless (HTTP) envelope instead of silently resolving against "" (the
// long-lived daemon's own cwd, never the caller's).
func TestHandleSpawnRejectsRelativeCwdWithNoScope(t *testing.T) {
	ctx := context.Background()
	db := newTestDB(ctx, t)
	backend.Register(spawnBackend{spec: &backend.SpawnSpec{}})
	spawnPoolingHierarchy(ctx, t, db)

	body := mustJSON(t, map[string]string{"repo": "p1", "cwd": "sub/dir"})
	reply := runTyped(handleSpawn, opCtx(db, body, func(context.Context, *event.Event) (int64, error) {
		t.Fatal("Append must not be called when cwd cannot be resolved")
		return 0, nil
	}))
	if reply.OK || !strings.HasPrefix(reply.Error, "InvalidRequest: ") {
		t.Fatalf("reply = %+v, want InvalidRequest", reply)
	}
}

// TestHandleAgentRespawn covers cco.agent.respawn's eligibility matrix: the
// agent_id/dead XOR validation, an active or chain-killed agent rejected as a
// Conflict, an eligible exited agent revived into its same session with a fresh
// restart budget (not resetRestart's semantics) and an EventRestarted, and the dead
// sweep silently skipping ineligible agents.
func TestHandleAgentRespawn(t *testing.T) {
	old := pollInterval
	pollInterval = 5 * time.Millisecond
	t.Cleanup(func() { pollInterval = old })
	sandboxHome(t)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	tailers = newTestTailerManager(ctx)

	db := newTestDB(ctx, t)
	var gotSpec backend.SpawnSpec
	backend.Register(spawnBackend{spec: &gotSpec})

	if err := insertRepo(ctx, db, repoRow{ID: "p1", Name: "alpha", Backend: "spawntest", Cwd: "/tmp/a", Status: StatusActive, CreatedAt: "t0"}); err != nil {
		t.Fatalf("insertRepo: %v", err)
	}
	if err := insertWorkstream(ctx, db, workstreamRow{
		ID: "w1", RepoID: "p1", Name: "main", Backend: "spawntest", WorkspaceHandle: "ws-1",
		Branch: "main", Worktree: "/tmp/a", IsPrimary: true, Status: StatusActive, CreatedAt: "t0",
	}); err != nil {
		t.Fatalf("insertWorkstream: %v", err)
	}
	if err := insertSprint(ctx, db, sprintRow{ID: "s1", WorkstreamID: "w1", Name: "main", Status: StatusActive, CreatedAt: "t0"}); err != nil {
		t.Fatalf("insertSprint: %v", err)
	}
	if err := insertSprint(ctx, db, sprintRow{ID: "s2", WorkstreamID: "w1", Name: "dead", Status: StatusKilled, CreatedAt: "t0"}); err != nil {
		t.Fatalf("insertSprint: %v", err)
	}

	mustInsertAgent(ctx, t, db, agentRow{
		ID: "a-active", SprintID: "s1", Backend: "spawntest", TerminalHandle: "term-old",
		SessionID: "sess-active", Scope: "/tmp/a", Name: "active", SubjectID: "subj-active",
		Status: StatusActive, State: StateWorking, CreatedAt: "t0",
	})
	mustInsertAgent(ctx, t, db, agentRow{
		ID: "a-chain-dead", SprintID: "s2", Backend: "spawntest", TerminalHandle: "term-old2",
		SessionID: "sess-chain-dead", Scope: "/tmp/a", Name: "chain-dead", SubjectID: "subj-chain-dead",
		Status: StatusExited, State: StateIdle, CreatedAt: "t0", RestartCount: 2, LastRestartAt: "t0",
	})
	mustInsertAgent(ctx, t, db, agentRow{
		ID: "a-eligible", SprintID: "s1", Backend: "spawntest", TerminalHandle: "term-old3",
		SessionID: "sess-eligible", Scope: "/tmp/a", Name: "eligible", SubjectID: "subj-eligible",
		Status: StatusExited, State: StateIdle, CreatedAt: "t0", RestartCount: 3, LastRestartAt: "2026-06-01T00:00:00Z",
	})

	t.Run("both agent_id and dead set is invalid", func(t *testing.T) {
		log := &eventLog{}
		reply := runTyped(handleAgentRespawn, opCtx(db, mustJSON(t, map[string]any{"agent_id": "a-eligible", "dead": true}), log.append))
		if reply.OK || !strings.HasPrefix(reply.Error, "InvalidRequest: ") {
			t.Fatalf("reply = %+v, want InvalidRequest", reply)
		}
	})

	t.Run("neither agent_id nor dead set is invalid", func(t *testing.T) {
		log := &eventLog{}
		reply := runTyped(handleAgentRespawn, opCtx(db, mustJSON(t, map[string]any{}), log.append))
		if reply.OK || !strings.HasPrefix(reply.Error, "InvalidRequest: ") {
			t.Fatalf("reply = %+v, want InvalidRequest", reply)
		}
	})

	t.Run("an active agent is a conflict", func(t *testing.T) {
		log := &eventLog{}
		reply := runTyped(handleAgentRespawn, opCtx(db, mustJSON(t, map[string]any{"agent_id": "a-active"}), log.append))
		if reply.OK || !strings.HasPrefix(reply.Error, "Conflict: ") {
			t.Fatalf("reply = %+v, want Conflict", reply)
		}
	})

	t.Run("an exited agent whose sprint is killed is a conflict", func(t *testing.T) {
		log := &eventLog{}
		reply := runTyped(handleAgentRespawn, opCtx(db, mustJSON(t, map[string]any{"agent_id": "a-chain-dead"}), log.append))
		if reply.OK || !strings.HasPrefix(reply.Error, "Conflict: ") {
			t.Fatalf("reply = %+v, want Conflict", reply)
		}
	})

	t.Run("an eligible exited agent respawns into the same session", func(t *testing.T) {
		log := &eventLog{}
		reply := runTyped(handleAgentRespawn, opCtx(db, mustJSON(t, map[string]any{"agent_id": "a-eligible"}), log.append))
		if !reply.OK {
			t.Fatalf("reply not ok: %s", reply.Error)
		}
		var out agentRespawnResult
		if err := json.Unmarshal(reply.Body, &out); err != nil {
			t.Fatal(err)
		}
		if len(out.Respawned) != 1 || out.Respawned[0].ID != "a-eligible" || out.Respawned[0].SessionID != "sess-eligible" {
			t.Fatalf("respawned = %+v, want [{ID:a-eligible SessionID:sess-eligible ...}]", out.Respawned)
		}
		if out.Respawned[0].Status != string(StatusActive) {
			t.Fatalf("respawned status = %q, want active", out.Respawned[0].Status)
		}

		ag, err := getAgent(ctx, db, "a-eligible")
		if err != nil {
			t.Fatal(err)
		}
		if ag.RestartCount != 0 {
			t.Fatalf("RestartCount = %d, want 0 (a fresh budget, not resetRestart's semantics)", ag.RestartCount)
		}
		if ag.LastRestartAt == "" || ag.LastRestartAt == "2026-06-01T00:00:00Z" {
			t.Fatalf("LastRestartAt = %q, want a fresh stamp (resetRestart would blank it instead)", ag.LastRestartAt)
		}
		if log.count(EventRestarted) != 1 {
			t.Fatalf("EventRestarted count = %d, want 1; events=%v", log.count(EventRestarted), log.types())
		}
	})

	t.Run("dead sweep respawns eligible agents and silently skips ineligible ones", func(t *testing.T) {
		// a-eligible is active from the prior subtest; re-exit it so the sweep has an
		// eligible candidate alongside the still-ineligible a-chain-dead.
		if err := setAgentLifecycle(ctx, db, "a-eligible", StatusExited); err != nil {
			t.Fatal(err)
		}
		log := &eventLog{}
		reply := runTyped(handleAgentRespawn, opCtx(db, mustJSON(t, map[string]any{"dead": true}), log.append))
		if !reply.OK {
			t.Fatalf("reply not ok: %s", reply.Error)
		}
		var out agentRespawnResult
		if err := json.Unmarshal(reply.Body, &out); err != nil {
			t.Fatal(err)
		}
		if len(out.Respawned) != 1 || out.Respawned[0].ID != "a-eligible" {
			t.Fatalf("respawned = %+v, want exactly [a-eligible] (a-chain-dead skipped, a-active not exited)", out.Respawned)
		}
	})
}

// TestHandleAgentRespawnDeadSweepReportsFailures proves the {dead:true} sweep continues
// past a real per-agent failure (finding 5): an eligible agent on a vanished backend
// lands in Failed while a healthy sibling still respawns, and the op itself succeeds.
func TestHandleAgentRespawnDeadSweepReportsFailures(t *testing.T) {
	old := pollInterval
	pollInterval = 5 * time.Millisecond
	t.Cleanup(func() { pollInterval = old })
	oldLookup := lookupPath
	lookupPath = func(string) (string, error) { return "", exec.ErrNotFound }
	t.Cleanup(func() { lookupPath = oldLookup })
	sandboxHome(t)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	tailers = newTestTailerManager(ctx)
	installTestFleet(t)
	db := newTestDB(ctx, t)
	backend.Register(spawnBackend{spec: &backend.SpawnSpec{}})

	if err := insertRepo(ctx, db, repoRow{ID: "p1", Name: "alpha", Backend: "spawntest", Cwd: "/tmp/a", Status: StatusActive, CreatedAt: "t0"}); err != nil {
		t.Fatal(err)
	}
	if err := insertWorkstream(ctx, db, workstreamRow{
		ID: "w1", RepoID: "p1", Name: "main", Backend: "spawntest", WorkspaceHandle: "ws-1",
		Branch: "main", Worktree: "/tmp/a", IsPrimary: true, Status: StatusActive, CreatedAt: "t0",
	}); err != nil {
		t.Fatal(err)
	}
	if err := insertSprint(ctx, db, sprintRow{ID: "s1", WorkstreamID: "w1", Name: "main", Status: StatusActive, CreatedAt: "t0"}); err != nil {
		t.Fatal(err)
	}
	// a-ok respawns cleanly; a-bad is eligible (its hierarchy is active) but its backend is
	// gone, so respawnAgent fails with a non-Conflict error the sweep must record, not abort on.
	mustInsertAgent(ctx, t, db, agentRow{
		ID: "a-ok", SprintID: "s1", Backend: "spawntest", TerminalHandle: "term-ok",
		SessionID: "sess-ok", Scope: "/tmp/a", Name: "ok", SubjectID: "subj-ok",
		Status: StatusExited, State: StateIdle, CreatedAt: "t0",
	})
	mustInsertAgent(ctx, t, db, agentRow{
		ID: "a-bad", SprintID: "s1", Backend: "ghost", TerminalHandle: "term-bad",
		SessionID: "sess-bad", Scope: "/tmp/a", Name: "bad", SubjectID: "subj-bad",
		Status: StatusExited, State: StateIdle, CreatedAt: "t1",
	})

	log := &eventLog{}
	reply := runTyped(handleAgentRespawn, opCtx(db, mustJSON(t, map[string]any{"dead": true}), log.append))
	if !reply.OK {
		t.Fatalf("sweep reply not ok: %s (a per-agent failure must not fail the whole sweep)", reply.Error)
	}
	var out agentRespawnResult
	if err := json.Unmarshal(reply.Body, &out); err != nil {
		t.Fatal(err)
	}
	if len(out.Respawned) != 1 || out.Respawned[0].ID != "a-ok" {
		t.Fatalf("respawned = %+v, want exactly [a-ok] (the sweep continued past a-bad)", out.Respawned)
	}
	if len(out.Failed) != 1 || out.Failed[0].ID != "a-bad" || out.Failed[0].Error == "" {
		t.Fatalf("failed = %+v, want one entry for a-bad with a non-empty error", out.Failed)
	}
}

// TestSpawnKillOrphanRace covers the spawn/container-kill orphan window (finding 4): a
// spawn whose insert lands around a concurrent sprint kill must never leave a live agent
// under a killed sprint. The two orders are driven deterministically — the kill via the
// spawnAfterInsert seam, the capture via direct sequencing.
func TestSpawnKillOrphanRace(t *testing.T) {
	old := pollInterval
	pollInterval = 5 * time.Millisecond
	t.Cleanup(func() { pollInterval = old })
	oldLookup := lookupPath
	lookupPath = func(string) (string, error) { return "", exec.ErrNotFound }
	t.Cleanup(func() { lookupPath = oldLookup })

	newEnv := func(t *testing.T) (context.Context, *sql.DB, *eventLog, *[]backend.AgentHandle) {
		t.Helper()
		sandboxHome(t)
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		tailers = newTestTailerManager(ctx)
		log, _ := installTestFleet(t)
		killed := &[]backend.AgentHandle{}
		backend.Register(spawnBackend{spec: &backend.SpawnSpec{}, killed: killed})
		st, err := store.Open(context.Background(), filepath.Join(t.TempDir(), "state.db"), databaseStoreSchema())
		if err != nil {
			t.Fatalf("store.Open: %v", err)
		}
		t.Cleanup(func() { _ = st.Close() })
		db := st.DB()
		if err := insertRepo(ctx, db, repoRow{ID: "p1", Name: "alpha", Backend: "spawntest", Cwd: "/tmp/a", Status: StatusActive, CreatedAt: "t0"}); err != nil {
			t.Fatal(err)
		}
		if err := insertWorkstream(ctx, db, workstreamRow{
			ID: "w1", RepoID: "p1", Name: "main", Backend: "spawntest", WorkspaceHandle: "ws-1",
			Branch: "main", Worktree: "/tmp/a", IsPrimary: true, Status: StatusActive, CreatedAt: "t0",
		}); err != nil {
			t.Fatal(err)
		}
		if err := insertSprint(ctx, db, sprintRow{ID: "s1", WorkstreamID: "w1", Name: "main", Status: StatusActive, CreatedAt: "t0"}); err != nil {
			t.Fatal(err)
		}
		return ctx, db, log, killed
	}
	spawnHC := func(ctx context.Context, db *sql.DB, log *eventLog) daemon.HandlerCtx {
		return daemon.HandlerCtx{
			Ctx: ctx, Env: daemon.Envelope{Body: mustJSON(t, map[string]string{"repo": "p1", "name": "worker"})},
			Window: subject.Window{Session: "parent", ClaudePID: 4242}, Scope: "/parent",
			Subjects: subject.Resolver{Store: store.NewSubjectStore(db)}, DB: db, Append: log.append,
		}
	}

	t.Run("spawn after kill compensates and conflicts", func(t *testing.T) {
		ctx, db, log, killed := newEnv(t)
		// Kill the sprint in the window between the agent insert and the hierarchy re-check.
		prev := spawnAfterInsert
		spawnAfterInsert = func() {
			if err := setSprintStatus(ctx, db, "s1", StatusKilled); err != nil {
				t.Fatal(err)
			}
		}
		t.Cleanup(func() { spawnAfterInsert = prev })

		reply := runTyped(handleSpawn, spawnHC(ctx, db, log))
		if reply.OK || !strings.HasPrefix(reply.Error, "Conflict: ") {
			t.Fatalf("reply = %+v, want Conflict (the re-check saw the killed sprint)", reply)
		}
		agents, err := listAgents(ctx, db, "s1", "")
		if err != nil {
			t.Fatal(err)
		}
		if len(agents) != 1 {
			t.Fatalf("agents under s1 = %d, want 1 (the compensated tombstone)", len(agents))
		}
		if agents[0].Status != StatusExited {
			t.Fatalf("compensated agent status = %q, want exited (no live orphan under a killed sprint)", agents[0].Status)
		}
		if len(*killed) != 1 {
			t.Fatalf("terminal kills = %d, want 1 (compensation tore down the just-spawned terminal)", len(*killed))
		}
		if n := log.count(FrameAgentSpawned); n != 0 {
			t.Fatalf("fleet.agent.spawned count = %d, want 0 (a compensated spawn is never announced)", n)
		}
	})

	t.Run("kill after insert captures the agent in teardown", func(t *testing.T) {
		ctx, db, log, killed := newEnv(t)
		reply := runTyped(handleSpawn, spawnHC(ctx, db, log))
		if !reply.OK {
			t.Fatalf("spawn failed: %s", reply.Error)
		}
		var out agentSpawnResult
		if err := json.Unmarshal(reply.Body, &out); err != nil {
			t.Fatal(err)
		}
		if reply := runTyped(handleSprintKill, opCtx(db, mustJSON(t, map[string]string{"id": "s1"}), log.append)); !reply.OK {
			t.Fatalf("sprint kill failed: %s", reply.Error)
		}
		ag, err := getAgent(ctx, db, out.ID)
		if err != nil {
			t.Fatal(err)
		}
		if ag.Status != StatusExited {
			t.Fatalf("agent status = %q after sprint kill, want exited (captured by the mark's teardown list)", ag.Status)
		}
		if !slices.ContainsFunc(*killed, func(h backend.AgentHandle) bool { return h.ID == "term-1" }) {
			t.Fatalf("killed terminals = %+v, want the captured agent's term-1", *killed)
		}
		if got := exitedReasons(t, log); len(got) != 1 || got[0] != reasonKilled {
			t.Fatalf("exited frames = %v, want one killed", got)
		}
	})
}

// TestSpawnFastChildExitSerializesBehindLock pins handleSpawn's post-insert critical
// section: once the agent row is inserted, a pty-host childExited report resolving it
// by session id must serialize behind the spawn's own agentLock. A lock-free
// continuation would let the report's respawn run first, then cancel the
// REPLACEMENT's tailer, leave the prober dialing the old incarnation's socket, and
// count the budget from the stale pre-respawn row. The spawn parks in the seam
// between the insert and the tailer start; the report must block there, then land
// after the spawn completes and drive one clean respawn (fresh terminal, rotated
// nonce, one counted restart, the replacement's tailer registered).
func TestSpawnFastChildExitSerializesBehindLock(t *testing.T) {
	old := pollInterval
	pollInterval = 5 * time.Millisecond
	t.Cleanup(func() { pollInterval = old })
	oldLookup := lookupPath
	lookupPath = func(string) (string, error) { return "", exec.ErrNotFound }
	t.Cleanup(func() { lookupPath = oldLookup })
	sandboxHome(t)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	tailers = newTestTailerManager(ctx)
	log, _ := installTestFleet(t)
	var bmu sync.Mutex
	spawns := 0
	nextTerm := "term-1"
	var killed []string
	var spawnSids []string
	backend.Register(superviseBackend{
		enumerate: true,
		mu:        &bmu, spawns: &spawns, nextTerm: &nextTerm, killed: &killed, spawnSids: &spawnSids,
	})
	st, err := store.Open(context.Background(), filepath.Join(t.TempDir(), "state.db"), databaseStoreSchema())
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	db := st.DB()
	if err := insertRepo(ctx, db, repoRow{ID: "p1", Name: "alpha", Backend: "supervisetest", Cwd: "/tmp/a", Status: StatusActive, CreatedAt: "t0"}); err != nil {
		t.Fatal(err)
	}
	if err := insertWorkstream(ctx, db, workstreamRow{
		ID: "w1", RepoID: "p1", Name: "main", Backend: "supervisetest", WorkspaceHandle: "ws-1",
		Branch: "main", Worktree: "/tmp/a", IsPrimary: true, Status: StatusActive, CreatedAt: "t0",
	}); err != nil {
		t.Fatal(err)
	}
	if err := insertSprint(ctx, db, sprintRow{ID: "s1", WorkstreamID: "w1", Name: "main", Status: StatusActive, CreatedAt: "t0"}); err != nil {
		t.Fatal(err)
	}

	parked := make(chan struct{})
	release := make(chan struct{})
	prev := spawnAfterInsert
	spawnAfterInsert = func() {
		parked <- struct{}{}
		<-release
	}
	t.Cleanup(func() { spawnAfterInsert = prev })

	spawnDone := make(chan daemon.Reply, 1)
	go func() {
		spawnDone <- runTyped(handleSpawn, daemon.HandlerCtx{
			Ctx: ctx, Env: daemon.Envelope{Body: mustJSON(t, map[string]string{"repo": "p1", "name": "worker"})},
			Window: subject.Window{Session: "parent", ClaudePID: 4242}, Scope: "/parent",
			Subjects: subject.Resolver{Store: store.NewSubjectStore(db)}, DB: db, Append: log.append,
		})
	}()
	<-parked // the spawn is parked between its insert and its tailer start

	agents, err := listAgents(ctx, db, "", "")
	if err != nil {
		t.Fatal(err)
	}
	if len(agents) != 1 {
		t.Fatalf("agents = %d, want the just-inserted row", len(agents))
	}
	inserted := agents[0]
	if lock := agentLock(inserted.ID); lock.TryLock() {
		lock.Unlock()
		t.Fatal("agentLock free between insert and tailer start; the spawn continuation must hold it")
	}
	bmu.Lock()
	nextTerm = "term-2" // the report's respawn hands back a distinguishable terminal
	bmu.Unlock()

	// The dying wrapper's report lands in the window. It must park on the lock —
	// completing here is exactly the stale-tailer interleaving.
	reportDone := make(chan agentChildExitedResult, 1)
	go func() {
		reply := runTyped(handleChildExited, opCtx(db, mustJSON(t, agentChildExitedRequest{
			SessionID: inserted.SessionID, SpawnNonce: inserted.SpawnNonce,
		}), log.append))
		if !reply.OK {
			reportDone <- agentChildExitedResult{}
			return
		}
		var res agentChildExitedResult
		if err := json.Unmarshal(reply.Body, &res); err != nil {
			reportDone <- agentChildExitedResult{}
			return
		}
		reportDone <- res
	}()
	select {
	case <-reportDone:
		t.Fatal("childExited report completed while the spawn held agentLock; it must serialize behind the spawn")
	case <-time.After(50 * time.Millisecond):
	}

	close(release)
	if reply := <-spawnDone; !reply.OK {
		t.Fatalf("spawn failed: %s", reply.Error)
	}
	if res := <-reportDone; !res.Respawned {
		t.Fatal("the report must drive the respawn once the spawn's critical section ends")
	}

	assertAgentStatus(ctx, t, db, inserted.ID, StatusActive)
	assertRestartCount(ctx, t, db, inserted.ID, 1)
	assertTerminalHandle(ctx, t, db, inserted.ID, "term-2")
	after, err := getAgent(ctx, db, inserted.ID)
	if err != nil {
		t.Fatal(err)
	}
	if after.SpawnNonce == "" || after.SpawnNonce == inserted.SpawnNonce {
		t.Fatalf("the respawn must rotate the nonce, got %q", after.SpawnNonce)
	}
	bmu.Lock()
	gotSpawns, gotKilled := spawns, append([]string(nil), killed...)
	bmu.Unlock()
	if gotSpawns != 2 {
		t.Fatalf("Spawn calls = %d, want 2 (the spawn, then the report's respawn)", gotSpawns)
	}
	if len(gotKilled) != 1 || gotKilled[0] != "term-1" {
		t.Fatalf("killed = %v, want [term-1] only (the replacement's term-2 must survive)", gotKilled)
	}
	tailers.mu.Lock()
	registered := len(tailers.cancels)
	_, hasAgent := tailers.cancels[inserted.ID]
	tailers.mu.Unlock()
	if registered != 1 || !hasAgent {
		t.Fatalf("tailers registered = %d (agent present: %v), want exactly the replacement's", registered, hasAgent)
	}
}
