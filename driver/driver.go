// Package driver defines the pluggable agent-runtime abstraction that sits
// orthogonally beside backend placement: a local driver (claude, cursor-agent)
// builds the CLI invocation a multiplexer backend launches inside a worktree,
// while a remote driver (cursor-cloud) manages agents directly over an API
// without requiring a local multiplexer pane.
package driver

import (
	"context"
	"errors"
	"fmt"
	"os/exec"
	"strings"
	"sync"
)

// Name identifies one registered agent driver.
type Name string

// Registered agent drivers.
const (
	Claude      Name = "claude"
	CursorAgent Name = "cursor-agent"
	CursorCloud Name = "cursor-cloud"
)

// Kind distinguishes drivers that launch a CLI inside a local multiplexer
// backend from drivers that manage remote agents directly over an API.
type Kind string

const (
	KindLocal  Kind = "local"
	KindRemote Kind = "remote"
)

// Precedence is the display and default-selection order of built-in drivers.
// Claude remains the default driver for full backwards compatibility.
var Precedence = []Name{Claude, CursorAgent, CursorCloud}

// Sentinel errors returned by remote drivers.
var (
	ErrAgentArchived = errors.New("cloud agent is archived")
	ErrStreamExpired = errors.New("cloud agent stream expired")
)

// lookupPath is replaceable in tests so availability and argv generation stay
// hermetic without touching the host PATH.
var lookupPath = exec.LookPath

// SpawnSpec carries the parameters needed to launch a new agent session.
// Local drivers consume the fields relevant to their CLI; remote drivers
// consume Prompt, Name, Model, RepoURL, Ref, and AutoCreatePR.
type SpawnSpec struct {
	Self         string
	SessionID    string
	Scope        string
	Name         string
	Prompt       string
	Model        string
	RepoURL      string
	Ref          string
	AutoCreatePR bool
	ChannelID    string
	SettingsJSON string
	SystemBrief  string
}

// ResumeSpec carries the parameters needed to resume an existing local agent
// session into a fresh terminal.
type ResumeSpec struct {
	Self         string
	SessionID    string
	Scope        string
	Model        string
	ChannelID    string
	SettingsJSON string
	SystemBrief  string
}

// RemoteSpawnResult reports the identifiers returned by a remote driver when a
// new agent is created.
type RemoteSpawnResult struct {
	RemoteID  string
	URL       string
	RunID     string
	Status    string
	RunStatus string
}

// RemoteStatus is a polled point-in-time snapshot of a remote agent.
type RemoteStatus struct {
	RemoteID    string
	AgentStatus string
	RunID       string
	RunStatus   string
	URL         string
	Summary     string
	Tokens      int
}

// SteerResult reports how a remote driver accepted an in-flight message.
type SteerResult struct {
	Delivery string
	RunID    string
}

// StreamEvent is one normalized Server-Sent Event emitted by a remote agent
// stream.
type StreamEvent struct {
	ID         string
	Event      string
	Status     string
	Text       string
	ToolName   string
	ToolStatus string
	ToolTarget string
	ErrorCode  string
	ErrorMsg   string
}

// AgentDriver is the common interface implemented by every agent runtime.
type AgentDriver interface {
	Name() Name
	Kind() Kind
	Available() bool
}

// LocalDriver builds CLI invocations for a multiplexer backend and locates the
// driver's local JSONL transcript for status tailing.
type LocalDriver interface {
	AgentDriver
	SpawnCommand(spec SpawnSpec) []string
	ResumeCommand(spec ResumeSpec) []string
	FindTranscript(sessionID string) (string, bool, error)
}

// RemoteDriver manages agents hosted outside a local multiplexer (such as
// Cursor Cloud Agents via the Cloud Agents API v1).
type RemoteDriver interface {
	AgentDriver
	EnsureReady(ctx context.Context) error
	Spawn(ctx context.Context, spec SpawnSpec) (RemoteSpawnResult, error)
	SendMessage(ctx context.Context, remoteID, text string) (SteerResult, error)
	Status(ctx context.Context, remoteID string) (RemoteStatus, error)
	Stream(ctx context.Context, remoteID, lastEventID string, onEvent func(StreamEvent) error) error
	Stop(ctx context.Context, remoteID string) error
	Resume(ctx context.Context, remoteID string) error
}

var (
	regMu    sync.RWMutex
	registry = map[Name]AgentDriver{}
)

// Register adds or replaces a driver in the global registry.
func Register(d AgentDriver) {
	regMu.Lock()
	defer regMu.Unlock()
	registry[d.Name()] = d
}

// Get returns the registered driver for name.
func Get(name Name) (AgentDriver, bool) {
	regMu.RLock()
	defer regMu.RUnlock()
	d, ok := registry[name]
	return d, ok
}

// All returns the registered drivers in Precedence order, followed by any
// custom-registered drivers.
func All() []AgentDriver {
	regMu.RLock()
	defer regMu.RUnlock()
	seen := make(map[Name]bool, len(registry))
	out := make([]AgentDriver, 0, len(registry))
	for _, name := range Precedence {
		if d, ok := registry[name]; ok {
			out = append(out, d)
			seen[name] = true
		}
	}
	for name, d := range registry {
		if !seen[name] {
			out = append(out, d)
		}
	}
	return out
}

// Available returns every registered driver that currently reports Available().
func Available() []AgentDriver {
	all := All()
	out := make([]AgentDriver, 0, len(all))
	for _, d := range all {
		if d.Available() {
			out = append(out, d)
		}
	}
	return out
}

// Validate checks that name is a registered driver and currently available.
func Validate(name Name) error {
	d, ok := Get(name)
	if !ok {
		return fmt.Errorf("unknown driver %q (available: %s)", name, strings.Join(driverNames(), ", "))
	}
	if !d.Available() {
		return fmt.Errorf("driver %q is not available", name)
	}
	return nil
}

func driverNames() []string {
	out := make([]string, len(Precedence))
	for i, n := range Precedence {
		out[i] = string(n)
	}
	return out
}

// NormalizeGitRemoteURL converts common git remote URL forms (SSH scp-style,
// ssh://, https:// with .git suffix) into an HTTPS repository URL suitable for
// the Cloud Agents API.
func NormalizeGitRemoteURL(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	if strings.HasPrefix(s, "ssh://") {
		s = strings.TrimPrefix(s, "ssh://")
		if _, after, ok := strings.Cut(s, "@"); ok {
			s = after
		}
		s = "https://" + s
	} else if !strings.Contains(s, "://") {
		if hostPart, pathPart, ok := strings.Cut(s, ":"); ok && pathPart != "" {
			if _, host, hasUser := strings.Cut(hostPart, "@"); hasUser {
				hostPart = host
			}
			s = "https://" + hostPart + "/" + strings.TrimPrefix(pathPart, "/")
		}
	}
	return strings.TrimSuffix(s, ".git")
}

// ResolveGitRemoteURL reads the origin remote URL of a local git checkout and
// normalizes it into an HTTPS URL. An error or missing remote returns "".
func ResolveGitRemoteURL(ctx context.Context, dir string) string {
	if dir == "" {
		return ""
	}
	out, err := exec.CommandContext(ctx, "git", "-C", dir, "remote", "get-url", "origin").Output() //nolint:gosec // G204: runs git with fixed subcommand to read origin remote URL
	if err != nil {
		return ""
	}
	return NormalizeGitRemoteURL(string(out))
}

func init() {
	Register(&ClaudeDriver{})
	Register(&CursorAgentDriver{})
	Register(&CursorCloudDriver{})
}
