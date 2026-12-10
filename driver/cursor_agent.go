package driver

import (
	"fmt"
	"os"
	"path/filepath"
)

// CursorAgentBinEnv overrides the local cursor-agent binary name or path.
const CursorAgentBinEnv = "CURSOR_AGENT_BIN"

// CursorConfigDirEnv overrides Cursor's local config directory (~/.cursor).
const CursorConfigDirEnv = "CURSOR_CONFIG_DIR"

// CursorAgentDriver launches and resumes local cursor-agent CLI sessions inside
// a multiplexer backend and discovers their local JSONL transcripts under
// ~/.cursor/projects/*/agent-transcripts/.
type CursorAgentDriver struct {
	// Bin overrides the executable name when non-empty (tests and custom installs).
	Bin string
}

// Name returns CursorAgent.
func (d *CursorAgentDriver) Name() Name { return CursorAgent }

// Kind returns KindLocal.
func (d *CursorAgentDriver) Kind() Kind { return KindLocal }

// Available reports whether the cursor-agent binary is on PATH.
func (d *CursorAgentDriver) Available() bool {
	_, err := lookupPath(d.binary())
	return err == nil
}

// SpawnCommand builds the cursor-agent launch argv.
func (d *CursorAgentDriver) SpawnCommand(spec SpawnSpec) []string {
	argv := []string{d.binary(), "--always-approve"}
	if spec.Scope != "" {
		argv = append(argv, "--workspace", spec.Scope)
	}
	if spec.Model != "" {
		argv = append(argv, "--model", spec.Model)
	}
	if spec.Prompt != "" {
		argv = append(argv, spec.Prompt)
	}
	return argv
}

// ResumeCommand builds the cursor-agent session-resume argv.
func (d *CursorAgentDriver) ResumeCommand(spec ResumeSpec) []string {
	argv := []string{d.binary(), "--always-approve"}
	if spec.Scope != "" {
		argv = append(argv, "--workspace", spec.Scope)
	}
	if spec.Model != "" {
		argv = append(argv, "--model", spec.Model)
	}
	if spec.SessionID != "" {
		argv = append(argv, "--resume", spec.SessionID)
	}
	return argv
}

// FindTranscript locates a Cursor agent JSONL transcript under
// $CURSOR_CONFIG_DIR/projects/*/agent-transcripts/<sessionID>/<sessionID>.jsonl
// or <sessionID>.jsonl directly under agent-transcripts/.
func (d *CursorAgentDriver) FindTranscript(sessionID string) (string, bool, error) {
	dir, err := cursorProjectsDir()
	if err != nil {
		return "", false, err
	}
	patterns := []string{
		filepath.Join(dir, "*", "agent-transcripts", sessionID, sessionID+".jsonl"),
		filepath.Join(dir, "*", "agent-transcripts", sessionID+".jsonl"),
	}
	var matches []string
	for _, pat := range patterns {
		m, err := filepath.Glob(pat)
		if err != nil {
			return "", false, fmt.Errorf("glob cursor transcript for %s: %w", sessionID, err)
		}
		matches = append(matches, m...)
	}
	return newestFile(matches)
}

func (d *CursorAgentDriver) binary() string {
	if d.Bin != "" {
		return d.Bin
	}
	if env := os.Getenv(CursorAgentBinEnv); env != "" {
		return env
	}
	return "cursor-agent"
}

func cursorProjectsDir() (string, error) {
	if base := os.Getenv(CursorConfigDirEnv); base != "" {
		return filepath.Join(base, "projects"), nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", fmt.Errorf("resolve home directory: %w", err)
	}
	return filepath.Join(home, ".cursor", "projects"), nil
}
