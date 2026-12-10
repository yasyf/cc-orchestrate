package driver

import (
	"fmt"
	"os"
	"path/filepath"
	"time"
)

// ClaudeDriver launches and resumes local Claude Code sessions through ccp
// (when installed) or bare claude, reading transcripts from Claude's projects
// directory.
type ClaudeDriver struct{}

// Name returns Claude.
func (d *ClaudeDriver) Name() Name { return Claude }

// Kind returns KindLocal.
func (d *ClaudeDriver) Kind() Kind { return KindLocal }

// Available reports whether ccp or claude is on PATH.
func (d *ClaudeDriver) Available() bool {
	if _, err := lookupPath("ccp"); err == nil {
		return true
	}
	_, err := lookupPath("claude")
	return err == nil
}

// SpawnCommand builds the full Claude Code launch argv.
func (d *ClaudeDriver) SpawnCommand(spec SpawnSpec) []string {
	argv := append(claudeInvocation(),
		"--session-id", spec.SessionID,
		"--channels", spec.ChannelID,
		"--settings", spec.SettingsJSON,
		"--append-system-prompt", spec.SystemBrief,
	)
	if spec.Model != "" {
		argv = append(argv, "--model", spec.Model)
	}
	if spec.Prompt != "" {
		argv = append(argv, spec.Prompt)
	}
	return argv
}

// ResumeCommand builds the full Claude Code session-resume argv.
func (d *ClaudeDriver) ResumeCommand(spec ResumeSpec) []string {
	argv := append(claudeInvocation(),
		"--resume", spec.SessionID,
		"--channels", spec.ChannelID,
		"--settings", spec.SettingsJSON,
		"--append-system-prompt", spec.SystemBrief,
	)
	if spec.Model != "" {
		argv = append(argv, "--model", spec.Model)
	}
	return argv
}

// FindTranscript locates a Claude Code session JSONL transcript under
// $CLAUDE_CONFIG_DIR/projects/<slug>/<sessionID>.jsonl (or ~/.claude/projects).
func (d *ClaudeDriver) FindTranscript(sessionID string) (string, bool, error) {
	dir, err := claudeProjectsDir()
	if err != nil {
		return "", false, err
	}
	matches, err := filepath.Glob(filepath.Join(dir, "*", sessionID+".jsonl"))
	if err != nil {
		return "", false, fmt.Errorf("glob claude transcript for %s: %w", sessionID, err)
	}
	return newestFile(matches)
}

func claudeInvocation() []string {
	if ccp, err := lookupPath("ccp"); err == nil {
		return []string{ccp, "run", "--permission-mode", "bypassPermissions"}
	}
	return []string{"claude", "--permission-mode", "bypassPermissions"}
}

func claudeProjectsDir() (string, error) {
	if base := os.Getenv("CLAUDE_CONFIG_DIR"); base != "" {
		return filepath.Join(base, "projects"), nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", fmt.Errorf("resolve home directory: %w", err)
	}
	return filepath.Join(home, ".claude", "projects"), nil
}

func newestFile(matches []string) (string, bool, error) {
	if len(matches) == 0 {
		return "", false, nil
	}
	newest, newestMod := "", time.Time{}
	for _, m := range matches {
		info, err := os.Stat(m)
		if err != nil {
			continue
		}
		if mod := info.ModTime(); mod.After(newestMod) {
			newest, newestMod = m, mod
		}
	}
	return newest, newest != "", nil
}
