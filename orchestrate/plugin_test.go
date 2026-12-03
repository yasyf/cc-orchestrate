package orchestrate

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestDualPluginManifestsAndLockstep(t *testing.T) {
	root := filepath.Join("..")

	readJSON := func(rel string) map[string]any {
		t.Helper()
		raw, err := os.ReadFile(filepath.Join(root, rel)) //nolint:gosec // G304: test reads repo-relative plugin manifest files
		if err != nil {
			t.Fatalf("read %s: %v", rel, err)
		}
		var out map[string]any
		if err := json.Unmarshal(raw, &out); err != nil {
			t.Fatalf("parse %s: %v", rel, err)
		}
		return out
	}

	claudeManifest := readJSON("plugins/cc-orchestrate/.claude-plugin/plugin.json")
	cursorManifest := readJSON("plugins/cc-orchestrate/.cursor-plugin/plugin.json")
	cursorMarketplace := readJSON(".cursor-plugin/marketplace.json")
	cursorMCP := readJSON("plugins/cc-orchestrate/mcp.cursor.json")

	// Assert version lockstep across .claude-plugin, .cursor-plugin, and bin/cco.binrun.
	binrunRaw, err := os.ReadFile(filepath.Join(root, "plugins/cc-orchestrate/bin/cco.binrun")) //nolint:gosec // G304: test reads repo-relative binrun descriptor
	if err != nil {
		t.Fatalf("read cco.binrun: %v", err)
	}
	_, binrunJSON, _ := strings.Cut(string(binrunRaw), "\n")
	var descriptor struct {
		Version struct {
			Static string `json:"static"`
		} `json:"version"`
	}
	if err := json.Unmarshal([]byte(binrunJSON), &descriptor); err != nil {
		t.Fatalf("parse cco.binrun: %v", err)
	}
	wantVer := descriptor.Version.Static
	if claudeManifest["version"] != wantVer {
		t.Errorf(".claude-plugin/plugin.json version = %v, want %q", claudeManifest["version"], wantVer)
	}
	if cursorManifest["version"] != wantVer {
		t.Errorf(".cursor-plugin/plugin.json version = %v, want %q", cursorManifest["version"], wantVer)
	}

	// Cursor manifest must share skills/ and point to mcp.cursor.json without Claude-only channel blocks.
	if cursorManifest["skills"] != "./skills/" {
		t.Errorf("cursor manifest skills = %v, want ./skills/", cursorManifest["skills"])
	}
	if cursorManifest["mcpServers"] != "./mcp.cursor.json" {
		t.Errorf("cursor manifest mcpServers = %v, want ./mcp.cursor.json", cursorManifest["mcpServers"])
	}
	if _, hasChannels := cursorManifest["channels"]; hasChannels {
		t.Error("cursor plugin.json must not declare Claude-only channels")
	}

	// Cursor marketplace must point at the shared plugins/cc-orchestrate folder.
	plugins, _ := cursorMarketplace["plugins"].([]any)
	if len(plugins) != 1 {
		t.Fatalf("cursor marketplace plugins len = %d, want 1", len(plugins))
	}
	entry, _ := plugins[0].(map[string]any)
	if entry["source"] != "./plugins/cc-orchestrate" {
		t.Errorf("cursor marketplace source = %v, want ./plugins/cc-orchestrate", entry["source"])
	}

	// mcp.cursor.json must invoke ${CURSOR_PLUGIN_ROOT}/bin/cco mcp-stdio with no headersHelper.
	servers, _ := cursorMCP["mcpServers"].(map[string]any)
	ccoServer, _ := servers["cc-orchestrate"].(map[string]any)
	if ccoServer["command"] != "${CURSOR_PLUGIN_ROOT}/bin/cco" {
		t.Errorf("mcp.cursor.json command = %v, want ${CURSOR_PLUGIN_ROOT}/bin/cco", ccoServer["command"])
	}
	args, _ := ccoServer["args"].([]any)
	if len(args) != 1 || args[0] != "mcp-stdio" {
		t.Errorf("mcp.cursor.json args = %v, want [mcp-stdio]", args)
	}
	if _, hasHelper := ccoServer["headersHelper"]; hasHelper {
		t.Error("mcp.cursor.json must not include Claude-only headersHelper")
	}
}
