# Changelog

All notable changes to this project are documented here.
The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Changed

- On cc-interact v0.45.0. A daemon upgrade gets the time cc-interact derives from the daemon's shutdown grace plus its boot allowance, where it used to get a flat 30 s, and holds its turn until the new daemon is Ready. A client older than the newest build already placed no longer installs itself over that build.

### Added

- cc-orchestrate's channel runs on its own toolless server, `channel`, which Claude Code starts as `cco channel --no-tools` from `PATH` with `CLAUDE_PLUGIN_ROOT` emptied, so its config is the same in every version and `/reload-plugins` leaves it running. The tools stay on the `cc-orchestrate` server under their old names, now `cco tools`. The channel server moves itself onto the newest installed cco once that one reports a newer release. A `Stop` hook, `cco channel-check`, notices a channel that stopped in a session inside Orca and types `/mcp reconnect plugin:cc-orchestrate:channel` at its next idle prompt with an empty draft, at most once every 5 minutes. Orchestrator directives now arrive as `<channel source="plugin:cc-orchestrate:channel">` tags. The `cco` binary must be on `PATH`, which the Homebrew cask puts there.

### Fixed

- A `--bg` session on a versioned Claude Code binary is its own window. Claude Code 2.1.335 runs such a session as `~/.local/share/claude/versions/2.1.335` under a `ClaudeCode.app/.../claude --bg-pty-host` process, and cc-interact's `procs.IsClaude` matched only a `claude` base name, so a session's window resolved to its pty host. cc-interact 0.46.1 matches the versioned binary and never a pty host.
- The `channel` MCP server starts the plugin's own `cco`. It ran `cco channel --no-tools` from `PATH`, which resolves to a copy outside the plugin, such as the Homebrew cask, so a plugin update that reached a session before that copy did could name a flag the copy rejected, and the server never started, as the codex plugin's channel did in nine sessions at its 1.16.0 update. The entry now runs `python3` with a launcher that reads Claude Code's `installed_plugins.json` and execs the newest `cc-orchestrate@cc-orchestrate` install's own `bin/cco`, so the binary always ships with the manifest that names its flags, and the entry still names no plugin version, so `/reload-plugins` keeps the server. The channel no longer needs `cco` on `PATH`. A merge that changes `plugins/cc-orchestrate/.claude-plugin/plugin.json` now tags a release, as one changing the binary's sources does, so a manifest fix like this one reaches installs at its merge rather than at the next binary release; the release's own sync commit is now `chore(release): sync cco.binrun + manifest to v…`, which the release planner skips, so the sync tags no second release.

## [0.19.1] - 2026-11-04

### Fixed

- A resumed session's channel reaches its window again: cc-interact 0.40.2 moves the channel onto the session's subject and leaves a live window's pid alone.

## [0.19.0] - 2026-10-28

### Changed

- Any process running as the same user can now connect to the cc-orchestrate
  daemon. The daemon no longer pins drain and broker handoff to the signed
  release build, and it names its build by version instead of hashing the
  executable.
- Builds against daemonkit 0.35.1, cc-interact 0.39.0, and synckit 0.47.0 with Go 1.26.10.

## [0.18.0] - 2026-09-30

### Added

- Linux amd64 release binaries include `libghostty-vt`. Keep `cco supervise`
  running under the workspace's process manager so commands and channels can
  start and upgrade the daemon. Linux trusts processes with the same user ID;
  run it only in private single-user VMs.

### Fixed

- Channel reports close their daemon connection after each call.

## [0.17.1] - 2026-09-15

### Fixed

- **Fix hook failures caused by conflicting binrun versions.** The shim now
  pins binrun v0.6.1 and installs it at `~/.daemonkit/binrun/<tag>/binrun`,
  so plugins pinning different tags no longer replace each other's runner. It
  checks `BINRUN_BIN`, the per-tag runner, then `binrun` on PATH before a
  one-time download verified with SHA-256. The shim no longer reads or writes
  `~/.daemonkit/bin/binrun`. Plugin binary behavior is unchanged.

## [0.17.0] - 2026-08-29

### Changed

- Pin daemonkit v0.23.0, which moves per-daemon state under one owned root.
  The control socket is now
  `~/.daemonkit/a/com.yasyf.cc-orchestrate/daemon.sock` rather than
  `~/com.yasyf.cc-orchestrate/daemon.sock`, and each pty-host serves
  `~/.daemonkit/a/com.yasyf.cco-pty.<nonce-hash>/daemon.sock` in place of its
  former top-level directory. Nothing reads the old locations and nothing
  migrates them: run `cco stop` before upgrading, then delete
  `~/com.yasyf.cc-orchestrate` and any leftover `~/com.yasyf.cco-pty.*` by
  hand, because a running incarnation recreates its own. The database, logs,
  and every other application path stay in `~/.cc-orchestrate-v1`.
- The new root is a single letter because the pty-host cannot afford more. A
  pty socket is the longest path either daemon builds — home, root, the
  `com.yasyf.cco-pty.` prefix, 64 bits of spawn nonce, and `daemon.sock` — and
  darwin's `sun_path` fits 103 bytes. Under a 39-byte home that path measures
  99 bytes; spelling the root out as `agents` costs five more and overruns the
  limit. `TestPTYSocketFitsSunPath` pins the budget.

## [0.16.1] - 2026-08-16

### Fixed

- `cco stop` left its LaunchAgent installed, so the surviving plist relaunched
  the daemon it had just been told to stop — the product could not remove its
  own agent. cc-interact's `Launcher.Stop` reused the Program-bearing identity
  `EnsureCurrent` converges on, so daemonkit's absence proof resolved
  `~/.daemonkit/bin/cco`, a copy only `Ensure` ever places. On a machine that
  never ensured this era the resolve failed with `resolve program … no such
  file or directory` and `Stop` returned before it reached the removal. Pin
  cc-interact v0.32.1, which stops through a `daemonkit.Daemon` that states no
  `Program` — daemonkit's own contract for the verb, rendering no LaunchAgent
  and placing nothing.

### Changed

- Pin daemonkit v0.21.4, which cc-interact v0.32.1 requires. v0.21.2 splits
  Stop's observation off launchd state and holds its inventory gate vacuously
  for an unstated `Program`.
- Build with `toolchain go1.26.6`. Five standard-library advisories land in
  code this module actually calls — `http.Server.Serve` and `asn1.Unmarshal`
  reached through the pty-host's `daemonkit.Serve`, `http.Client.Do` and
  `url.URL.Parse` under the CLI's command tree — and all five are fixed in
  go1.26.6. The `go` directive stays at 1.26.5, so consumers are not forced up.

## [0.16.0] - 2026-08-03

### Changed

- Pin daemonkit v0.21.2, cc-interact v0.32.0, reposync v0.28.0, and synckit
  v0.37.0. daemonkit's cut collapses ten packages into one `Daemon` value that
  the launcher and the daemon both read, so the five-field role and trust model
  in `orchestrate/runtime.go` becomes a single declaration: the two signed
  lifecycle roles fold into `Trust.Control`, the unprotected business role into
  the same-EUID floor, and receipt and readiness roles have no successor. Trust
  is verified in-process against the peer's kernel-held code identity, so the
  binary no longer re-execs itself as a verifier child.
- The pty-host is a daemonkit `Serve` product. Each incarnation declares one
  daemon keyed by 64 bits of its spawn nonce and hosts its child through
  `daemonkit.NewGate`, which holds the child parked before its first
  instruction while the record is written, then adopts it into the serve
  scope. That replaces the hand-rolled generation store, reaper, worker pool,
  process manager, publication slot, and recovery-receipt dance. The screen
  capture and key injection protocol is unchanged.
- Daemon endpoints move to daemonkit's label-derived paths. The control socket
  is now `~/com.yasyf.cc-orchestrate/daemon.sock` rather than
  `~/.cc-orchestrate-v1/daemon.sock`, and each pty-host serves
  `~/com.yasyf.cco-pty.<nonce-hash>/daemon.sock` in place of the former
  per-incarnation socket under the state directory; a pty-host removes its own
  directory when it exits. The database, logs, and every other application path
  stay in `~/.cc-orchestrate-v1`.
- Every Go CI job runs on macOS. daemonkit reaches straight for the darwin
  seams and ships no non-darwin stubs, so the module does not compile on Linux.

### Removed

- Linux release builds. daemonkit v0.21 compiles only on macOS, so the release
  publishes darwin arm64 and amd64 archives alone; the binrun descriptor drops
  its two linux platforms with them.
- `ptySocketPath` and `ptyProcessStorePath`. A pty-host derives its socket,
  owner record, and state directory from the spawn nonce alone, so the hidden
  `pty-host` command no longer carries a socket or process-store path.

## [0.15.3] - 2026-07-27

### Changed

- Pin daemonkit v0.20.9. The real home directory resolves through the passwd
  database, so helper installs survive Homebrew postinstall's sandboxed temp
  `HOME`; a launchctl exit 5 is no longer retried as transient; and
  recovery-mode reconcile clears installs that wedged themselves.

## [0.15.2] - 2026-07-25

### Changed

- Pin daemonkit v0.20.6. Daemon-context subprocesses now resolve
  user-installed CLIs (`claude` among them) from the daemon's inherited
  `PATH`, a service booted out reads as drift instead of hard-failing
  controller recovery, and durable untrack moved off the child settlement
  path so store latency can no longer terminalize a worker claim.

## [0.15.1] - 2026-07-24

### Changed

- The launchd agent registers at daemonkit's version-stable program path
  (`~/.daemonkit/bin/cco`); daemonkit v0.20.1 heals stored registrations
  stranded by Homebrew upgrades.

## [0.14.2] - 2026-07-24

### Changed

- Pin cc-interact v0.30.1, daemonkit v0.19.1, reposync v0.27.3, and synckit
  v0.35.2 to the fleet's final runtime substrate.

## [0.14.1] - 2026-07-24

### Fixed

- **The release publishes again.** The pinned tap release workflow predated
  the publish-guard relaxation and rejected the tap's packaged product
  helpers; v0.14.0's release never published. No runtime change from 0.14.0.

## [0.14.0] - 2026-07-24

### Changed
- Adopt daemonkit v0.18.0, with cc-interact v0.29.0, reposync v0.27.0, and
  synckit v0.35.0. The pty-host process store now archives a drifted store aside
  instead of failing closed, so a session's store surviving the daemonkit upgrade
  cannot wedge its respawns.

### Fixed
- Dispatch `trust.RunVerifierChild` at the top of `main`. The signed lifecycle
  and stop-control roles added in 0.12.0 need the daemon executable to answer
  daemonkit's verifier-child probe; without the dispatch the runtime rejected its
  own launcher's lifecycle and stop-control sessions as untrusted, and daemonkit
  v0.18.0's serve-time self-probe refuses to start the daemon outright
  (`daemon.ErrTrustVerifierProbe`) rather than failing silently.

## [0.13.0] - 2026-07-24

### Changed
- Pin daemonkit v0.17.4 so runtime drain settles admitted requests and terminal
  transport acknowledgements before socket teardown.

## [0.12.0] - 2026-07-24

### Changed
- Resolve each pty-host request from its exact daemonkit admission publication,
  and pin daemonkit v0.17.2 plus cc-interact v0.28.0.

### Added
- Immediate child-exit liveness: a pty-hosted child's exit is now reported to the
  daemon by the wrapper as its last act, after its own socket teardown (the
  socket-only `cco.agent.childExited` op, off the parent XRPC/MCP surfaces), so
  the supervisor resumes the agent's session at once instead of waiting out the
  ~2-minute transcript-staleness (or membership) latency. The report carries the
  session id plus a per-(re)spawn nonce identifying the reporting incarnation,
  resumes the SAME session, and tears the surviving wrapper terminal down first;
  it is a no-op for an already-terminal agent, for a stale report whose nonce
  no longer matches the row (a delayed duplicate arriving after a concurrent
  kill+respawn), and for any report carrying an empty nonce (a migrated pre-nonce
  row reads an empty nonce until its next respawn, so the upgrade window is
  explicitly a no-op rather than a match), so a healthy fresh incarnation is never
  killed by its predecessor's report. A respawn persists its new terminal handle
  and nonce in one atomic statement, so no torn write can pair a fresh terminal
  with a stale nonce. The pty-host control socket is now derived per incarnation
  from the session id plus 64 bits of the spawn nonce's SHA-256 — a nonce-less
  legacy wrapper keeps the old session-derived path — so a kill-driven respawn's
  replacement binds its own socket, out of reach of the signaled old wrapper's
  deferred cleanup. A spawn's post-insert steps (hierarchy re-check, spawned
  event, tailer start) run under the agent's lock, so a fast child exit whose
  report lands right after the insert serializes behind the spawn instead of
  respawning first and having its replacement's tailer cancelled by the spawn's
  stale continuation; screen capture re-reads the agent row under the same lock,
  so a capture racing a respawn dials the current incarnation's socket, never the
  old one's. The report only fires on a natural child exit — a signal-driven
  teardown skips it — and is best-effort: a daemon that is down at exit time is
  tolerated, with the existing membership/prober/staleness fallbacks covering that
  window unchanged.
- `child.launcher` config key: a JSON string-array argv prefix (e.g.
  `cco config set child.launcher '["my-launcher","wrap","--"]'`) that wraps every
  child agent's launch — spawn and resume alike — in front of the whole claude
  invocation, nested inside the pty-host and under the env scrub. Under the
  pty-host the launcher head and the claude token both resolve at spawn time, so
  a bare `claude` still skips the superset wrapper shim behind a prefix. Unset or
  empty runs children bare, byte-for-byte as before; a malformed value (anything
  but a JSON array of non-empty strings) fails the spawn loudly. The launcher
  MUST exec into the claude invocation it is handed (replace itself, the way
  `cc-runtime wrap` does), never fork claude and exit: under a pty-host the
  child-exit liveness report fires when the host's direct child — the launcher —
  exits, so a fork-and-exit launcher makes a live session report as dead and get
  killed and respawned mid-flight. The violation is not detectable at runtime, so
  the exec contract is a hard requirement on any custom launcher.
- Channel delivery: spawned agents receive orchestrator messages as
  `<channel source="cc-orchestrate">` tags pushed by the plugin-loaded `cco channel`
  MCP server, with the watch Monitor as the fallback until the agent's first
  channel ack.
- Hidden `cco setup-channels` (`--check`/`--apply`/`--decline`): one-time approval
  that adds the plugin to Claude's managed channel allowlist via a macOS admin prompt.
- The Claude Code plugin manifest now ships the channel MCP server (`mcpServers` +
  `channels` entries), so children load the channel from the installed plugin.

### Changed
- Channel setup now comes from cc-interact v0.10.0: the local `channelsetup`
  package and hand-rolled `setup-channels` command are deleted in favor of
  `channelsetup.Plugin` + `cmd.SetupChannelsCmd`, and the channel instructions
  and spawn brief's receive protocol render through
  `channel.Instructions`/`channel.ReceiveProtocol`. Behavior is unchanged except
  the channel-instructions closer now carries the standard "never speaks
  unsolicited" sentence.
- `agent send-message` always appends to the event log; the reply is `{seq}` — the
  `transport` field is gone from the CLI output, the MCP tool, and the XRPC
  `cco.agent.sendMessage` result.
- Spawned children run with the full user environment: `--mcp-config` and
  `--strict-mcp-config` are dropped, and children opt into the channel via the
  `--channels` flag (the settings `channels` key does not feed the session
  channel gate).

### Removed
- The native terminal-typing send path; backend `SendText` now serves only the
  startup prober.
- The `orchestrate.inbound` transcript-audit event.

### Fixed
- One agent row per session id, enforced structurally: a partial unique index on
  `agents.session_id` (session-less rows exempt) plus an up-front duplicate-session
  check on restore bundles. Previously a hand-edited or corrupt bundle could
  restore two rows sharing one session id, making the child-exit report's
  session-id lookup nondeterministic — a valid report could resolve the wrong row,
  fail its nonce check, and silently degrade immediate liveness to the
  membership/staleness fallbacks. A duplicate-session bundle is now rejected
  whole, before anything is restored.
- A rebuilt dev binary now evicts a stale running daemon: unstamped builds report
  `9999.<binary-mtime>.0-dev`, which wins cc-interact's newest-wins eviction
  (previously `0.2.0-dev` lost to any installed release, so the old daemon kept
  serving old code until a manual `cco stop`).

## [0.3.0] - 2026-07-17

### Added
- XRPC-style HTTP API: every op is callable as `GET`/`POST /xrpc/cco.<noun>.<verb>`,
  with a self-describing catalog at `/xrpc/cco.server.describe` (JSON schemas per
  method, ready for client type generation) and typed error envelopes mapped to
  HTTP statuses. Documented in `docs/xrpc.md`.
- Fleet event stream: `GET /events?session=fleet` mirrors every lifecycle change
  as compact typed frames (`fleet.agent.spawned`, `fleet.agent.status`, …) with
  gap-free `Last-Event-ID` resume; `cco.fleet.status` returns the whole tree plus
  the resume cursor in one call.
- `--json` on every data command, printing the daemon's reply verbatim.
- New verbs: `config set` / `unset` / `list`; `repo`/`workstream`/`sprint show`;
  `sprint kill`; `agent respawn [--dead]` to revive exited agents into their old
  sessions; `agent capture` for on-demand terminal screenshots as text;
  `fleet status [--watch]` and `fleet watch`; `--status` filters on the list verbs.
- MCP tools generated from the method registry — `agent_capture`, `agent_respawn`,
  `sprint_kill`, `fleet_status`, `fleet_serialize`, `fleet_restore`, and
  `config_set` join the set, and the tool list can no longer drift from the ops.
- `projects` command group (`list`, `create`, `activate`) for managing backend
  workspaces, and `backends select` to pin the default placement backend.
- `agent` command group (`spawn`, `list`, `send-message`, `status`, `watch`,
  `kill`) for spawning and controlling child Claude Code agents, with status
  derived from each agent's transcript.
- Backend drivers for herd, superset, cmux, zellij, and tmux, resolved in that
  precedence order.
- `mcp` parent-facing control server exposing the orchestration ops as MCP tools.

### Changed
- One method registry now drives the socket ops, the HTTP routes, the MCP tool
  list, and the CLI; daemon op strings are the `cco.<noun>.<verb>` method names.
- `agent status` is now `agent show` (MCP: `agent_show`); `status` remains a CLI
  alias.
- Rewritten from Python to a single pure-Go CLI built on the
  [cc-interact](https://github.com/yasyf/cc-interact) framework. Distribution
  moves from PyPI wheels to prebuilt binaries and a Homebrew tap.
- `backends` now lists every backend in precedence order with its install status
  and the effective default.

## [0.1.0] - 2026-06-12

### Added
- Initial scaffolding.
- `cc-orchestrate backends` command reporting which backends (cmux, superset)
  are installed.

[0.17.1]: https://github.com/yasyf/cc-orchestrate/compare/v0.17.0...v0.17.1
[0.17.0]: https://github.com/yasyf/cc-orchestrate/compare/v0.16.1...v0.17.0
[0.16.1]: https://github.com/yasyf/cc-orchestrate/compare/v0.16.0...v0.16.1
[0.16.0]: https://github.com/yasyf/cc-orchestrate/compare/v0.15.3...v0.16.0
[0.15.3]: https://github.com/yasyf/cc-orchestrate/compare/v0.15.2...v0.15.3
[0.12.0]: https://github.com/yasyf/cc-orchestrate/compare/v0.11.0...v0.12.0
[0.3.0]: https://github.com/yasyf/cc-orchestrate/compare/v0.1.0...v0.3.0
[0.1.0]: https://github.com/yasyf/cc-orchestrate/releases/tag/v0.1.0
