package orchestrate

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/yasyf/cc-interact/daemon"

	"github.com/yasyf/cc-orchestrate/driver"
)

const (
	configDriver       = "driver"
	agentMetaKeyPrefix = "agent.meta."
)

// agentDriverMeta persists optional per-agent runtime metadata in the existing
// config table (under agent.meta.<agent_id>) so exact v1 SQLite stores remain
// schema-compatible without migrations.
type agentDriverMeta struct {
	Driver    driver.Name `json:"driver,omitempty"`
	Model     string      `json:"model,omitempty"`
	RemoteID  string      `json:"remote_id,omitempty"`
	RemoteURL string      `json:"remote_url,omitempty"`
}

func (m agentDriverMeta) effectiveDriver() driver.Name {
	if m.Driver != "" {
		return m.Driver
	}
	return driver.Claude
}

func (m agentDriverMeta) isEmpty() bool {
	return m.Driver == "" && m.Model == "" && m.RemoteID == "" && m.RemoteURL == ""
}

func agentMetaKey(agentID string) string { return agentMetaKeyPrefix + agentID }

func getAgentMeta(ctx context.Context, db *sql.DB, agentID string) (agentDriverMeta, error) {
	raw, found, err := getConfig(ctx, db, agentMetaKey(agentID))
	if err != nil || !found || raw == "" {
		return agentDriverMeta{}, err
	}
	var meta agentDriverMeta
	if err := json.Unmarshal([]byte(raw), &meta); err != nil {
		return agentDriverMeta{}, fmt.Errorf("decode agent driver metadata for %s: %w", agentID, err)
	}
	return meta, nil
}

func setAgentMeta(ctx context.Context, db *sql.DB, agentID string, meta agentDriverMeta) error {
	if meta.isEmpty() {
		return nil
	}
	raw, err := json.Marshal(meta)
	if err != nil {
		return fmt.Errorf("encode agent driver metadata for %s: %w", agentID, err)
	}
	return setConfig(ctx, db, agentMetaKey(agentID), string(raw))
}

func listAgentMeta(ctx context.Context, db *sql.DB) (map[string]agentDriverMeta, error) {
	rows, err := db.QueryContext(ctx,
		`SELECT key, value FROM config WHERE key LIKE ?`, agentMetaKeyPrefix+"%")
	if err != nil {
		return nil, fmt.Errorf("list agent driver metadata: %w", err)
	}
	defer func() { _ = rows.Close() }()
	out := map[string]agentDriverMeta{}
	for rows.Next() {
		var key, val string
		if err := rows.Scan(&key, &val); err != nil {
			return nil, fmt.Errorf("scan agent driver metadata: %w", err)
		}
		var meta agentDriverMeta
		if err := json.Unmarshal([]byte(val), &meta); err != nil {
			continue
		}
		out[strings.TrimPrefix(key, agentMetaKeyPrefix)] = meta
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate agent driver metadata: %w", err)
	}
	return out, nil
}

// resolveDriver picks the agent driver for a spawn: explicit request driver,
// else the persisted config "driver" key, else driver.Claude (default).
func resolveDriver(ctx context.Context, db *sql.DB, explicit string) (driver.AgentDriver, driver.Name, error) {
	name := driver.Name(strings.TrimSpace(explicit))
	if name == "" {
		val, found, err := getConfig(ctx, db, configDriver)
		if err != nil {
			return nil, "", err
		}
		if found && strings.TrimSpace(val) != "" {
			name = driver.Name(strings.TrimSpace(val))
		}
	}
	if name == "" {
		name = driver.Claude
	}
	d, ok := driver.Get(name)
	if !ok {
		return nil, "", opErr(codeUnsupported, fmt.Errorf("unknown driver: %s", name))
	}
	return d, name, nil
}

// readSelectedDriver reads the persisted default driver directly from the SQLite
// store without booting the daemon (mirroring selectedBackend).
func readSelectedDriver() (driver.Name, error) {
	dbPath := appPaths().DBPath()
	if _, err := os.Stat(dbPath); err != nil {
		if os.IsNotExist(err) {
			return "", nil
		}
		return "", fmt.Errorf("stat state db: %w", err)
	}
	db, err := sql.Open("sqlite", dbPath+"?mode=ro&_pragma=busy_timeout(5000)")
	if err != nil {
		return "", fmt.Errorf("open state db: %w", err)
	}
	defer func() { _ = db.Close() }()
	var value string
	switch err := db.QueryRow(`SELECT value FROM config WHERE key = ?`, configDriver).Scan(&value); {
	case errors.Is(err, sql.ErrNoRows):
		return "", nil
	case err != nil:
		return "", fmt.Errorf("read selected driver: %w", err)
	}
	return driver.Name(value), nil
}

type driverRow struct {
	name      driver.Name
	kind      driver.Kind
	available bool
	isDefault bool
}

func driverRows() ([]driverRow, error) {
	selected, err := readSelectedDriver()
	if err != nil {
		return nil, err
	}
	effective := selected
	if effective == "" {
		effective = driver.Claude
	}
	all := driver.All()
	rows := make([]driverRow, 0, len(all))
	for _, d := range all {
		rows = append(rows, driverRow{
			name:      d.Name(),
			kind:      d.Kind(),
			available: d.Available(),
			isDefault: d.Name() == effective,
		})
	}
	return rows, nil
}

func driversTable() (string, error) {
	rows, err := driverRows()
	if err != nil {
		return "", err
	}
	out := make([][]string, len(rows))
	for i, r := range rows {
		out[i] = []string{string(r.name), string(r.kind), installedLabel(r.available), defaultMarker(r.isDefault)}
	}
	return renderTable([]string{"DRIVER", "KIND", "AVAILABLE", "DEFAULT"}, out), nil
}

// driversCmd is the `drivers` group: list available agent drivers and select
// the persisted default driver.
func driversCmd() *cobra.Command {
	c := &cobra.Command{
		Use:   "drivers",
		Short: "Inspect and select agent runtime drivers (claude, cursor-agent, cursor-cloud)",
	}

	list := &cobra.Command{
		Use:   "list",
		Short: "List agent runtime drivers, their kind, availability, and the default",
		Args:  cobra.NoArgs,
		RunE: func(c *cobra.Command, _ []string) error {
			rows, err := driverRows()
			if err != nil {
				return err
			}
			if jsonOutput(c) {
				out := make([]map[string]any, len(rows))
				for i, r := range rows {
					out[i] = map[string]any{
						"driver":    string(r.name),
						"kind":      string(r.kind),
						"available": r.available,
						"default":   r.isDefault,
					}
				}
				raw, err := json.Marshal(out)
				if err != nil {
					return err
				}
				return writeJSONLine(c.OutOrStdout(), raw)
			}
			table, err := driversTable()
			if err != nil {
				return err
			}
			_, err = fmt.Fprint(c.OutOrStdout(), table)
			return err
		},
	}

	sel := &cobra.Command{
		Use:   "select <driver>",
		Short: "Persist the default agent runtime driver",
		Args:  cobra.ExactArgs(1),
		RunE: func(c *cobra.Command, args []string) error {
			name := driver.Name(args[0])
			if err := driver.Validate(name); err != nil {
				return fmt.Errorf("%w; run `cco drivers list`", err)
			}
			return runRender(c, mConfigSet, map[string]string{"key": configDriver, "value": string(name)},
				func(w io.Writer, res configSetResult) error {
					_, err := fmt.Fprintf(w, "default driver set to %s\n", res.Value)
					return err
				})
		},
	}

	c.AddCommand(list, sel)
	return c
}

// mapCloudState translates Cursor Cloud Agents API v1 agent/run statuses into
// cc-orchestrate's coarse State enum.
func mapCloudState(agentStatus, runStatus string) State {
	switch strings.ToUpper(runStatus) {
	case "CREATING", "RUNNING", "WAITING_FOR_BACKGROUND_WORK":
		return StateWorking
	case "FINISHED", "CANCELLED", "ERROR", "EXPIRED":
		return StateIdle
	}
	switch strings.ToUpper(agentStatus) {
	case "ACTIVE":
		return StateWorking
	case "IDLE", "ARCHIVED":
		return StateIdle
	default:
		return StateUnknown
	}
}

// cloudPollInterval is the fallback poll cadence for remote Cloud Agents when
// SSE streaming reconnects or falls back to polling. Replaceable in tests.
var cloudPollInterval = 5 * time.Second

// runCloudMonitor watches a Cursor Cloud Agent's live SSE stream and falls back
// to polling GET /v1/agents/{id} when the stream disconnects. It emits Status
// updates into the orchestrator's normal status/event/fleet pipeline and
// soft-exits the agent when the Cloud Agent is archived.
func runCloudMonitor(ctx context.Context, db *sql.DB, appendFn daemon.AppendFunc, ag agentRow, meta agentDriverMeta, remote driver.RemoteDriver, pollEvery time.Duration, onStatus func(Status, bool) error) error {
	if pollEvery <= 0 {
		pollEvery = cloudPollInterval
	}
	var (
		lastEventID string
		cur         = Status{State: ag.State, Tokens: ag.Tokens}
		lastEmitted = cur
	)
	emitIfChanged := func(next Status) error {
		if next == lastEmitted {
			return nil
		}
		if err := onStatus(next, true); err != nil {
			return err
		}
		lastEmitted = next
		return nil
	}

	for {
		if ctx.Err() != nil {
			return nil
		}
		err := remote.Stream(ctx, meta.RemoteID, lastEventID, func(ev driver.StreamEvent) error {
			if ev.ID != "" {
				lastEventID = ev.ID
			}
			switch ev.Event {
			case "status", "result":
				if ev.Status != "" {
					cur.State = mapCloudState("", ev.Status)
				}
				if ev.Text != "" {
					cur.LastText = ev.Text
				}
				return emitIfChanged(cur)
			case "tool_call":
				cur.State = StateWorking
				if ev.ToolName != "" {
					cur.Tool = ev.ToolName
				}
				if ev.ToolTarget != "" {
					cur.Target = ev.ToolTarget
				}
				return emitIfChanged(cur)
			case "assistant":
				if ev.Text != "" {
					cur.LastText = ev.Text
				}
				return emitIfChanged(cur)
			case "done":
				return nil
			}
			return nil
		})
		if ctx.Err() != nil {
			return nil
		}
		if errors.Is(err, driver.ErrAgentArchived) {
			return archiveCloudAgentRow(ctx, db, appendFn, ag.ID)
		}
		if errors.Is(err, driver.ErrStreamExpired) {
			lastEventID = ""
		}

		// Poll durable status + token usage between stream attempts.
		st, serr := remote.Status(ctx, meta.RemoteID)
		if serr == nil {
			if strings.EqualFold(st.AgentStatus, "ARCHIVED") {
				return archiveCloudAgentRow(ctx, db, appendFn, ag.ID)
			}
			cur.State = mapCloudState(st.AgentStatus, st.RunStatus)
			if st.Tokens > cur.Tokens {
				cur.Tokens = st.Tokens
			}
			if st.Summary != "" {
				cur.LastText = st.Summary
			}
			if err := emitIfChanged(cur); err != nil {
				return err
			}
		} else if err != nil {
			log.Printf("cc-orchestrate: cloud monitor for %s (remote %s): stream=%v status=%v", ag.ID, meta.RemoteID, err, serr)
		}

		timer := time.NewTimer(pollEvery)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-timer.C:
		}
	}
}

func archiveCloudAgentRow(ctx context.Context, db *sql.DB, appendFn daemon.AppendFunc, agentID string) error {
	mu := agentLock(agentID)
	mu.Lock()
	defer mu.Unlock()
	cur, err := getAgent(ctx, db, agentID)
	if err != nil || cur.Status != StatusActive {
		return err
	}
	if err := softExitAgent(ctx, db, appendFn, cur); err != nil {
		return err
	}
	fleetLog.emit(ctx, exitedFrame(cur.ID, reasonExited))
	return nil
}

// isRemoteAgentRow reports whether an agent row belongs to a remote driver
// (i.e. not hosted inside a workstream's local multiplexer backend).
func isRemoteAgentRow(ag agentRow) bool {
	d, ok := driver.Get(driver.Name(ag.Backend))
	return ok && d.Kind() == driver.KindRemote
}
