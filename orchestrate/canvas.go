package orchestrate

import (
	"github.com/yasyf/cc-interact/daemon"

	"github.com/yasyf/cc-orchestrate/driver"
)

// fleetCanvasSchemaVersion identifies the JSON snapshot format emitted by
// `cco fleet status --canvas` and the `cco.fleet.canvas` / `fleet_canvas` op.
const fleetCanvasSchemaVersion = 1

// fleetCanvasRequest takes no arguments — the canvas snapshot covers the whole fleet.
type fleetCanvasRequest struct{}

// fleetCanvasSummary aggregates fleet-wide counts for Canvas KPI cards and
// breakdown charts without forcing the Canvas component to recompute them.
type fleetCanvasSummary struct {
	TotalRepos       int            `json:"total_repos"`
	TotalWorkstreams int            `json:"total_workstreams"`
	TotalSprints     int            `json:"total_sprints"`
	TotalAgents      int            `json:"total_agents"`
	ActiveAgents     int            `json:"active_agents"`
	WorkingAgents    int            `json:"working_agents"`
	IdleAgents       int            `json:"idle_agents"`
	AwaitingAgents   int            `json:"awaiting_agents"`
	BlockedAgents    int            `json:"blocked_agents"`
	ExitedAgents     int            `json:"exited_agents"`
	TotalTokens      int            `json:"total_tokens"`
	ByDriver         map[string]int `json:"by_driver"`
	ByState          map[string]int `json:"by_state"`
}

// fleetCanvasRepo is one repository card entry in the Canvas snapshot.
type fleetCanvasRepo struct {
	ID           string `json:"id"`
	Name         string `json:"name"`
	Backend      string `json:"backend"`
	Cwd          string `json:"cwd"`
	Status       string `json:"status"`
	Workstreams  int    `json:"workstreams"`
	ActiveAgents int    `json:"active_agents"`
}

// fleetCanvasAgent is one pre-joined agent row ready for Cursor Canvas tables
// and `useCanvasAction()` (`openAgent` / `openFile`) buttons.
type fleetCanvasAgent struct {
	ID             string `json:"id"`
	Name           string `json:"name"`
	Driver         string `json:"driver"`
	Kind           string `json:"kind"`
	Backend        string `json:"backend"`
	RepoID         string `json:"repo_id"`
	RepoName       string `json:"repo_name"`
	WorkstreamID   string `json:"workstream_id"`
	WorkstreamName string `json:"workstream_name"`
	Branch         string `json:"branch"`
	Worktree       string `json:"worktree"`
	SprintID       string `json:"sprint_id"`
	SprintName     string `json:"sprint_name"`
	Status         string `json:"status"`
	State          string `json:"state"`
	Activity       string `json:"activity"`
	Tokens         int    `json:"tokens"`
	RestartCount   int    `json:"restart_count"`
	UpdatedAt      string `json:"updated_at"`
	CreatedAt      string `json:"created_at"`
	SessionID      string `json:"session_id"`
	RemoteID       string `json:"remote_id,omitempty"`
	RemoteURL      string `json:"remote_url,omitempty"`
	OpenAgentID    string `json:"open_agent_id,omitempty"`
}

// fleetCanvasSnapshot is the self-contained, pre-joined fleet snapshot designed
// for embedding directly in a Cursor Canvas (`.canvas.tsx`).
type fleetCanvasSnapshot struct {
	SchemaVersion int                `json:"schema_version"`
	GeneratedAt   string             `json:"generated_at"`
	FleetSubject  string             `json:"fleet_subject"`
	Seq           int64              `json:"seq"`
	HTTPPort      int                `json:"http_port"`
	Summary       fleetCanvasSummary `json:"summary"`
	Repos         []fleetCanvasRepo  `json:"repos"`
	Agents        []fleetCanvasAgent `json:"agents"`
}

// handleFleetCanvas answers cco.fleet.canvas by building a pre-joined,
// Canvas-ready snapshot from the live fleet state.
func handleFleetCanvas(hc daemon.HandlerCtx, _ fleetCanvasRequest) (fleetCanvasSnapshot, error) {
	status, err := handleFleetStatus(hc, fleetStatusRequest{})
	if err != nil {
		return fleetCanvasSnapshot{}, err
	}
	return buildFleetCanvasSnapshot(status), nil
}

// buildFleetCanvasSnapshot converts a fleetStatusResult into a self-contained
// fleetCanvasSnapshot with pre-joined hierarchy names, summary aggregates, and
// Cursor `openAgent` IDs.
func buildFleetCanvasSnapshot(res fleetStatusResult) fleetCanvasSnapshot {
	repoByID := make(map[string]repoView, len(res.Repos))
	for _, r := range res.Repos {
		repoByID[r.ID] = r
	}
	wsByID := make(map[string]workstreamView, len(res.Workstreams))
	wsCountByRepo := make(map[string]int, len(res.Repos))
	for _, w := range res.Workstreams {
		wsByID[w.ID] = w
		wsCountByRepo[w.RepoID]++
	}
	spByID := make(map[string]sprintView, len(res.Sprints))
	for _, s := range res.Sprints {
		spByID[s.ID] = s
	}

	summary := fleetCanvasSummary{
		TotalRepos:       len(res.Repos),
		TotalWorkstreams: len(res.Workstreams),
		TotalSprints:     len(res.Sprints),
		TotalAgents:      len(res.Agents),
		ByDriver:         map[string]int{},
		ByState:          map[string]int{},
	}
	activeByRepo := make(map[string]int, len(res.Repos))
	agents := make([]fleetCanvasAgent, 0, len(res.Agents))

	for _, a := range res.Agents {
		drvName := driver.Name(a.Driver)
		if drvName == "" {
			if d, ok := driver.Get(driver.Name(a.Backend)); ok {
				drvName = d.Name()
			} else {
				drvName = driver.Claude
			}
		}
		kind := string(driver.KindLocal)
		if d, ok := driver.Get(drvName); ok {
			kind = string(d.Kind())
		}

		var repoID, repoName, wsID, wsName, branch, worktreePath, spName string
		if sp, ok := spByID[a.SprintID]; ok {
			spName = nameOr(sp.Name, sp.ID)
			wsID = sp.WorkstreamID
			if ws, ok := wsByID[sp.WorkstreamID]; ok {
				wsName = nameOr(ws.Name, ws.ID)
				branch = ws.Branch
				worktreePath = ws.Worktree
				repoID = ws.RepoID
				if repo, ok := repoByID[ws.RepoID]; ok {
					repoName = nameOr(repo.Name, repo.ID)
				}
			}
		}

		openAgentID := ""
		switch drvName {
		case driver.CursorCloud:
			if a.RemoteID != "" {
				openAgentID = a.RemoteID
			} else {
				openAgentID = a.SessionID
			}
		case driver.CursorAgent:
			openAgentID = a.SessionID
		}

		summary.TotalTokens += a.Tokens
		summary.ByDriver[string(drvName)]++
		if a.State != "" {
			summary.ByState[a.State]++
		}
		switch LifecycleStatus(a.Status) {
		case StatusActive:
			summary.ActiveAgents++
			if repoID != "" {
				activeByRepo[repoID]++
			}
			switch State(a.State) {
			case StateWorking:
				summary.WorkingAgents++
			case StateIdle:
				summary.IdleAgents++
			case StateAwaiting:
				summary.AwaitingAgents++
			case StateBlocked, StateStuck:
				summary.BlockedAgents++
			}
		default:
			summary.ExitedAgents++
		}

		agents = append(agents, fleetCanvasAgent{
			ID:             a.ID,
			Name:           agentLabel(a),
			Driver:         string(drvName),
			Kind:           kind,
			Backend:        a.Backend,
			RepoID:         repoID,
			RepoName:       repoName,
			WorkstreamID:   wsID,
			WorkstreamName: wsName,
			Branch:         branch,
			Worktree:       worktreePath,
			SprintID:       a.SprintID,
			SprintName:     spName,
			Status:         a.Status,
			State:          a.State,
			Activity:       a.Activity,
			Tokens:         a.Tokens,
			RestartCount:   a.RestartCount,
			UpdatedAt:      a.UpdatedAt,
			CreatedAt:      a.CreatedAt,
			SessionID:      a.SessionID,
			RemoteID:       a.RemoteID,
			RemoteURL:      a.RemoteURL,
			OpenAgentID:    openAgentID,
		})
	}

	repos := make([]fleetCanvasRepo, 0, len(res.Repos))
	for _, r := range res.Repos {
		repos = append(repos, fleetCanvasRepo{
			ID:           r.ID,
			Name:         nameOr(r.Name, r.ID),
			Backend:      r.Backend,
			Cwd:          r.Cwd,
			Status:       r.Status,
			Workstreams:  wsCountByRepo[r.ID],
			ActiveAgents: activeByRepo[r.ID],
		})
	}

	return fleetCanvasSnapshot{
		SchemaVersion: fleetCanvasSchemaVersion,
		GeneratedAt:   nowStamp(),
		FleetSubject:  res.FleetSubject,
		Seq:           res.Seq,
		HTTPPort:      res.HTTPPort,
		Summary:       summary,
		Repos:         repos,
		Agents:        agents,
	}
}
