# Rendering a Fleet Canvas in Cursor

When visualizing a live `cc-orchestrate` fleet in Cursor (IDE or Cloud), fetch the
pre-joined Canvas snapshot first, then pass the snapshot data inline into a single
`.canvas.tsx` module via `WriteCanvas`.

## Visualize the fleet in a Cursor Canvas

Call `cco fleet status --canvas` (or the `fleet_canvas` MCP tool) to fetch a
pre-joined JSON snapshot with per-driver counts and `open_agent_id` fields, then
render a standalone Canvas via `WriteCanvas` using the template in `canvas.md`.
Each `cursor-cloud` and `cursor-agent` row includes an `open_agent_id` wired to
`useCanvasAction()` (`{ type: "openAgent", agentId }`).

## 1. Fetch the fleet snapshot

Either call the MCP tool `fleet_canvas` (served by `cco mcp-stdio` / `cco mcp`) or run:

```bash
cco fleet status --canvas
```

The JSON payload has schema version `1` and requires no client-side joins:

- `summary`: `total_repos`, `total_workstreams`, `total_sprints`, `total_agents`,
  `active_agents`, `working_agents`, `idle_agents`, `awaiting_agents`,
  `blocked_agents`, `exited_agents`, `total_tokens`, `by_driver`, `by_state`.
- `repos[]`: `id`, `name`, `backend`, `cwd`, `status`, `workstreams`, `active_agents`.
- `agents[]`: `id`, `name`, `driver` (`claude` | `cursor-agent` | `cursor-cloud`),
  `kind` (`local` | `remote`), `backend`, `repo_name`, `workstream_name`, `branch`,
  `worktree`, `sprint_name`, `status`, `state`, `activity`, `tokens`,
  `restart_count`, `updated_at`, `remote_id`, `remote_url`, and `open_agent_id`.

## 2. Wire `openAgent` and `openFile` actions

For `cursor-cloud` agents, `open_agent_id` is the Cloud Agent `bc-...` ID. For
`cursor-agent` agents, `open_agent_id` is the local conversation UUID. Both work
directly with Cursor Canvas's `useCanvasAction()` `openAgent` dispatch:

```tsx
import {
  Badge,
  Button,
  Card,
  CardContent,
  CardHeader,
  CardTitle,
  Stack,
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
  Text,
  useCanvasAction,
  useCanvasState,
  useHostTheme,
} from "cursor/canvas";

// Embed the JSON returned by `cco fleet status --canvas` / `fleet_canvas` inline.
const SNAPSHOT = /* paste fleet_canvas JSON here */ {
  schema_version: 1,
  generated_at: "",
  summary: {
    total_repos: 0,
    total_workstreams: 0,
    total_sprints: 0,
    total_agents: 0,
    active_agents: 0,
    working_agents: 0,
    idle_agents: 0,
    awaiting_agents: 0,
    blocked_agents: 0,
    exited_agents: 0,
    total_tokens: 0,
    by_driver: {} as Record<string, number>,
    by_state: {} as Record<string, number>,
  },
  repos: [] as Array<{
    id: string;
    name: string;
    backend: string;
    cwd: string;
    status: string;
    workstreams: number;
    active_agents: number;
  }>,
  agents: [] as Array<{
    id: string;
    name: string;
    driver: string;
    kind: string;
    backend: string;
    repo_name: string;
    workstream_name: string;
    branch: string;
    worktree: string;
    sprint_name: string;
    status: string;
    state: string;
    activity: string;
    tokens: number;
    open_agent_id?: string;
    remote_url?: string;
  }>,
};

export default function FleetCanvas() {
  const theme = useHostTheme();
  const dispatch = useCanvasAction();
  const [driverFilter, setDriverFilter] = useCanvasState<string>("driverFilter", "all");

  const drivers = ["all", ...Object.keys(SNAPSHOT.summary.by_driver).sort()];
  const visibleAgents =
    driverFilter === "all"
      ? SNAPSHOT.agents
      : SNAPSHOT.agents.filter((a) => a.driver === driverFilter);

  return (
    <Stack gap={16} style={{ padding: 16 }}>
      <Stack direction="row" justify="space-between" align="center">
        <Stack gap={4}>
          <Text size="lg" weight="semibold">Agent Fleet</Text>
          <Text size="xs" style={{ color: theme.text.secondary }}>
            {SNAPSHOT.summary.active_agents} active · {SNAPSHOT.summary.working_agents} working ·{" "}
            {SNAPSHOT.summary.idle_agents} idle · {SNAPSHOT.summary.total_tokens.toLocaleString()} tokens
          </Text>
        </Stack>
        <Stack direction="row" gap={6}>
          {drivers.map((d) => (
            <Button
              key={d}
              variant={driverFilter === d ? "primary" : "secondary"}
              size="sm"
              onClick={() => setDriverFilter(d)}
            >
              {d === "all" ? `All (${SNAPSHOT.summary.total_agents})` : `${d} (${SNAPSHOT.summary.by_driver[d]})`}
            </Button>
          ))}
        </Stack>
      </Stack>

      {visibleAgents.length > 0 && (
        <Card>
          <CardHeader>
            <CardTitle>Agents</CardTitle>
          </CardHeader>
          <CardContent>
            <Table>
              <TableHeader>
                <TableRow>
                  <TableHead>Agent</TableHead>
                  <TableHead>Driver</TableHead>
                  <TableHead>Repo / Branch</TableHead>
                  <TableHead>State</TableHead>
                  <TableHead>Activity</TableHead>
                  <TableHead>Tokens</TableHead>
                  <TableHead>Actions</TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {visibleAgents.map((agent) => (
                  <TableRow key={agent.id}>
                    <TableCell>{agent.name}</TableCell>
                    <TableCell>
                      <Badge variant="outline">{agent.driver}</Badge>
                    </TableCell>
                    <TableCell>
                      {agent.repo_name}
                      {agent.branch ? ` / ${agent.branch}` : ""}
                    </TableCell>
                    <TableCell>{agent.state || agent.status}</TableCell>
                    <TableCell>{agent.activity || "—"}</TableCell>
                    <TableCell>{agent.tokens.toLocaleString()}</TableCell>
                    <TableCell>
                      <Stack direction="row" gap={6}>
                        {agent.open_agent_id && (
                          <Button
                            size="sm"
                            variant="secondary"
                            onClick={() =>
                              dispatch({ type: "openAgent", agentId: agent.open_agent_id! })
                            }
                          >
                            Open Agent
                          </Button>
                        )}
                        {agent.worktree && (
                          <Button
                            size="sm"
                            variant="ghost"
                            onClick={() =>
                              dispatch({ type: "openFile", path: agent.worktree })
                            }
                          >
                            Worktree
                          </Button>
                        )}
                      </Stack>
                    </TableCell>
                  </TableRow>
                ))}
              </TableBody>
            </Table>
          </CardContent>
        </Card>
      )}
    </Stack>
  );
}
```

## Design rules

- Never call `fetch()` inside a canvas — embed the `fleet_canvas` snapshot inline.
- Omit empty sections if a fleet has no agents yet; do not render empty placeholder tables.
- Use `useHostTheme()` tokens only — no hardcoded hex colors, gradients, emojis, or box shadows.
