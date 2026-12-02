package driver

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strings"
	"time"
)

// Cursor Cloud Agents API v1 environment variables and defaults.
const (
	CursorAPIKeyEnv        = "CURSOR_API_KEY"
	CursorAPIBaseURLEnv    = "CURSOR_API_BASE_URL"
	DefaultCursorAPIBase   = "https://api.cursor.com"
	defaultCloudTimeout    = 30 * time.Second
	maxCloudErrorBodyBytes = 4096
)

// APIError is a non-2xx error returned by the Cursor Cloud Agents API v1.
type APIError struct {
	StatusCode int
	Code       string
	Message    string
}

// Error formats the HTTP status code and structured API error envelope.
func (e *APIError) Error() string {
	if e.Code != "" && e.Message != "" {
		return fmt.Sprintf("cursor cloud api %d (%s): %s", e.StatusCode, e.Code, e.Message)
	}
	if e.Message != "" {
		return fmt.Sprintf("cursor cloud api %d: %s", e.StatusCode, e.Message)
	}
	return fmt.Sprintf("cursor cloud api %d", e.StatusCode)
}

// CursorCloudDriver manages remote Cursor Cloud Agents via the Cloud Agents
// API v1 (POST /v1/agents, POST /v1/agents/{id}/runs with delivery="steer",
// GET /v1/agents/{id}, GET /v1/agents/{id}/stream, and archive/unarchive).
type CursorCloudDriver struct {
	BaseURL    string
	APIKey     string
	HTTPClient *http.Client
}

// Name returns CursorCloud.
func (d *CursorCloudDriver) Name() Name { return CursorCloud }

// Kind returns KindRemote.
func (d *CursorCloudDriver) Kind() Kind { return KindRemote }

// Available reports whether a Cursor API key is configured.
func (d *CursorCloudDriver) Available() bool { return d.apiKey() != "" }

// EnsureReady verifies that CURSOR_API_KEY is configured before spawning.
func (d *CursorCloudDriver) EnsureReady(context.Context) error {
	if d.apiKey() == "" {
		return fmt.Errorf("%s is not set; export a Cursor Cloud Agents API key to use driver %q", CursorAPIKeyEnv, CursorCloud)
	}
	return nil
}

type cloudPrompt struct {
	Text string `json:"text"`
}

type cloudModel struct {
	ID string `json:"id"`
}

type cloudRepo struct {
	URL         string `json:"url"`
	StartingRef string `json:"startingRef,omitempty"`
}

type cloudCreateRequest struct {
	Prompt       cloudPrompt `json:"prompt"`
	Name         string      `json:"name,omitempty"`
	Model        *cloudModel `json:"model,omitempty"`
	Repos        []cloudRepo `json:"repos,omitempty"`
	AutoCreatePR bool        `json:"autoCreatePR,omitempty"`
}

type cloudAgentRecord struct {
	ID          string `json:"id"`
	Name        string `json:"name"`
	Status      string `json:"status"`
	URL         string `json:"url"`
	LatestRunID string `json:"latestRunId"`
}

type cloudRunRecord struct {
	ID      string `json:"id"`
	AgentID string `json:"agentId"`
	Status  string `json:"status"`
	Summary string `json:"summary"`
}

type cloudCreateResponse struct {
	Agent cloudAgentRecord `json:"agent"`
	Run   cloudRunRecord   `json:"run"`
}

// Spawn creates a Cursor Cloud Agent via POST /v1/agents and starts its
// initial run.
func (d *CursorCloudDriver) Spawn(ctx context.Context, spec SpawnSpec) (RemoteSpawnResult, error) {
	if err := d.EnsureReady(ctx); err != nil {
		return RemoteSpawnResult{}, err
	}
	if strings.TrimSpace(spec.Prompt) == "" {
		return RemoteSpawnResult{}, errors.New("cursor-cloud driver requires a non-empty prompt")
	}
	reqBody := cloudCreateRequest{
		Prompt:       cloudPrompt{Text: spec.Prompt},
		Name:         truncateName(spec.Name, 100),
		AutoCreatePR: spec.AutoCreatePR,
	}
	if spec.Model != "" {
		reqBody.Model = &cloudModel{ID: spec.Model}
	}
	if spec.RepoURL != "" {
		reqBody.Repos = []cloudRepo{{
			URL:         NormalizeGitRemoteURL(spec.RepoURL),
			StartingRef: spec.Ref,
		}}
	}

	var resp cloudCreateResponse
	if err := d.doJSON(ctx, http.MethodPost, "/v1/agents", reqBody, &resp); err != nil {
		return RemoteSpawnResult{}, fmt.Errorf("create cursor cloud agent: %w", err)
	}
	if resp.Agent.ID == "" {
		return RemoteSpawnResult{}, errors.New("create cursor cloud agent: response omitted agent.id")
	}
	return RemoteSpawnResult{
		RemoteID:  resp.Agent.ID,
		URL:       resp.Agent.URL,
		RunID:     resp.Run.ID,
		Status:    resp.Agent.Status,
		RunStatus: resp.Run.Status,
	}, nil
}

// cloudSteerRequest is strictly limited to prompt and delivery because the
// Cloud Agents API v1 rejects any extra top-level fields with 400 validation_error.
type cloudSteerRequest struct {
	Prompt   cloudPrompt `json:"prompt"`
	Delivery string      `json:"delivery"`
}

type cloudSteerResponse struct {
	Delivery string `json:"delivery"`
	RunID    string `json:"runId"`
}

// SendMessage steers an existing Cloud Agent via POST /v1/agents/{id}/runs
// with delivery="steer".
func (d *CursorCloudDriver) SendMessage(ctx context.Context, remoteID, text string) (SteerResult, error) {
	if err := d.EnsureReady(ctx); err != nil {
		return SteerResult{}, err
	}
	if remoteID == "" {
		return SteerResult{}, errors.New("cursor-cloud steer requires a remote agent id")
	}
	if strings.TrimSpace(text) == "" {
		return SteerResult{}, errors.New("cursor-cloud steer requires non-empty text")
	}
	var resp cloudSteerResponse
	path := "/v1/agents/" + url.PathEscape(remoteID) + "/runs"
	body := cloudSteerRequest{Prompt: cloudPrompt{Text: text}, Delivery: "steer"}
	if err := d.doJSON(ctx, http.MethodPost, path, body, &resp); err != nil {
		return SteerResult{}, fmt.Errorf("steer cursor cloud agent %s: %w", remoteID, err)
	}
	return SteerResult{Delivery: resp.Delivery, RunID: resp.RunID}, nil
}

type cloudUsageResponse struct {
	Total *struct {
		InputTokens  int `json:"inputTokens"`
		OutputTokens int `json:"outputTokens"`
		TotalTokens  int `json:"totalTokens"`
	} `json:"total"`
}

// Status reads durable agent metadata via GET /v1/agents/{id} and enriches it
// with the latest run status when latestRunId is present.
func (d *CursorCloudDriver) Status(ctx context.Context, remoteID string) (RemoteStatus, error) {
	if err := d.EnsureReady(ctx); err != nil {
		return RemoteStatus{}, err
	}
	if remoteID == "" {
		return RemoteStatus{}, errors.New("cursor-cloud status requires a remote agent id")
	}
	var ag cloudAgentRecord
	if err := d.doJSON(ctx, http.MethodGet, "/v1/agents/"+url.PathEscape(remoteID), nil, &ag); err != nil {
		return RemoteStatus{}, fmt.Errorf("get cursor cloud agent %s: %w", remoteID, err)
	}
	out := RemoteStatus{
		RemoteID:    ag.ID,
		AgentStatus: ag.Status,
		RunID:       ag.LatestRunID,
		URL:         ag.URL,
	}
	if ag.LatestRunID != "" {
		var run cloudRunRecord
		runPath := "/v1/agents/" + url.PathEscape(remoteID) + "/runs/" + url.PathEscape(ag.LatestRunID)
		if err := d.doJSON(ctx, http.MethodGet, runPath, nil, &run); err == nil {
			out.RunStatus = run.Status
			out.Summary = run.Summary
		}
	}
	var usage cloudUsageResponse
	usagePath := "/v1/agents/" + url.PathEscape(remoteID) + "/usage"
	if err := d.doJSON(ctx, http.MethodGet, usagePath, nil, &usage); err == nil && usage.Total != nil {
		if usage.Total.TotalTokens > 0 {
			out.Tokens = usage.Total.TotalTokens
		} else {
			out.Tokens = usage.Total.InputTokens + usage.Total.OutputTokens
		}
	}
	return out, nil
}

// Stream opens the agent SSE stream (GET /v1/agents/{id}/stream) and delivers
// parsed StreamEvents to onEvent until the stream closes, ctx is cancelled, or
// onEvent returns an error. HTTP 409 returns ErrAgentArchived; HTTP 410 returns
// ErrStreamExpired so callers can reconnect without Last-Event-ID.
func (d *CursorCloudDriver) Stream(ctx context.Context, remoteID, lastEventID string, onEvent func(StreamEvent) error) error {
	if err := d.EnsureReady(ctx); err != nil {
		return err
	}
	if remoteID == "" {
		return errors.New("cursor-cloud stream requires a remote agent id")
	}
	endpoint := d.baseURL() + "/v1/agents/" + url.PathEscape(remoteID) + "/stream"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return fmt.Errorf("build stream request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+d.apiKey())
	req.Header.Set("Accept", "text/event-stream")
	if lastEventID != "" {
		req.Header.Set("Last-Event-ID", lastEventID)
	}

	resp, err := d.streamClient().Do(req) //nolint:gosec // G704: endpoint is the configured Cursor Cloud Agents API base URL
	if err != nil {
		return fmt.Errorf("open cursor cloud stream %s: %w", remoteID, err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode == http.StatusConflict {
		return fmt.Errorf("%w: %w", ErrAgentArchived, parseAPIError(resp.StatusCode, resp.Body))
	}
	if resp.StatusCode == http.StatusGone {
		return fmt.Errorf("%w: %w", ErrStreamExpired, parseAPIError(resp.StatusCode, resp.Body))
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return parseAPIError(resp.StatusCode, resp.Body)
	}

	return readSSE(resp.Body, onEvent)
}

// Stop archives a Cursor Cloud Agent via POST /v1/agents/{id}/archive.
func (d *CursorCloudDriver) Stop(ctx context.Context, remoteID string) error {
	if err := d.EnsureReady(ctx); err != nil {
		return err
	}
	if remoteID == "" {
		return errors.New("cursor-cloud stop requires a remote agent id")
	}
	path := "/v1/agents/" + url.PathEscape(remoteID) + "/archive"
	if err := d.doJSON(ctx, http.MethodPost, path, nil, nil); err != nil {
		return fmt.Errorf("archive cursor cloud agent %s: %w", remoteID, err)
	}
	return nil
}

// Resume unarchives a Cursor Cloud Agent via POST /v1/agents/{id}/unarchive so
// it can accept follow-up runs and steers again.
func (d *CursorCloudDriver) Resume(ctx context.Context, remoteID string) error {
	if err := d.EnsureReady(ctx); err != nil {
		return err
	}
	if remoteID == "" {
		return errors.New("cursor-cloud resume requires a remote agent id")
	}
	path := "/v1/agents/" + url.PathEscape(remoteID) + "/unarchive"
	if err := d.doJSON(ctx, http.MethodPost, path, nil, nil); err != nil {
		return fmt.Errorf("unarchive cursor cloud agent %s: %w", remoteID, err)
	}
	return nil
}

func (d *CursorCloudDriver) apiKey() string {
	if d.APIKey != "" {
		return strings.TrimSpace(d.APIKey)
	}
	return strings.TrimSpace(os.Getenv(CursorAPIKeyEnv))
}

func (d *CursorCloudDriver) baseURL() string {
	raw := strings.TrimSpace(d.BaseURL)
	if raw == "" {
		raw = strings.TrimSpace(os.Getenv(CursorAPIBaseURLEnv))
	}
	if raw == "" {
		raw = DefaultCursorAPIBase
	}
	return strings.TrimRight(raw, "/")
}

func (d *CursorCloudDriver) client() *http.Client {
	if d.HTTPClient != nil {
		return d.HTTPClient
	}
	return &http.Client{Timeout: defaultCloudTimeout}
}

func (d *CursorCloudDriver) streamClient() *http.Client {
	if d.HTTPClient != nil {
		return d.HTTPClient
	}
	return &http.Client{}
}

func (d *CursorCloudDriver) doJSON(ctx context.Context, method, path string, reqBody, dst any) error {
	var bodyReader io.Reader
	if reqBody != nil {
		raw, err := json.Marshal(reqBody)
		if err != nil {
			return fmt.Errorf("encode request: %w", err)
		}
		bodyReader = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, d.baseURL()+path, bodyReader)
	if err != nil {
		return fmt.Errorf("build request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+d.apiKey())
	if reqBody != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := d.client().Do(req) //nolint:gosec // G704: endpoint is the configured Cursor Cloud Agents API base URL
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return parseAPIError(resp.StatusCode, resp.Body)
	}
	if dst == nil {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxCloudErrorBodyBytes))
		return nil
	}
	if err := json.NewDecoder(resp.Body).Decode(dst); err != nil {
		return fmt.Errorf("decode response: %w", err)
	}
	return nil
}

func parseAPIError(statusCode int, body io.Reader) error {
	raw, _ := io.ReadAll(io.LimitReader(body, maxCloudErrorBodyBytes))
	var env struct {
		Error struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if json.Unmarshal(raw, &env) == nil && (env.Error.Code != "" || env.Error.Message != "") {
		return &APIError{StatusCode: statusCode, Code: env.Error.Code, Message: env.Error.Message}
	}
	return &APIError{StatusCode: statusCode, Message: strings.TrimSpace(string(raw))}
}

func readSSE(r io.Reader, onEvent func(StreamEvent) error) error {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)

	var (
		eventID   string
		eventType string
		dataLines []string
	)
	flush := func() error {
		if eventType == "" && len(dataLines) == 0 {
			return nil
		}
		ev := decodeStreamEvent(eventID, eventType, strings.Join(dataLines, "\n"))
		eventID = ""
		eventType = ""
		dataLines = dataLines[:0]
		return onEvent(ev)
	}

	for scanner.Scan() {
		line := strings.TrimRight(scanner.Text(), "\r")
		if line == "" {
			if err := flush(); err != nil {
				return err
			}
			continue
		}
		if strings.HasPrefix(line, ":") {
			continue
		}
		field, value, found := strings.Cut(line, ":")
		if !found {
			continue
		}
		value = strings.TrimPrefix(value, " ")
		switch field {
		case "id":
			eventID = value
		case "event":
			eventType = value
		case "data":
			dataLines = append(dataLines, value)
		}
	}
	if err := scanner.Err(); err != nil {
		return err
	}
	return flush()
}

func decodeStreamEvent(id, eventType, data string) StreamEvent {
	ev := StreamEvent{ID: id, Event: eventType}
	raw := []byte(data)
	switch eventType {
	case "status", "result":
		var payload struct {
			Status string `json:"status"`
			Text   string `json:"text"`
		}
		if json.Unmarshal(raw, &payload) == nil {
			ev.Status = payload.Status
			ev.Text = payload.Text
		}
	case "assistant", "thinking":
		var payload struct {
			Text string `json:"text"`
		}
		if json.Unmarshal(raw, &payload) == nil {
			ev.Text = payload.Text
		}
	case "tool_call":
		var payload struct {
			Name   string                     `json:"name"`
			Status string                     `json:"status"`
			Args   map[string]json.RawMessage `json:"args"`
		}
		if json.Unmarshal(raw, &payload) == nil {
			ev.ToolName = payload.Name
			ev.ToolStatus = payload.Status
			ev.ToolTarget = extractCloudToolTarget(payload.Args)
		}
	case "error":
		var payload struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		}
		if json.Unmarshal(raw, &payload) == nil {
			ev.ErrorCode = payload.Code
			ev.ErrorMsg = payload.Message
		}
	}
	return ev
}

func extractCloudToolTarget(args map[string]json.RawMessage) string {
	if len(args) == 0 {
		return ""
	}
	for _, key := range []string{"command", "path", "file_path", "pattern", "query", "description"} {
		if raw, ok := args[key]; ok {
			if s := unwrapJSONString(raw); s != "" {
				return s
			}
		}
	}
	keys := make([]string, 0, len(args))
	for k := range args {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return unwrapJSONString(args[keys[0]])
}

func unwrapJSONString(raw json.RawMessage) string {
	var s string
	if json.Unmarshal(raw, &s) == nil {
		return s
	}
	return strings.TrimSpace(string(raw))
}

func truncateName(name string, maxRunes int) string {
	runes := []rune(strings.TrimSpace(name))
	if len(runes) <= maxRunes {
		return string(runes)
	}
	return string(runes[:maxRunes])
}
