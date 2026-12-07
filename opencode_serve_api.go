//go:build opencode_serve

package main

// Native opencode v2 API parity.
//
// The official `opencode serve` server does NOT speak OpenAI-compatible
// /v1/chat/completions: its API is session-based and lives under /api. A
// client that wants to talk to the official server has to create a session,
// send a prompt, wait for the agent to go idle, and read the messages back.
//
// This file implements that surface against the same providers the rest of
// the gateway uses, so the official server and this one can be driven by the
// same client (scripts/ask-opencode.py --target opencode).
//
// The shapes below were taken from the official server's own OpenAPI
// document (/openapi.json of opencode v2.4.5) and from a live capture of
// its event stream.

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"sort"
	"strings"
	"sync"
	"time"
)

// ocVersion is the official opencode server version this surface emulates.
// The response schema of /api/info carries it, so a client that checks the
// version sees the same string on both servers.
const ocVersion = "2.4.5"

// ocAgentID is the default agent id, matching the official server's "build"
// agent (the default primary agent).
const ocAgentID = "build"

// ocProjectID is the project id this server reports. The official server
// derives it from the working directory; a single fixed id is enough for a
// client that only wants a stable handle.
const ocProjectID = "d16fe7fb2052da7794eb43b8e9c8244db4c5fd90"

// --- wire shapes -------------------------------------------------------------

type ocModelRef struct {
	ID         string `json:"id"`
	ProviderID string `json:"providerID"`
	Variant    string `json:"variant,omitempty"`
}

type ocTokenUsage struct {
	Input     int `json:"input"`
	Output    int `json:"output"`
	Reasoning int `json:"reasoning"`
	Cache     struct {
		Read  int `json:"read"`
		Write int `json:"write"`
	} `json:"cache"`
}

type ocMessageTime struct {
	Created    int64  `json:"created"`
	FirstToken *int64 `json:"firstToken,omitempty"`
	Streamed   *int64 `json:"streamed,omitempty"`
	Completed  *int64 `json:"completed,omitempty"`
}

type ocMessagePart struct {
	Type string         `json:"type"`
	Text string         `json:"text,omitempty"`
	Time *ocMessageTime `json:"time,omitempty"`
}

type ocMessage struct {
	ID        string          `json:"id"`
	SessionID string          `json:"sessionID,omitempty"`
	Time      ocMessageTime   `json:"time"`
	Type      string          `json:"type"`
	Agent     string          `json:"agent,omitempty"`
	Model     *ocModelRef     `json:"model,omitempty"`
	Content   []ocMessagePart `json:"content,omitempty"`
	Text      string          `json:"text,omitempty"`
	Finish    string          `json:"finish,omitempty"`
	RawFinish string          `json:"rawFinish,omitempty"`
	Cost      float64         `json:"cost"`
	Tokens    *ocTokenUsage   `json:"tokens,omitempty"`
	Outcome   string          `json:"outcome,omitempty"`
	// Error carries the failure of a turn that produced no answer. The
	// official server's assistant message has this field (the OpenAPI
	// document's Session.Message.Assistant lists `error` as a
	// Session.StructuredError), and it is the ONLY place a client learns
	// that the upstream refused.
	//
	// Without it a failed turn leaves only the user message in the list,
	// and a client that reads the list to find the answer sees an empty
	// conversation: an invisible failure, indistinguishable from a model
	// that chose to answer with nothing. That is the shape the 429
	// FreeUsageLimitError took here -- 200 OK, no content, no reason.
	Error *ocStructuredError `json:"error,omitempty"`
}

// ocStructuredError is the official server's error shape
// (Session.StructuredError): `type` and `message` are required, `status`,
// `response` and `retryAfterMs` are optional.
type ocStructuredError struct {
	Type         string           `json:"type"`
	Message      string           `json:"message"`
	Status       int              `json:"status,omitempty"`
	Response     *ocErrorResponse `json:"response,omitempty"`
	RetryAfterMs int64            `json:"retryAfterMs,omitempty"`
}

// ocErrorResponse carries the upstream's own body, the official shape's
// `response.body`.
type ocErrorResponse struct {
	Body string `json:"body"`
}

type ocLocation struct {
	Directory string `json:"directory"`
}

type ocSessionTime struct {
	Created int64 `json:"created"`
	Updated int64 `json:"updated"`
}

type ocSessionInfo struct {
	ID        string        `json:"id"`
	ParentID  string        `json:"parentID,omitempty"`
	ProjectID string        `json:"projectID"`
	Agent     string        `json:"agent,omitempty"`
	Model     *ocModelRef   `json:"model,omitempty"`
	Cost      float64       `json:"cost"`
	Tokens    ocTokenUsage  `json:"tokens"`
	Outcome   string        `json:"outcome,omitempty"`
	Time      ocSessionTime `json:"time"`
	Title     string        `json:"title,omitempty"`
	Location  ocLocation    `json:"location"`
}

type ocDurable struct {
	AggregateID string `json:"aggregateID"`
	Seq         int    `json:"seq"`
	Version     int    `json:"version"`
}

type ocEvent struct {
	ID       string         `json:"id"`
	Created  int64          `json:"created,omitempty"`
	Type     string         `json:"type"`
	Location *ocLocation    `json:"location,omitempty"`
	Data     map[string]any `json:"data"`
	Durable  *ocDurable     `json:"durable,omitempty"`
}

type ocModelInfo struct {
	ID         string        `json:"id"`
	ModelID    string        `json:"modelID"`
	ProviderID string        `json:"providerID"`
	Canonical  string        `json:"canonical,omitempty"`
	Type       string        `json:"type"`
	Family     string        `json:"family,omitempty"`
	Name       string        `json:"name"`
	Package    string        `json:"package,omitempty"`
	Variants   []any         `json:"variants"`
	Time       ocSessionTime `json:"time"`
	Cost       []ocModelCost `json:"cost"`
	Status     string        `json:"status"`
	Enabled    bool          `json:"enabled"`
	Limit      ocModelLimit  `json:"limit"`
}

type ocModelCost struct {
	Input  float64 `json:"input"`
	Output float64 `json:"output"`
	Cache  struct {
		Read  float64 `json:"read"`
		Write float64 `json:"write"`
	} `json:"cache"`
}

type ocModelLimit struct {
	Context int `json:"context"`
	Output  int `json:"output"`
}

type ocAgentInfo struct {
	ID          string `json:"id"`
	Name        string `json:"name"`
	Description string `json:"description,omitempty"`
	Mode        string `json:"mode"`
	Hidden      bool   `json:"hidden"`
}

type ocProviderInfo struct {
	ID         string            `json:"id"`
	Canonical  string            `json:"canonical,omitempty"`
	Name       string            `json:"name"`
	Activation string            `json:"activation"`
	Package    string            `json:"package,omitempty"`
	Headers    map[string]string `json:"headers,omitempty"`
	Body       map[string]any    `json:"body,omitempty"`
}

// --- server state ------------------------------------------------------------

type ocSession struct {
	ID      string
	Title   string
	Model   ocModelRef
	Agent   string
	Created int64
	Updated int64

	mu       sync.Mutex
	messages []ocMessage
	running  bool
	outcome  string
	idle     chan struct{}
}

type ocAPI struct {
	srv *osProviderServer

	mu       sync.Mutex
	sessions map[string]*ocSession
	seq      map[string]int
	subs     map[chan ocEvent]struct{}

	dir string
}

func newOCAPI(srv *osProviderServer) *ocAPI {
	dir, err := os.Getwd()
	if err != nil || dir == "" {
		dir = "."
	}
	return &ocAPI{
		srv:      srv,
		sessions: map[string]*ocSession{},
		seq:      map[string]int{},
		subs:     map[chan ocEvent]struct{}{},
		dir:      dir,
	}
}

// --- ids ---------------------------------------------------------------------

const ocIDAlphabet = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ"

// ocID builds an id with the official server's shape: a short prefix, an
// underscore, and a 26 character suffix.
func ocID(prefix string) string {
	b := make([]byte, 26)
	if _, err := rand.Read(b); err != nil {
		for i := range b {
			b[i] = ocIDAlphabet[(i*7+int(time.Now().UnixNano()))%len(ocIDAlphabet)]
		}
		return prefix + "_" + string(b)
	}
	for i := range b {
		b[i] = ocIDAlphabet[int(b[i])%len(ocIDAlphabet)]
	}
	return prefix + "_" + string(b)
}

// --- helpers -----------------------------------------------------------------

func ocNow() int64 { return time.Now().UnixMilli() }

func (a *ocAPI) location() *ocLocation {
	return &ocLocation{Directory: a.dir}
}

// nextSeq returns the next durable sequence number for a session.
func (a *ocAPI) nextSeq(sessionID string) int {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.seq[sessionID]++
	return a.seq[sessionID]
}

// publish broadcasts an event to every subscriber of the event stream.
func (a *ocAPI) publish(ev ocEvent) {
	a.mu.Lock()
	subs := make([]chan ocEvent, 0, len(a.subs))
	for ch := range a.subs {
		subs = append(subs, ch)
	}
	a.mu.Unlock()
	for _, ch := range subs {
		select {
		case ch <- ev:
		default:
			// A subscriber that cannot keep up loses the event rather than
			// stalling the publisher.
		}
	}
}

func (a *ocAPI) publishSession(sessionID, typ string, data map[string]any, durable bool) {
	ev := ocEvent{
		ID:       ocID("evt"),
		Created:  ocNow(),
		Type:     typ,
		Location: a.location(),
		Data:     data,
	}
	if durable {
		ev.Durable = &ocDurable{AggregateID: sessionID, Seq: a.nextSeq(sessionID), Version: 1}
	}
	a.publish(ev)
}

// --- session helpers ---------------------------------------------------------

func (s *ocSession) info(dir string) ocSessionInfo {
	s.mu.Lock()
	defer s.mu.Unlock()
	tokens := ocTokenUsage{}
	cost := 0.0
	for _, m := range s.messages {
		if m.Tokens != nil {
			tokens.Input += m.Tokens.Input
			tokens.Output += m.Tokens.Output
			tokens.Reasoning += m.Tokens.Reasoning
			tokens.Cache.Read += m.Tokens.Cache.Read
			tokens.Cache.Write += m.Tokens.Cache.Write
		}
		cost += m.Cost
	}
	ref := s.Model
	return ocSessionInfo{
		ID:        s.ID,
		ParentID:  "",
		ProjectID: ocProjectID,
		Agent:     s.Agent,
		Model:     &ref,
		Cost:      cost,
		Tokens:    tokens,
		Outcome:   s.outcome,
		Time:      ocSessionTime{Created: s.Created, Updated: s.Updated},
		Title:     s.Title,
		Location:  ocLocation{Directory: dir},
	}
}

func (s *ocSession) appendMessage(m ocMessage) {
	s.mu.Lock()
	s.messages = append(s.messages, m)
	s.Updated = ocNow()
	s.mu.Unlock()
}

// messagesNewestFirst returns the session's messages newest first, which is
// the order the official server returns them in.
func (s *ocSession) messagesNewestFirst() []ocMessage {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]ocMessage, 0, len(s.messages))
	for i := len(s.messages) - 1; i >= 0; i-- {
		out = append(out, s.messages[i])
	}
	return out
}

func (s *ocSession) conversation() []map[string]any {
	s.mu.Lock()
	defer s.mu.Unlock()
	var msgs []map[string]any
	for _, m := range s.messages {
		switch m.Type {
		case "user":
			msgs = append(msgs, map[string]any{"role": "user", "content": m.Text})
		case "assistant":
			text := ""
			for _, part := range m.Content {
				if part.Type == "text" {
					text += part.Text
				}
			}
			if text != "" {
				msgs = append(msgs, map[string]any{"role": "assistant", "content": text})
			}
		}
	}
	return msgs
}

// --- handlers ----------------------------------------------------------------

// registerOCRoutes wires the native opencode API onto a mux. The paths and
// methods mirror the official server's own routing table.
func registerOCRoutes(mux *http.ServeMux, api *ocAPI) {
	mux.HandleFunc("GET /api/info", api.handleInfo)
	mux.HandleFunc("GET /api/agent", api.handleAgent)
	mux.HandleFunc("GET /api/model", api.handleModel)
	mux.HandleFunc("GET /api/provider", api.handleProvider)
	mux.HandleFunc("GET /api/config", api.handleConfig)
	mux.HandleFunc("GET /api/event", api.handleEvent)
	mux.HandleFunc("GET /api/session", api.handleSessionList)
	mux.HandleFunc("POST /api/session", api.handleSessionCreate)
	mux.HandleFunc("GET /api/session/{sessionID}", api.handleSessionGet)
	mux.HandleFunc("PATCH /api/session/{sessionID}", api.handleSessionPatch)
	mux.HandleFunc("DELETE /api/session/{sessionID}", api.handleSessionDelete)
	mux.HandleFunc("POST /api/session/{sessionID}/prompt", api.handleSessionPrompt)
	mux.HandleFunc("GET /api/session/{sessionID}/message", api.handleSessionMessages)
	mux.HandleFunc("POST /api/experimental/session/{sessionID}/wait", api.handleSessionWait)
	// An unknown /api route answers with the official server's JSON error
	// envelope instead of the web UI's HTML.
	mux.HandleFunc("/api/", api.handleAPINotFound)
}

func (a *ocAPI) handleInfo(w http.ResponseWriter, r *http.Request) {
	host, _ := os.Hostname()
	url := "http://" + r.Host
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"version":  ocVersion,
		"pid":      os.Getpid(),
		"hostname": host,
		"urls":     []string{url},
		"paths":    map[string]any{"tmp": os.TempDir()},
		"capabilities": map[string]any{
			"persistentPty": false,
		},
	})
}

func (a *ocAPI) handleAgent(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"location": a.location(),
		"data": []ocAgentInfo{{
			ID:          ocAgentID,
			Name:        "Build",
			Description: "The default agent. Executes tools based on configured permissions.",
			Mode:        "primary",
			Hidden:      false,
		}},
	})
}

// handleModel lists the models this server can serve, in the official
// server's shape: one entry per provider/model pair the config knows.
func (a *ocAPI) handleModel(w http.ResponseWriter, r *http.Request) {
	cfg := a.srv.cfgLoad()
	type pair struct {
		provider string
		model    string
	}
	seen := map[pair]bool{}
	var pairs []pair
	if cfg != nil {
		for _, mc := range cfg.Models {
			for _, ep := range mc.Chain {
				p := pair{provider: ep.Provider, model: ep.Model}
				if seen[p] {
					continue
				}
				seen[p] = true
				pairs = append(pairs, p)
			}
		}
	}
	sort.Slice(pairs, func(i, j int) bool {
		if pairs[i].provider != pairs[j].provider {
			return pairs[i].provider < pairs[j].provider
		}
		return pairs[i].model < pairs[j].model
	})
	now := ocSessionTime{Created: ocNow(), Updated: ocNow()}
	data := make([]ocModelInfo, 0, len(pairs))
	for _, p := range pairs {
		cost := ocModelCost{}
		data = append(data, ocModelInfo{
			ID:         p.model,
			ModelID:    p.model,
			ProviderID: p.provider,
			Canonical:  p.provider + "/" + p.model,
			Type:       "chat",
			Name:       p.model,
			Variants:   []any{},
			Time:       now,
			Cost:       []ocModelCost{cost},
			Status:     "success",
			Enabled:    true,
			Limit:      ocModelLimit{Context: 0, Output: 0},
		})
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"location": a.location(),
		"data":     data,
	})
}

// handleProvider lists the providers this server can serve, in the official
// server's envelope.
func (a *ocAPI) handleProvider(w http.ResponseWriter, r *http.Request) {
	cfg := a.srv.cfgLoad()
	data := []ocProviderInfo{}
	if cfg != nil {
		names := make([]string, 0, len(cfg.Providers))
		for name := range cfg.Providers {
			names = append(names, name)
		}
		sort.Strings(names)
		for _, name := range names {
			pc := cfg.Providers[name]
			data = append(data, ocProviderInfo{
				ID:         name,
				Canonical:  name,
				Name:       name,
				Activation: "enabled",
				Package:    "@opencode/ai/providers/" + name,
				Headers:    pc.Headers,
				Body:       map[string]any{},
			})
		}
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"location": a.location(),
		"data":     data,
	})
}

// handleConfig answers with the official server's config document envelope.
func (a *ocAPI) handleConfig(w http.ResponseWriter, r *http.Request) {
	cfg := a.srv.cfgLoad()
	providers := map[string]any{}
	if cfg != nil {
		for name, pc := range cfg.Providers {
			providers[name] = map[string]any{
				"name":    name,
				"headers": pc.Headers,
				"models":  map[string]any{},
			}
		}
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode([]any{
		map[string]any{
			"type": "document",
			"info": map[string]any{"providers": providers},
		},
	})
}

// handleAPINotFound answers an unknown /api route with the official
// server's JSON error envelope.
func (a *ocAPI) handleAPINotFound(w http.ResponseWriter, r *http.Request) {
	writeOCError(w, http.StatusNotFound, "NotFoundError", "not found")
}

func (a *ocAPI) handleSessionCreate(w http.ResponseWriter, r *http.Request) {
	var body struct {
		ID       string      `json:"id"`
		ParentID string      `json:"parentID"`
		Title    string      `json:"title"`
		Agent    string      `json:"agent"`
		Model    *ocModelRef `json:"model"`
	}
	_ = json.NewDecoder(r.Body).Decode(&body)

	if body.ID != "" {
		a.mu.Lock()
		existing, ok := a.sessions[body.ID]
		a.mu.Unlock()
		if ok {
			// The official server returns an existing session unchanged, so
			// retries are safe.
			writeOCData(w, http.StatusOK, existing.info(a.dir))
			return
		}
	}

	sessionID := body.ID
	if sessionID == "" {
		sessionID = ocID("ses")
	}
	ref := ocModelRef{}
	if body.Model != nil {
		ref = *body.Model
	}
	if ref.ProviderID == "" {
		ref.ProviderID = a.defaultProvider()
	}
	if ref.Variant == "" {
		ref.Variant = "default"
	}
	agent := body.Agent
	if agent == "" {
		agent = ocAgentID
	}
	now := ocNow()
	s := &ocSession{
		ID:      sessionID,
		Title:   body.Title,
		Model:   ref,
		Agent:   agent,
		Created: now,
		Updated: now,
		idle:    make(chan struct{}),
	}
	close(s.idle) // a fresh session is idle until the first prompt

	a.mu.Lock()
	a.sessions[sessionID] = s
	a.mu.Unlock()

	a.publishSession(sessionID, "session.created", map[string]any{
		"sessionID": sessionID,
		"projectID": ocProjectID,
		"location":  map[string]any{"directory": a.dir},
		"subpath":   "",
		"title":     body.Title,
		"agent":     agent,
		"model":     ref,
	}, true)

	writeOCData(w, http.StatusOK, s.info(a.dir))
}

func (a *ocAPI) defaultProvider() string {
	cfg := a.srv.cfgLoad()
	if cfg == nil {
		return ""
	}
	names := make([]string, 0, len(cfg.Providers))
	for name := range cfg.Providers {
		names = append(names, name)
	}
	sort.Strings(names)
	if len(names) == 0 {
		return ""
	}
	return names[0]
}

func (a *ocAPI) lookupSession(id string) *ocSession {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.sessions[id]
}

func (a *ocAPI) handleSessionList(w http.ResponseWriter, r *http.Request) {
	a.mu.Lock()
	sessions := make([]*ocSession, 0, len(a.sessions))
	for _, s := range a.sessions {
		sessions = append(sessions, s)
	}
	a.mu.Unlock()
	sort.Slice(sessions, func(i, j int) bool {
		return sessions[i].Created > sessions[j].Created
	})
	data := make([]ocSessionInfo, 0, len(sessions))
	for _, s := range sessions {
		data = append(data, s.info(a.dir))
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"data":   data,
		"cursor": map[string]any{"previous": nil, "next": nil},
	})
}

func (a *ocAPI) handleSessionGet(w http.ResponseWriter, r *http.Request) {
	s := a.lookupSession(r.PathValue("sessionID"))
	if s == nil {
		writeOCError(w, http.StatusNotFound, "SessionNotFoundError", "session not found")
		return
	}
	writeOCData(w, http.StatusOK, s.info(a.dir))
}

func (a *ocAPI) handleSessionDelete(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("sessionID")
	a.mu.Lock()
	_, ok := a.sessions[id]
	if ok {
		delete(a.sessions, id)
		delete(a.seq, id)
	}
	a.mu.Unlock()
	if !ok {
		writeOCError(w, http.StatusNotFound, "SessionNotFoundError", "session not found")
		return
	}
	a.publishSession(id, "session.deleted", map[string]any{"sessionID": id}, true)
	w.WriteHeader(http.StatusNoContent)
}

func (a *ocAPI) handleSessionPatch(w http.ResponseWriter, r *http.Request) {
	s := a.lookupSession(r.PathValue("sessionID"))
	if s == nil {
		writeOCError(w, http.StatusNotFound, "SessionNotFoundError", "session not found")
		return
	}
	var body struct {
		Title string `json:"title"`
	}
	_ = json.NewDecoder(r.Body).Decode(&body)
	s.mu.Lock()
	if body.Title != "" {
		s.Title = body.Title
	}
	s.Updated = ocNow()
	s.mu.Unlock()
	writeOCData(w, http.StatusOK, s.info(a.dir))
}

// handleSessionPrompt queues a user message and starts the agent. It
// returns as soon as the message is queued, exactly like the official
// server: the reply is read from the message list once the session is idle.
func (a *ocAPI) handleSessionPrompt(w http.ResponseWriter, r *http.Request) {
	s := a.lookupSession(r.PathValue("sessionID"))
	if s == nil {
		writeOCError(w, http.StatusNotFound, "SessionNotFoundError", "session not found")
		return
	}
	var body struct {
		ID       string `json:"id"`
		Text     string `json:"text"`
		Resume   *bool  `json:"resume"`
		Metadata any    `json:"metadata"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeOCError(w, http.StatusBadRequest, "InvalidRequestError", "invalid request body")
		return
	}
	if body.Text == "" {
		writeOCError(w, http.StatusBadRequest, "InvalidRequestError", "text is required")
		return
	}

	msgID := body.ID
	if msgID == "" {
		msgID = ocID("msg")
	}
	now := ocNow()
	userMsg := ocMessage{
		ID:   msgID,
		Time: ocMessageTime{Created: now},
		Type: "user",
		Text: body.Text,
	}
	s.appendMessage(userMsg)

	a.publishSession(s.ID, "session.inbox.enqueued", map[string]any{
		"inboxID":   msgID,
		"sessionID": s.ID,
		"item": map[string]any{
			"type":     "user",
			"payload":  map[string]any{"text": body.Text},
			"delivery": "steer",
		},
	}, true)

	// The official server returns the queued inbox item.
	writeOCData(w, http.StatusOK, map[string]any{
		"id":        msgID,
		"sessionID": s.ID,
		"time":      map[string]any{"created": now},
		"type":      "user",
		"payload":   map[string]any{"text": body.Text},
		"delivery":  "steer",
	})

	if body.Resume != nil && !*body.Resume {
		// resume=false only queues the message; the agent starts on the next
		// run.
		return
	}
	a.startRun(s)
}

// handleSessionWait blocks until the session is idle and answers 204.
func (a *ocAPI) handleSessionWait(w http.ResponseWriter, r *http.Request) {
	s := a.lookupSession(r.PathValue("sessionID"))
	if s == nil {
		writeOCError(w, http.StatusNotFound, "SessionNotFoundError", "session not found")
		return
	}
	s.mu.Lock()
	ch := s.idle
	running := s.running
	s.mu.Unlock()
	if running {
		select {
		case <-ch:
		case <-r.Context().Done():
			return
		case <-time.After(10 * time.Minute):
			writeOCError(w, http.StatusBadRequest, "InvalidRequestError", "wait timed out")
			return
		}
	}
	w.WriteHeader(http.StatusNoContent)
}

// handleSessionMessages returns the session's messages newest first, with the
// official server's cursor envelope.
func (a *ocAPI) handleSessionMessages(w http.ResponseWriter, r *http.Request) {
	s := a.lookupSession(r.PathValue("sessionID"))
	if s == nil {
		writeOCError(w, http.StatusNotFound, "SessionNotFoundError", "session not found")
		return
	}
	msgs := s.messagesNewestFirst()
	filtered := msgs
	if typ := r.URL.Query().Get("type"); typ != "" {
		filtered = nil
		for _, m := range msgs {
			if m.Type == typ {
				filtered = append(filtered, m)
			}
		}
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"data":   filtered,
		"cursor": map[string]any{"previous": nil, "next": nil},
	})
}

// handleEvent is the global event stream. The official server sends one
// `server.connected` frame, then a JSON frame per event, with `: heartbeat`
// comments in between.
func (a *ocAPI) handleEvent(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")

	ch := make(chan ocEvent, 256)
	a.mu.Lock()
	a.subs[ch] = struct{}{}
	a.mu.Unlock()
	// The official server lets a subscriber narrow the stream to the event
	// types it cares about.
	types := map[string]bool{}
	for _, t := range r.URL.Query()["types"] {
		for _, one := range strings.Split(t, ",") {
			if one = strings.TrimSpace(one); one != "" {
				types[one] = true
			}
		}
	}
	defer func() {
		a.mu.Lock()
		delete(a.subs, ch)
		a.mu.Unlock()
	}()

	connected := ocEvent{
		ID:   ocID("evt"),
		Type: "server.connected",
		Data: map[string]any{"stream": ocID("str")},
	}
	writeOCEvent(w, connected)
	flusher.Flush()

	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case ev := <-ch:
			if len(types) > 0 && !types[ev.Type] {
				continue
			}
			writeOCEvent(w, ev)
			flusher.Flush()
		case <-ticker.C:
			_, _ = fmt.Fprint(w, ": heartbeat\n\n")
			flusher.Flush()
		}
	}
}

func writeOCEvent(w io.Writer, ev ocEvent) {
	data, err := json.Marshal(ev)
	if err != nil {
		return
	}
	_, _ = fmt.Fprintf(w, "data: %s\n\n", data)
}

func writeOCData(w http.ResponseWriter, status int, data any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{"data": data})
}

func writeOCError(w http.ResponseWriter, status int, name, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"data": map[string]any{
			"name":    name,
			"message": message,
		},
	})
}

// firstUserMessageID returns the id of the newest user message, which is the
// inbox item the agent picked up.
func firstUserMessageID(s *ocSession) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := len(s.messages) - 1; i >= 0; i-- {
		if s.messages[i].Type == "user" {
			return s.messages[i].ID
		}
	}
	return ""
}

// --- the run -----------------------------------------------------------------

// startRun executes the agent turn for a session in the background, so the
// prompt endpoint can answer as soon as the message is queued.
func (a *ocAPI) startRun(s *ocSession) {
	s.mu.Lock()
	if s.running {
		s.mu.Unlock()
		return
	}
	s.running = true
	s.outcome = ""
	s.idle = make(chan struct{})
	ch := s.idle
	s.mu.Unlock()

	go func() {
		defer func() {
			s.mu.Lock()
			s.running = false
			s.mu.Unlock()
			close(ch)
		}()
		a.runTurn(s)
	}()
}

// runTurn asks the provider for the next assistant message and records it.
func (a *ocAPI) runTurn(s *ocSession) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()

	endpoint := ModelEndpoint{Provider: s.Model.ProviderID, Model: s.Model.ID}
	if endpoint.Provider == "" {
		a.failTurn(s, &ocStructuredError{Type: "ConfigurationError", Message: "no provider configured for the session"})
		return
	}
	conversation := s.conversation()
	if len(conversation) == 0 {
		a.failTurn(s, &ocStructuredError{Type: "InvalidRequestError", Message: "no messages to send"})
		return
	}
	body, err := json.Marshal(map[string]any{
		"model":    endpoint.Model,
		"messages": conversation,
		"stream":   true,
	})
	if err != nil {
		a.failTurn(s, ocErrorFromUpstream(err))
		return
	}

	assistantID := ocID("msg")
	started := ocNow()
	a.publishSession(s.ID, "session.execution.started", map[string]any{"sessionID": s.ID}, true)
	a.publishSession(s.ID, "session.inbox.delivered", map[string]any{
		"sessionID": s.ID,
		"inboxID":   firstUserMessageID(s),
	}, true)
	a.publishSession(s.ID, "session.step.started", map[string]any{
		"sessionID":          s.ID,
		"agent":              s.Agent,
		"model":              s.Model,
		"assistantMessageID": assistantID,
		"started":            started,
	}, true)

	var (
		textMu     sync.Mutex
		text       strings.Builder
		reasoning  strings.Builder
		textStart  bool
		firstToken int64
		streamedAt int64
	)

	writer := &ocDeltaWriter{
		onText: func(delta string) {
			textMu.Lock()
			if !textStart {
				textStart = true
				firstToken = ocNow()
				a.publishSession(s.ID, "session.text.started", map[string]any{
					"sessionID":          s.ID,
					"assistantMessageID": assistantID,
					"ordinal":            0,
				}, true)
			}
			if streamedAt == 0 {
				streamedAt = ocNow()
				a.publishSession(s.ID, "session.step.first-token", map[string]any{
					"sessionID":          s.ID,
					"assistantMessageID": assistantID,
				}, true)
			}
			text.WriteString(delta)
			textMu.Unlock()
			a.publishSession(s.ID, "session.text.delta", map[string]any{
				"sessionID":          s.ID,
				"assistantMessageID": assistantID,
				"ordinal":            0,
				"delta":              delta,
			}, false)
		},
		onReasoning: func(delta string) {
			reasoning.WriteString(delta)
		},
	}

	_, _, completionTokens, err := a.srv.proxy.StreamToClient(
		ctx, writer, nopFlusher{}, body, endpoint, minContextTimeout, s.ID,
		StreamAttemptOptions{},
	)
	if err != nil {
		a.failTurn(s, ocErrorFromUpstream(err))
		return
	}

	textMu.Lock()
	finalText := text.String()
	reasoningText := reasoning.String()
	hadText := textStart
	if firstToken == 0 {
		firstToken = ocNow()
	}
	textMu.Unlock()

	if hadText {
		a.publishSession(s.ID, "session.text.ended", map[string]any{
			"sessionID":          s.ID,
			"assistantMessageID": assistantID,
			"ordinal":            0,
			"text":               finalText,
		}, true)
	}

	parts := make([]ocMessagePart, 0, 2)
	if reasoningText != "" {
		parts = append(parts, ocMessagePart{Type: "reasoning", Text: reasoningText})
	}
	if finalText != "" {
		parts = append(parts, ocMessagePart{Type: "text", Text: finalText})
	}

	completed := ocNow()
	tokens := &ocTokenUsage{Output: completionTokens}
	msg := ocMessage{
		ID:        assistantID,
		SessionID: s.ID,
		Time: ocMessageTime{
			Created:    started,
			FirstToken: &firstToken,
			Streamed:   &streamedAt,
			Completed:  &completed,
		},
		Type:      "assistant",
		Agent:     s.Agent,
		Model:     &s.Model,
		Content:   parts,
		Finish:    "stop",
		RawFinish: "stop",
		Tokens:    tokens,
	}
	s.appendMessage(msg)

	s.mu.Lock()
	s.outcome = "succeeded"
	s.mu.Unlock()

	a.publishSession(s.ID, "session.step.ended", map[string]any{
		"sessionID":          s.ID,
		"assistantMessageID": assistantID,
		"finish":             "stop",
		"rawFinish":          "stop",
		"tokens":             tokens,
		"cost":               0,
		"files":              []any{},
	}, true)
	a.publishSession(s.ID, "session.usage.updated", map[string]any{
		"sessionID": s.ID,
		"cost":      0,
		"tokens":    tokens,
	}, false)
	a.publishSession(s.ID, "session.execution.succeeded", map[string]any{"sessionID": s.ID}, true)
	a.publishSession(s.ID, "session.idle", map[string]any{"sessionID": s.ID}, false)
}

// failTurn records a turn that produced no answer, the way the official
// server does: an assistant message whose `error` field names what went
// wrong. The error is the message's whole content, so a client reading the
// message list for the answer gets the reason instead of silence.
func (a *ocAPI) failTurn(s *ocSession, err *ocStructuredError) {
	log.Printf("[opencode-serve] session %s failed: %s", s.ID, err.Message)
	s.mu.Lock()
	s.outcome = "failed"
	s.mu.Unlock()

	msg := ocMessage{
		ID:        ocID("msg"),
		SessionID: s.ID,
		Time:      ocMessageTime{Created: ocNow()},
		Type:      "assistant",
		Agent:     s.Agent,
		Model:     &s.Model,
		Content:   []ocMessagePart{},
		Error:     err,
	}
	s.appendMessage(msg)

	a.publishSession(s.ID, "session.execution.failed", map[string]any{
		"sessionID": s.ID,
		"error":     err.Message,
	}, true)
	a.publishSession(s.ID, "session.idle", map[string]any{"sessionID": s.ID}, false)
}

// ocErrorFromUpstream turns an attempt failure into the official error shape.
// The upstream's own status, error type and body are recovered from the
// ProviderError wrapper so the client sees "FreeUsageLimitError (429)" rather
// than a bare "upstream error".
func ocErrorFromUpstream(err error) *ocStructuredError {
	out := &ocStructuredError{Type: "ProviderError", Message: err.Error()}
	var provErr *ProviderError
	if errors.As(err, &provErr) {
		out.Status = provErr.StatusCode
		if len(provErr.Body) > 0 {
			out.Response = &ocErrorResponse{Body: string(provErr.Body)}
			var payload struct {
				Error struct {
					Type    string `json:"type"`
					Message string `json:"message"`
				} `json:"error"`
			}
			if json.Unmarshal(provErr.Body, &payload) == nil && payload.Error.Type != "" {
				out.Type = payload.Error.Type
				if payload.Error.Message != "" {
					out.Message = payload.Error.Message
				}
			}
		}
		if provErr.RetryAfter > 0 {
			out.RetryAfterMs = provErr.RetryAfter.Milliseconds()
		}
	}
	return out
}

// ocDeltaWriter parses the OpenAI-compatible SSE stream the proxy writes and
// reports the content deltas as they arrive.
type ocDeltaWriter struct {
	onText      func(string)
	onReasoning func(string)

	buf bytes.Buffer
}

func (d *ocDeltaWriter) Write(p []byte) (int, error) {
	d.buf.Write(p)
	for {
		frame, err := d.buf.ReadBytes('\n')
		if err != nil {
			// No complete line yet: keep the bytes for the next write.
			d.buf.Reset()
			d.buf.Write(frame)
			break
		}
		line := strings.TrimRight(string(frame), "\r\n")
		if strings.HasPrefix(line, "data:") {
			payload := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
			if payload != "" && payload != "[DONE]" {
				d.handlePayload(payload)
			}
		}
	}
	return len(p), nil
}

func (d *ocDeltaWriter) handlePayload(payload string) {
	var obj struct {
		Choices []struct {
			Delta struct {
				Content   string `json:"content"`
				Reasoning string `json:"reasoning_content"`
			} `json:"delta"`
		} `json:"choices"`
	}
	if err := json.Unmarshal([]byte(payload), &obj); err != nil {
		return
	}
	for _, ch := range obj.Choices {
		if ch.Delta.Content != "" && d.onText != nil {
			d.onText(ch.Delta.Content)
		}
		if ch.Delta.Reasoning != "" && d.onReasoning != nil {
			d.onReasoning(ch.Delta.Reasoning)
		}
	}
}
