package main

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// Crew events travel directly between daemons (crew.event-system/1). A node runs one or more crew daemons, each
// serving one or more exact endpoints (crew, session, account). The sending daemon hands its frame to its mesh
// node, which carries it to the recipient's node; that node hands it to the daemon serving the recipient endpoint,
// whose accept() is the receipt and returns on the same link. A daemon is present when its endpoint socket exists
// in the node's daemon directory, named by endpointKey: no registry, and no socket means certainly not delivered. A copy of every frame goes to the declared log holder (crew.log),
// committed once per event ID and acknowledged separately, so delivery never waits on logging. Weave owns event
// state: each call is one attempt on one route, and the outbox decides what happens next.
//
// The mesh carries Weave's frame unchanged. It checks only what the mesh can vouch for: the kind is registered,
// the frame is within its declared size, the sender's server is the node that sent it and the recipient's server
// is the node it reached. Crew, session and account remain Weave's to check.

type crewConfig struct {
	Daemons   string `json:"daemons,omitempty"`    // directory of this node's crew daemon sockets, one per endpoint
	Registry  string `json:"registry"`             // registered event kinds, generated from Weave's catalog
	LogHolder string `json:"log_holder,omitempty"` // the node that holds the log
	LogFile   string `json:"log_file,omitempty"`   // on the log holder, relative to the config directory
}

type crewRegistry struct {
	Kinds         []string `json:"kinds"`
	MaxFrameBytes int      `json:"maxFrameBytes"`
}

type crew struct {
	node      string
	daemons   string
	kinds     map[string]bool
	maxBytes  int
	logHolder string
	logPath   string
	logMu     sync.Mutex
	logged    map[string]bool
}

// The part of a Weave frame the mesh reads.
type crewFrame struct {
	ID     string `json:"id"`
	Kind   string `json:"kind"`
	Sender struct {
		Server string `json:"server"`
	} `json:"sender"`
	Recipient struct {
		Crew    string `json:"crew"`
		Session string `json:"session"`
		Account string `json:"account"`
		Server  string `json:"server"`
	} `json:"recipient"`
}

// endpointKey names an endpoint's socket: the first 32 hex digits of SHA-256 over crew, session and account
// separated by NUL. Weave's mesh_transport.inbox_path computes the same name.
func endpointKey(crew, session, account string) string {
	sum := sha256.Sum256([]byte(crew + "\x00" + session + "\x00" + account))
	return hex.EncodeToString(sum[:])[:32]
}

func newCrew(dir string, cfg config) (*crew, error) {
	if cfg.Crew == nil {
		return nil, nil
	}
	raw, err := os.ReadFile(cfg.Crew.Registry)
	if err != nil {
		return nil, fmt.Errorf("crew registry: %w", err)
	}
	var registry crewRegistry
	if err := json.Unmarshal(raw, &registry); err != nil || len(registry.Kinds) == 0 ||
		registry.MaxFrameBytes < 256 || registry.MaxFrameBytes > eventFrameLimit-512 {
		return nil, fmt.Errorf("crew registry must list kinds and a frame size up to %d bytes", eventFrameLimit-512)
	}
	c := &crew{node: cfg.ID, daemons: cfg.Crew.Daemons, kinds: map[string]bool{}, maxBytes: registry.MaxFrameBytes,
		logHolder: cfg.Crew.LogHolder, logged: map[string]bool{}}
	for _, kind := range registry.Kinds {
		c.kinds[kind] = true
	}
	if c.logHolder != "" && c.logHolder != cfg.ID && cfg.Peers[c.logHolder] == "" {
		return nil, fmt.Errorf("log holder %q is not a mesh peer", c.logHolder)
	}
	if c.logHolder == cfg.ID {
		if cfg.Crew.LogFile == "" {
			return nil, fmt.Errorf("the log holder needs a log file")
		}
		c.logPath = filepath.Join(dir, cfg.Crew.LogFile)
		if err := c.loadLog(); err != nil {
			return nil, err
		}
	}
	return c, nil
}

func (c *crew) loadLog() error {
	file, err := os.Open(c.logPath)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer file.Close()
	scan := bufio.NewScanner(file)
	scan.Buffer(make([]byte, 4096), eventFrameLimit*2)
	for scan.Scan() {
		var line struct {
			Frame crewFrame `json:"frame"`
		}
		if json.Unmarshal(scan.Bytes(), &line) == nil && line.Frame.ID != "" {
			c.logged[line.Frame.ID] = true
		}
	}
	return scan.Err()
}

// check reads the frame and verifies what the mesh vouches for. from is the node that sent it (empty: this node).
func (c *crew) check(raw json.RawMessage, from string) (crewFrame, error) {
	var frame crewFrame
	if len(raw) == 0 || len(raw) > c.maxBytes || json.Unmarshal(raw, &frame) != nil || frame.ID == "" || len(frame.ID) > 512 {
		return frame, errors.New("invalid_frame")
	}
	if !c.kinds[frame.Kind] {
		return frame, errors.New("unregistered_kind")
	}
	sender := c.node
	if from != "" {
		sender = from
	}
	if frame.Sender.Server != sender {
		return frame, errors.New("sender_not_this_node")
	}
	return frame, nil
}

// deliver hands a frame to the daemon serving its recipient endpoint and returns that daemon's answer.
func (c *crew) deliver(from string, frame crewFrame, raw json.RawMessage) (json.RawMessage, error) {
	if c.daemons == "" || frame.Recipient.Crew == "" || frame.Recipient.Session == "" || frame.Recipient.Account == "" {
		return nil, errors.New("no_crew_daemon")
	}
	path := filepath.Join(c.daemons, endpointKey(frame.Recipient.Crew, frame.Recipient.Session, frame.Recipient.Account)+".sock")
	conn, err := net.Dial("unix", path)
	if err != nil {
		return nil, errors.New("no_crew_daemon")
	}
	defer conn.Close()
	line, _ := json.Marshal(map[string]any{"from": from, "frame": raw})
	if _, err := conn.Write(append(line, '\n')); err != nil {
		return nil, errors.New("crew_daemon_failed")
	}
	scan := scanEvent(conn)
	if !scan.Scan() {
		return nil, errors.New("crew_daemon_failed")
	}
	answer := json.RawMessage(append([]byte(nil), scan.Bytes()...))
	if !json.Valid(answer) {
		return nil, errors.New("crew_daemon_failed")
	}
	return answer, nil
}

// commit appends a frame to the log once per event ID, durably.
func (c *crew) commit(from string, frame crewFrame, raw json.RawMessage) (duplicate bool, err error) {
	c.logMu.Lock()
	defer c.logMu.Unlock()
	if c.logged[frame.ID] {
		return true, nil
	}
	line, _ := json.Marshal(map[string]any{"at": float64(time.Now().UnixMicro()) / 1e6, "from": from, "frame": raw})
	file, err := os.OpenFile(c.logPath, os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0600)
	if err != nil {
		return false, err
	}
	_, err = file.Write(append(line, '\n'))
	if err == nil {
		err = file.Sync()
	}
	if closeErr := file.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return false, err
	}
	c.logged[frame.ID] = true
	return false, nil
}

// handle answers a crew exchange that arrived from a peer.
func (c *crew) handle(from string, request eventRequest) eventResult {
	result := eventResult{Kind: "crew.result", ID: request.ID, Source: from, Recipient: c.node}
	frame, err := c.check(request.Frame, from)
	if err == nil && request.Kind == "crew.event" && frame.Recipient.Server != c.node {
		err = errors.New("recipient_not_this_node")
	}
	if err != nil {
		result.Disposition = err.Error()
		return result
	}
	if request.Kind == "crew.log" {
		if c.logPath == "" {
			result.Disposition = "not_log_holder"
			return result
		}
		duplicate, err := c.commit(from, frame, request.Frame)
		if err != nil {
			result.Disposition = "log_unwritten"
			return result
		}
		result.Disposition, result.Repeat = "committed", duplicate
		return result
	}
	answer, err := c.deliver(from, frame, request.Frame)
	if err != nil {
		result.Disposition = err.Error()
		return result
	}
	result.Disposition, result.Answer = "delivered", answer
	return result
}

// submit sends a frame from this node's crew daemon: crew.event to the recipient's node on one route, crew.log
// to the log holder.
func (service *eventService) submitCrew(request submitEvent) submitResult {
	c := service.crew
	if c == nil {
		return submitResult{Error: "crew_not_configured"}
	}
	frame, err := c.check(request.Frame, "")
	if err != nil {
		return submitResult{Error: err.Error()}
	}
	to := frame.Recipient.Server
	if request.Kind == "crew.log" {
		if to = c.logHolder; to == "" {
			return submitResult{Error: "no_log_holder"}
		}
		if to == c.node {
			duplicate, err := c.commit(c.node, frame, request.Frame)
			if err != nil {
				return submitResult{Error: "log_unwritten"}
			}
			return submitResult{Result: &eventResult{Kind: "crew.result", ID: request.ID, Disposition: "committed", Repeat: duplicate}}
		}
	}
	if to == c.node && request.Kind == "crew.event" {
		// Both endpoints on this node: straight to the recipient's daemon, no link involved.
		answer, err := c.deliver(c.node, frame, request.Frame)
		if err != nil {
			return submitResult{Result: &eventResult{Kind: "crew.result", ID: request.ID, Disposition: err.Error()}}
		}
		return submitResult{Result: &eventResult{Kind: "crew.result", ID: request.ID, Disposition: "delivered", Answer: answer}, Route: "local"}
	}
	peer := service.peers[to]
	if peer == nil {
		return submitResult{Error: "unknown_recipient_node"}
	}
	route := 0
	if request.Route == "alternate" {
		if len(peer.routes) < 2 {
			return submitResult{Error: "no_alternate"}
		}
		route = 1
	}
	event := eventRequest{Kind: request.Kind, ID: newEventID(), Frame: request.Frame}
	raw, roundTrip, sent, observed := peer.exchange(route, event)
	if raw == nil {
		if sent {
			service.fault(frame.ID, observed, to, routeName(route))
			return submitResult{Error: "unknown"}
		}
		return submitResult{Error: "unavailable"}
	}
	var result eventResult
	if json.Unmarshal(raw, &result) != nil || result.Kind != "crew.result" || result.ID != event.ID ||
		result.Source != c.node || result.Recipient != to {
		peer.endLink(route)
		service.fault(frame.ID, "protocol-fault", to, routeName(route))
		return submitResult{Error: "unknown"}
	}
	peer.ran(roundTrip, result.ResidenceUS)
	reply := submitResult{Result: &result, Route: routeName(route), RequestUS: roundTrip.Microseconds()}
	if result.ResidenceUS > 0 {
		reply.WireUS = max(0, reply.RequestUS-result.ResidenceUS)
	}
	return reply
}
