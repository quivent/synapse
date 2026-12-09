package main

import (
	"bufio"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"syscall"
	"time"
)

// The mesh is daemons bound to sockets, sending events. Nothing polls and nothing waits on a clock.
//
// Each daemon connects to every peer once, when it starts, and a peer connecting to us is the event that makes us
// connect back. One reader per connection hears every reply, and the close, the moment it happens. Every event is
// stamped in and out at each daemon, and those stamps are the route's timing: a real event clocks itself.
//
// A route is found gone just in time, by a real send: its connection closes, its connect is refused, or its bytes
// go unacknowledged (the kernel gives up after one try, as it does for a connect). The daemon that finds it tells
// every other peer, as an event. What a sender needs when that happens is declared ahead: an alternate route takes
// an event whose outcome is unknown, once; the receiver acts on an event ID once, answers a repeat with its stored
// receipt and records a fault naming the sender, and the sender records one naming the receiver. With no route to
// confirm it, the destination breaks loudly until an operator restores it with evidence.

const (
	eventALPN        = "relay-mesh-events/1"
	eventFrameLimit  = 4096
	maxArtifactBytes = 16 << 10 // the ecosystem's ceiling, the same as a Valence request body
)

var (
	eventID  = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)
	sha256ID = regexp.MustCompile(`^[0-9a-f]{64}$`)
)

type eventConfig struct {
	// Who this node may ask to act, and who may ask it. Notices about routes go between every pair of mesh peers.
	SendTo      []string `json:"send_to"`
	ReceiveFrom []string `json:"receive_from"`
	// A second address for a peer, under the same certificate name. It is taken once when the primary route cannot
	// confirm an event.
	Alternates map[string]string `json:"alternates,omitempty"`
}

// A notice is one daemon telling another what it found: its route to a peer is gone, or up again. It carries the
// sender's own link report.
type notice struct {
	State  string  `json:"state"` // gone, up, or joined
	Route  string  `json:"route"`
	Report *report `json:"report,omitempty"`
	// joined: where members reach the node; empty when it connects out only and is reached on its own connections.
	Address string `json:"address,omitempty"`
	// ended: a forwarded stream this node served for the receiver has ended here (forward.go). Route names the sender.
	Stream string `json:"stream,omitempty"`
}

type eventRequest struct {
	Kind   string  `json:"kind"`
	ID     string  `json:"id"`
	Digest string  `json:"sha256,omitempty"`
	Notice *notice `json:"notice,omitempty"`
	// A Weave frame, carried unchanged (crew.go).
	Frame json.RawMessage `json:"frame,omitempty"`
}

// artifact.result.read is accepted from senders of the earlier version, which looked results up after an unknown
// exchange. This version resends the event instead.
func (event eventRequest) valid() bool {
	if !eventID.MatchString(event.ID) {
		return false
	}
	switch event.Kind {
	case "artifact.verify", "artifact.result.read":
		return sha256ID.MatchString(event.Digest) && event.Notice == nil
	case "crew.event", "crew.log":
		return len(event.Frame) > 0 && event.Digest == "" && event.Notice == nil
	case "route.notice":
		n := event.Notice
		if n == nil || !nodeName.MatchString(n.Route) || event.Digest != "" {
			return false
		}
		if n.State == "ended" {
			return eventID.MatchString(n.Stream)
		}
		return (n.State == "gone" || n.State == "up" || n.State == "joined") && n.Stream == ""
	}
	return false
}

type eventResult struct {
	Kind        string `json:"kind"`
	ID          string `json:"id"`
	Source      string `json:"source"`
	Recipient   string `json:"recipient"`
	SHA256      string `json:"sha256,omitempty"`
	Disposition string `json:"disposition,omitempty"`
	ActionUS    int64  `json:"action_us,omitempty"`
	ObservedAt  string `json:"observed_at,omitempty"`
	// Stamped by the receiver on the way in and out of this exchange.
	ResidenceUS int64 `json:"residence_us,omitempty"`
	// The receiver already held this event: the reply is its stored receipt.
	Repeat bool `json:"repeat,omitempty"`
	// The crew daemon's answer to a crew event.
	Answer json.RawMessage `json:"answer,omitempty"`
}

type routeFault struct {
	At       string `json:"at"`
	Event    string `json:"event,omitempty"`
	Observed string `json:"observed"`
	Peer     string `json:"peer"`
	Route    string `json:"route,omitempty"`
}

type submitEvent struct {
	To       string `json:"to"`
	Evidence string `json:"evidence,omitempty"`
	Route    string `json:"route,omitempty"` // crew events: primary or alternate, one attempt
	eventRequest
}

type submitResult struct {
	Result *eventResult `json:"result,omitempty"`
	Route  string       `json:"route,omitempty"`
	// The sender's stamps around the exchange; the wire is that round trip less the receiver's residence.
	RequestUS int64        `json:"request_us,omitempty"`
	WireUS    int64        `json:"wire_us,omitempty"`
	Faults    []routeFault `json:"faults,omitempty"`
	Broken    string       `json:"broken,omitempty"`
	Error     string       `json:"error,omitempty"`
}

// The mesh hears about the routes through these. Any may be nil.
type meshEvents struct {
	changed func()                                                // status changed
	linked  func(peer string, up bool)                            // this node's route to a peer came up, or was found gone
	ran     func(peer string, roundTrip, residence time.Duration) // a stamped exchange completed
	noticed func(from string, n notice)                           // a peer told us what it found
	joined  func(from string, n notice)                           // a node joined the mesh
	arrived func(from string)                                     // a peer connected to us
	ended   func(from, stream string)                             // a peer ended a stream it served for us
	report  func() report                                         // this node's links, for notices
}

type eventService struct {
	meshEvents
	id          string
	socketPath  string
	listener    *net.UnixListener
	receive     map[string]bool // may ask this node to act
	sendTo      map[string]bool // this node may ask them to act
	peersMu     sync.RWMutex
	peers       map[string]*eventPeer // grows when a node joins
	client      *tls.Config
	artifacts   *os.Root
	receipts    string
	eventLocks  [64]sync.Mutex
	localSlots  chan struct{}
	remoteSlots chan struct{}
	faultPath   string
	faultMu     sync.Mutex
	faultCount  int
	inMu        sync.Mutex
	inbound     map[string]net.Conn
	closed      bool
	crew        *crew
	// Exercise hook: when it returns true the receiver closes the connection instead of replying to an action event.
	dropReply func() bool
}

func newEventService(dir string, cfg config, client *tls.Config) (*eventService, error) {
	service := &eventService{
		id: cfg.ID, socketPath: filepath.Join(dir, "event-control", "events.sock"),
		receive: map[string]bool{}, sendTo: map[string]bool{}, peers: map[string]*eventPeer{},
		inbound: map[string]net.Conn{}, localSlots: make(chan struct{}, 32), remoteSlots: make(chan struct{}, 32),
		faultPath: filepath.Join(dir, "event-faults.jsonl"), client: client,
	}
	for to, address := range cfg.Peers {
		service.addPeer(to, address)
	}
	events := cfg.Events
	if events == nil {
		events = &eventConfig{}
	}
	for _, from := range events.ReceiveFrom {
		if cfg.Peers[from] == "" || service.receive[from] {
			return nil, fmt.Errorf("invalid event receiver allowlist peer %q", from)
		}
		service.receive[from] = true
	}
	for _, to := range events.SendTo {
		if cfg.Peers[to] == "" || service.sendTo[to] {
			return nil, fmt.Errorf("invalid event sender allowlist peer %q", to)
		}
		service.sendTo[to] = true
	}
	for to, address := range events.Alternates {
		peer := service.peers[to]
		if peer == nil || address == "" || address == cfg.Peers[to] {
			return nil, fmt.Errorf("invalid alternate route for %q", to)
		}
		peer.addRoute(address)
	}
	var err error
	if service.crew, err = newCrew(dir, cfg); err != nil {
		return nil, err
	}
	if len(service.receive) > 0 {
		artifactDir := filepath.Join(dir, "artifacts")
		service.receipts = filepath.Join(dir, "event-receipts")
		for _, path := range []string{artifactDir, service.receipts} {
			if err := privateDirectory(path); err != nil {
				return nil, err
			}
		}
		var err error
		service.artifacts, err = os.OpenRoot(artifactDir)
		if err != nil {
			return nil, err
		}
	}
	return service, nil
}

// controlDirectory is privateDirectory, or with shared its group may enter it as well.
func controlDirectory(path string, shared bool) error {
	if !shared {
		return privateDirectory(path)
	}
	if err := os.Mkdir(path, 0750); err != nil && !errors.Is(err, os.ErrExist) {
		return err
	}
	if err := os.Chmod(path, 0750); err != nil {
		return err
	}
	info, err := os.Lstat(path)
	if err != nil || !info.IsDir() {
		return fmt.Errorf("event control path is not a directory: %s", path)
	}
	return nil
}

// peer returns the peer named to, or nil.
func (service *eventService) peer(to string) *eventPeer {
	service.peersMu.RLock()
	defer service.peersMu.RUnlock()
	return service.peers[to]
}

// peerList is the peers at this moment.
func (service *eventService) peerList() map[string]*eventPeer {
	service.peersMu.RLock()
	defer service.peersMu.RUnlock()
	list := make(map[string]*eventPeer, len(service.peers))
	for name, peer := range service.peers {
		list[name] = peer
	}
	return list
}

// addPeer adds a peer, or updates where it is reached. An empty address is a peer that connects out only: this node
// never dials it, and reaches it on the connection it opens to us (reverseALPN).
func (service *eventService) addPeer(to, address string) (peer *eventPeer, added bool) {
	service.peersMu.Lock()
	defer service.peersMu.Unlock()
	if peer = service.peers[to]; peer != nil {
		peer.mu.Lock()
		peer.routes[0] = address
		peer.mu.Unlock()
		return peer, false
	}
	options := service.client.Clone()
	options.ServerName = to
	options.NextProtos = []string{eventALPN}
	peer = newEventPeer(service, to, address, options)
	service.peers[to] = peer
	return peer, true
}

func privateDirectory(path string) error {
	if err := os.Mkdir(path, 0700); err != nil && !errors.Is(err, os.ErrExist) {
		return err
	}
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !info.IsDir() || info.Mode().Perm()&0077 != 0 {
		return fmt.Errorf("event service requires a private directory: %s", path)
	}
	return nil
}

func newEventID() string {
	uuid := make([]byte, 16)
	rand.Read(uuid)
	uuid[6], uuid[8] = uuid[6]&0x0f|0x40, uuid[8]&0x3f|0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", uuid[:4], uuid[4:6], uuid[6:8], uuid[8:10], uuid[10:])
}

// fault records a route event durably and returns it. Faults are the feed a routing check reads.
func (service *eventService) fault(event, observed, peer, route string) routeFault {
	record := routeFault{At: time.Now().UTC().Format(time.RFC3339Nano), Event: event, Observed: observed, Peer: peer, Route: route}
	line, _ := json.Marshal(record)
	service.faultMu.Lock()
	service.faultCount++
	file, err := os.OpenFile(service.faultPath, os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0600)
	if err == nil {
		_, err = file.Write(append(line, '\n'))
		if err == nil {
			err = file.Sync()
		}
		if closeErr := file.Close(); err == nil {
			err = closeErr
		}
	}
	service.faultMu.Unlock()
	if err != nil {
		log.Printf("route fault not recorded: %v: %s", err, line)
	}
	if service.changed != nil {
		service.changed()
	}
	return record
}

type eventStatus struct {
	Faults int               `json:"faults"`
	Broken map[string]string `json:"broken,omitempty"`
}

func (service *eventService) status() eventStatus {
	service.faultMu.Lock()
	status := eventStatus{Faults: service.faultCount}
	service.faultMu.Unlock()
	for to, peer := range service.peerList() {
		if broken := peer.brokenReason(); broken != "" {
			if status.Broken == nil {
				status.Broken = map[string]string{}
			}
			status.Broken[to] = broken
		}
	}
	return status
}

// closeInbound ends a peer's connection to this node, as the peer's own exit would.
func (service *eventService) closeInbound(peer string) {
	service.inMu.Lock()
	if conn := service.inbound[peer]; conn != nil {
		conn.Close()
		delete(service.inbound, peer)
	}
	service.inMu.Unlock()
}

// bind connects to every peer once. A peer that is not there yet connects to us when it starts.
func (service *eventService) bind() {
	for _, peer := range service.peerList() {
		go peer.ensure()
	}
}

// broadcast tells every other peer what this node found about its route to one of them.
func (service *eventService) broadcast(state, route string) {
	n := notice{State: state, Route: route}
	if service.report != nil {
		r := service.report()
		n.Report = &r
	}
	for name, peer := range service.peerList() {
		if name != route {
			go peer.notify(n)
		}
	}
}

func (service *eventService) start() error {
	if len(service.sendTo) == 0 && service.crew == nil {
		return nil
	}
	// Place the control socket in a private directory before it becomes reachable. With crew events the node's crew
	// daemons run as their own users, so the mesh's group may reach it too; nobody else may.
	shared := service.crew != nil
	if err := controlDirectory(filepath.Dir(service.socketPath), shared); err != nil {
		return err
	}
	if info, err := os.Lstat(service.socketPath); err == nil {
		if info.Mode()&os.ModeSocket == 0 {
			return fmt.Errorf("event control path is not a socket")
		}
		conn, dialErr := net.Dial("unix", service.socketPath)
		if dialErr == nil {
			conn.Close()
			return fmt.Errorf("event control socket already in use")
		}
		if !errors.Is(dialErr, syscall.ECONNREFUSED) {
			return dialErr
		}
		current, err := os.Lstat(service.socketPath)
		if err != nil || !os.SameFile(info, current) {
			return fmt.Errorf("event control socket changed during startup")
		}
		if err = os.Remove(service.socketPath); err != nil {
			return err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: service.socketPath, Net: "unix"})
	if err != nil {
		return err
	}
	if shared {
		if err := os.Chmod(service.socketPath, 0660); err != nil {
			listener.Close()
			return err
		}
	}
	service.listener = listener
	go service.acceptLocal(listener)
	return nil
}

func (service *eventService) acceptLocal(listener *net.UnixListener) {
	for {
		conn, err := listener.AcceptUnix()
		if err != nil {
			return
		}
		select {
		case service.localSlots <- struct{}{}:
			go func() {
				defer func() { <-service.localSlots }()
				service.submit(conn)
			}()
		default:
			conn.Close()
		}
	}
}

func scanEvent(conn net.Conn) *bufio.Scanner {
	scan := bufio.NewScanner(conn)
	scan.Buffer(make([]byte, 512), eventFrameLimit)
	return scan
}

func (service *eventService) submit(conn net.Conn) {
	defer conn.Close()
	in := scanEvent(conn)
	out := json.NewEncoder(conn)
	if !in.Scan() {
		return
	}
	var request submitEvent
	if json.Unmarshal(in.Bytes(), &request) != nil {
		out.Encode(submitResult{Error: "invalid_event"})
		return
	}
	if request.Kind == "crew.event" || request.Kind == "crew.log" {
		out.Encode(service.submitCrew(request))
		return
	}
	peer := service.peer(request.To)
	if peer == nil || !service.sendTo[request.To] {
		out.Encode(submitResult{Error: "peer_not_allowed"})
		return
	}
	if request.Kind == "route.restore" {
		out.Encode(peer.restore(request.Evidence))
		return
	}
	if request.Kind != "artifact.verify" || !request.valid() {
		out.Encode(submitResult{Error: "invalid_event"})
		return
	}
	out.Encode(peer.request(request.eventRequest))
}

func (service *eventService) close() {
	if service.listener != nil {
		service.listener.Close()
	}
	for _, peer := range service.peerList() {
		peer.close()
	}
	service.inMu.Lock()
	service.closed = true
	for from, conn := range service.inbound {
		conn.Close()
		delete(service.inbound, from)
	}
	service.inMu.Unlock()
	if service.artifacts != nil {
		service.artifacts.Close()
	}
}

// serve answers one peer's connection to this node. The receiver stamps each event in and out.
func (service *eventService) serve(conn net.Conn, from string) {
	select {
	case service.remoteSlots <- struct{}{}:
		defer func() { <-service.remoteSlots }()
	default:
		return
	}
	// A peer keeps one connection to this node, so a new one supersedes the last.
	service.inMu.Lock()
	if service.closed {
		service.inMu.Unlock()
		conn.Close()
		return
	}
	if previous := service.inbound[from]; previous != nil {
		previous.Close()
	}
	service.inbound[from] = conn
	service.inMu.Unlock()
	defer func() {
		service.inMu.Lock()
		if service.inbound[from] == conn {
			delete(service.inbound, from)
		}
		service.inMu.Unlock()
	}()
	if service.arrived != nil {
		service.arrived(from)
	}
	in := scanEvent(conn)
	out := json.NewEncoder(conn)
	for in.Scan() {
		arrived := time.Now()
		var request eventRequest
		if json.Unmarshal(in.Bytes(), &request) != nil || !request.valid() {
			return
		}
		var result eventResult
		switch {
		case request.Kind == "crew.event" || request.Kind == "crew.log":
			if service.crew == nil {
				result = eventResult{Kind: "crew.result", ID: request.ID, Source: from, Recipient: service.id, Disposition: "crew_not_configured"}
			} else {
				result = service.crew.handle(from, request)
			}
		case request.Kind == "route.notice":
			result = eventResult{Kind: "notice.result", ID: request.ID, Source: from, Recipient: service.id}
			if request.Notice.State == "joined" {
				if service.joined != nil {
					service.joined(from, *request.Notice)
				}
			} else if request.Notice.State == "ended" {
				if service.ended != nil {
					service.ended(from, request.Notice.Stream)
				}
			} else if service.noticed != nil {
				service.noticed(from, *request.Notice)
			}
		case service.receive[from]:
			result = service.handle(from, request)
		default:
			result = eventResult{Kind: "artifact.result", ID: request.ID, Source: from, Recipient: service.id,
				SHA256: request.Digest, Disposition: "not_allowed"}
		}
		if service.dropReply != nil && request.Kind != "route.notice" && service.dropReply() {
			return
		}
		result.ResidenceUS = max(1, time.Since(arrived).Microseconds())
		if out.Encode(result) != nil {
			return
		}
	}
}

func (service *eventService) handle(from string, event eventRequest) eventResult {
	result := eventResult{Kind: "artifact.result", ID: event.ID, Source: from, Recipient: service.id, SHA256: event.Digest}
	identity := sha256.Sum256([]byte(from + "/" + event.ID))
	path := filepath.Join(service.receipts, hex.EncodeToString(identity[:])+".json")
	lock := &service.eventLocks[int(identity[0])%len(service.eventLocks)]
	lock.Lock()
	defer lock.Unlock()
	if current, err := os.ReadFile(path); err == nil {
		var stored eventResult
		if json.Unmarshal(current, &stored) != nil || stored.ID != event.ID || stored.Kind != result.Kind ||
			stored.Source != from || stored.Recipient != service.id {
			result.Disposition = "unconfirmed"
		} else if stored.SHA256 != event.Digest {
			result.Disposition = "conflict"
		} else if syncDirectory(service.receipts) == nil {
			if event.Kind == "artifact.verify" {
				// The event arrived twice. It acts once; the repeat is evidence of a route fault.
				stored.Repeat = true
				service.fault(event.ID, "repeat:artifact.verify", from, "")
			}
			return stored
		} else {
			result.Disposition = "unconfirmed"
		}
		return result
	} else if !errors.Is(err, os.ErrNotExist) {
		result.Disposition = "unconfirmed"
		return result
	}
	if event.Kind == "artifact.result.read" {
		result.Disposition = "unknown"
		return result
	}

	started := time.Now()
	result.Disposition = service.verify(event.Digest)
	result.ActionUS = time.Since(started).Microseconds()
	result.ObservedAt = time.Now().UTC().Format(time.RFC3339Nano)
	if err := persistResult(service.receipts, path, result); err != nil {
		result.Disposition = "unconfirmed"
		result.ObservedAt = ""
	}
	return result
}

func (service *eventService) verify(digest string) string {
	// Only regular, bounded, content-addressed artifact files under the local root.
	stat, err := service.artifacts.Lstat(digest)
	if errors.Is(err, os.ErrNotExist) {
		return "missing"
	}
	if err != nil || !stat.Mode().IsRegular() {
		return "unreadable"
	}
	if stat.Size() > maxArtifactBytes {
		return "refused"
	}
	file, err := service.artifacts.Open(digest)
	if err != nil {
		return "unreadable"
	}
	defer file.Close()
	stat, err = file.Stat()
	if err != nil || !stat.Mode().IsRegular() {
		return "unreadable"
	}
	hash := sha256.New()
	n, err := io.Copy(hash, io.LimitReader(file, maxArtifactBytes+1))
	if err != nil {
		return "unreadable"
	}
	if stat.Size() > maxArtifactBytes || n > maxArtifactBytes {
		return "refused"
	}
	if hex.EncodeToString(hash.Sum(nil)) != digest {
		return "mismatch"
	}
	return "verified"
}

func syncDirectory(dir string) error {
	file, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer file.Close()
	return file.Sync()
}

func persistResult(dir, path string, result eventResult) error {
	file, err := os.CreateTemp(dir, ".receipt-")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	err = json.NewEncoder(file).Encode(result)
	if err == nil {
		err = file.Sync()
	}
	if closeErr := file.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	if err := os.Link(file.Name(), path); err != nil {
		return err
	}
	return syncDirectory(dir)
}

func control(dir string, request submitEvent) (submitResult, error) {
	var result submitResult
	conn, err := net.Dial("unix", filepath.Join(dir, "event-control", "events.sock"))
	if err != nil {
		return result, err
	}
	defer conn.Close()
	if err := json.NewEncoder(conn).Encode(request); err != nil {
		return result, fmt.Errorf("local submission failed: %w", err)
	}
	in := scanEvent(conn)
	if !in.Scan() {
		return result, fmt.Errorf("the daemon closed the control connection without a reply")
	}
	if err := json.Unmarshal(in.Bytes(), &result); err != nil {
		return result, fmt.Errorf("invalid local event response")
	}
	return result, json.NewEncoder(os.Stdout).Encode(result)
}

func eventCommand(dir, to, id, digest string) error {
	request := submitEvent{To: to, eventRequest: eventRequest{Kind: "artifact.verify", ID: id, Digest: digest}}
	if !nodeName.MatchString(to) || !request.valid() {
		return fmt.Errorf("event requires a peer name, UUID, and artifact SHA-256")
	}
	result, err := control(dir, request)
	if err != nil {
		return err
	}
	if result.Error != "" {
		return errors.New(result.Error)
	}
	if result.Result == nil {
		return fmt.Errorf("invalid local event response")
	}
	if result.Result.Disposition != "verified" {
		return errors.New(result.Result.Disposition)
	}
	return nil
}

func restoreCommand(dir, to, evidence string) error {
	if !nodeName.MatchString(to) || strings.TrimSpace(evidence) == "" {
		return fmt.Errorf("route restore requires a peer name and evidence of the repair")
	}
	result, err := control(dir, submitEvent{To: to, Evidence: evidence, eventRequest: eventRequest{Kind: "route.restore"}})
	if err != nil {
		return err
	}
	if result.Error != "" {
		return errors.New(result.Error)
	}
	return nil
}
