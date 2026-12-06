package main

import (
	"bufio"
	"context"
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

// Events have no deadlines. An exchange ends when the reply arrives or when the route is gone: the probe loop is the
// first noticer and closes the route's connections. A send whose outcome is unknown goes once over the declared
// alternate route; the receiver answers a repeat with its stored receipt and records a fault naming the sender, and
// the sender records a fault naming the receiver. With no route to confirm it, the peer breaks loudly until an
// operator restores it with evidence.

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
	SendTo      []string `json:"send_to"`
	ReceiveFrom []string `json:"receive_from"`
	// A second address for a send_to peer, under the same certificate name. It is taken once when the primary route
	// cannot confirm an event.
	Alternates map[string]string `json:"alternates,omitempty"`
}

type eventRequest struct {
	Kind   string `json:"kind"`
	ID     string `json:"id"`
	Digest string `json:"sha256,omitempty"`
}

// artifact.result.read is accepted from senders of the earlier version, which looked results up after an unknown
// exchange. This version resends the event instead.
func (event eventRequest) valid() bool {
	return eventID.MatchString(event.ID) && sha256ID.MatchString(event.Digest) &&
		(event.Kind == "artifact.verify" || event.Kind == "artifact.result.read")
}

type eventResult struct {
	Kind        string `json:"kind"`
	ID          string `json:"id"`
	Source      string `json:"source"`
	Recipient   string `json:"recipient"`
	SHA256      string `json:"sha256"`
	Disposition string `json:"disposition"`
	ActionUS    int64  `json:"action_us"`
	ObservedAt  string `json:"observed_at,omitempty"`
	// Stamped by the receiver on the way in and out of this exchange.
	ResidenceUS int64 `json:"residence_us,omitempty"`
	// The receiver already held this event: the reply is its stored receipt.
	Repeat bool `json:"repeat,omitempty"`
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

type eventService struct {
	id          string
	socketPath  string
	listener    *net.UnixListener
	receive     map[string]bool
	send        map[string]*eventPeer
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
	window      time.Duration // the mesh's declared rhythm: a handshake has this long, like a probe
	changed     func()        // tells the mesh its status changed
	// Exercise hook: when it returns true the receiver closes the connection instead of replying.
	dropReply func() bool
}

func newEventService(dir string, cfg config, client *tls.Config) (*eventService, error) {
	service := &eventService{
		id: cfg.ID, socketPath: filepath.Join(dir, "event-control", "events.sock"),
		receive: make(map[string]bool), send: make(map[string]*eventPeer), inbound: make(map[string]net.Conn),
		localSlots: make(chan struct{}, 32), remoteSlots: make(chan struct{}, 32),
		faultPath: filepath.Join(dir, "event-faults.jsonl"), window: cfg.Rhythm.window(),
	}
	for _, from := range cfg.Events.ReceiveFrom {
		if cfg.Peers[from] == "" || service.receive[from] {
			return nil, fmt.Errorf("invalid event receiver allowlist peer %q", from)
		}
		service.receive[from] = true
	}
	for _, to := range cfg.Events.SendTo {
		if cfg.Peers[to] == "" || service.send[to] != nil {
			return nil, fmt.Errorf("invalid event sender allowlist peer %q", to)
		}
		options := client.Clone()
		options.ServerName = to
		options.NextProtos = []string{eventALPN}
		service.send[to] = &eventPeer{to: to, from: cfg.ID, routes: []string{cfg.Peers[to]}, tlsConfig: options, window: service.window}
	}
	for to, address := range cfg.Events.Alternates {
		peer := service.send[to]
		if peer == nil || address == "" || address == cfg.Peers[to] {
			return nil, fmt.Errorf("invalid alternate route for %q", to)
		}
		peer.routes = append(peer.routes, address)
	}
	if len(service.receive) == 0 && len(service.send) == 0 {
		return nil, fmt.Errorf("event service requires a peer allowlist")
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

// fault records a route event durably and returns it. Faults are the feed a routing check reads.
func (service *eventService) fault(event, observed, peer, route string) routeFault {
	record := routeFault{At: time.Now().UTC().Format(time.RFC3339Nano), Event: event, Observed: observed, Peer: peer, Route: route}
	line, _ := json.Marshal(record)
	service.faultMu.Lock()
	defer service.faultMu.Unlock()
	if service.changed != nil {
		defer service.changed()
	}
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
	if err != nil {
		log.Printf("route fault not recorded: %v: %s", err, line)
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
	for to, peer := range service.send {
		peer.connMu.Lock()
		if peer.broken != "" {
			if status.Broken == nil {
				status.Broken = map[string]string{}
			}
			status.Broken[to] = peer.broken
		}
		peer.connMu.Unlock()
	}
	return status
}

// routeGone is the probe loop noticing that the primary route to a peer is gone. Exchanges on it end now.
func (service *eventService) routeGone(peer string) {
	if sender := service.send[peer]; sender != nil {
		sender.routeGone(0)
	}
	service.inMu.Lock()
	if conn := service.inbound[peer]; conn != nil {
		conn.Close()
		delete(service.inbound, peer)
	}
	service.inMu.Unlock()
}

func (service *eventService) start() error {
	if len(service.send) == 0 {
		return nil
	}
	// Place the control socket in a private directory before it becomes reachable.
	if err := privateDirectory(filepath.Dir(service.socketPath)); err != nil {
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
	peer := service.send[request.To]
	if peer == nil {
		out.Encode(submitResult{Error: "peer_not_allowed"})
		return
	}
	if request.Kind == "route.restore" {
		out.Encode(peer.restore(service, request.Evidence))
		return
	}
	if request.Kind != "artifact.verify" || !request.valid() {
		out.Encode(submitResult{Error: "invalid_event"})
		return
	}
	out.Encode(peer.request(service, request.eventRequest))
}

func (service *eventService) close() {
	if service.listener != nil {
		service.listener.Close()
	}
	for _, peer := range service.send {
		peer.mu.Lock()
		peer.close()
		peer.closed = true
		peer.mu.Unlock()
	}
	service.inMu.Lock()
	for from, conn := range service.inbound {
		conn.Close()
		delete(service.inbound, from)
	}
	service.inMu.Unlock()
	if service.artifacts != nil {
		service.artifacts.Close()
	}
}

func (service *eventService) serve(conn net.Conn, from string) {
	select {
	case service.remoteSlots <- struct{}{}:
		defer func() { <-service.remoteSlots }()
	default:
		return
	}
	// A sender keeps one connection per destination, so a new one supersedes the last.
	service.inMu.Lock()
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
	conn.SetDeadline(time.Time{})
	in := scanEvent(conn)
	out := json.NewEncoder(conn)
	for in.Scan() {
		arrived := time.Now()
		var request eventRequest
		if json.Unmarshal(in.Bytes(), &request) != nil || !request.valid() {
			return
		}
		result := service.handle(from, request)
		if service.dropReply != nil && service.dropReply() {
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

func routeName(route int) string {
	if route == 0 {
		return "primary"
	}
	return "alternate"
}

type eventPeer struct {
	mu        sync.Mutex // one exchange at a time
	closed    bool
	to        string
	from      string
	routes    []string // primary, then the declared alternate
	current   int
	tlsConfig *tls.Config
	window    time.Duration

	connMu    sync.Mutex // lets the probe loop end an exchange on a gone route
	broken    string
	conn      *tls.Conn
	connRoute int
	dialing   context.CancelFunc
	dialRoute int
	reader    *bufio.Scanner
	writer    *json.Encoder
}

func (peer *eventPeer) close() {
	peer.connMu.Lock()
	defer peer.connMu.Unlock()
	if peer.conn != nil {
		peer.conn.Close()
		peer.conn, peer.reader, peer.writer = nil, nil, nil
	}
}

// drop closes one connection and forgets it if it is still the current one.
func (peer *eventPeer) drop(conn *tls.Conn) {
	conn.Close()
	peer.connMu.Lock()
	defer peer.connMu.Unlock()
	if peer.conn == conn {
		peer.conn, peer.reader, peer.writer = nil, nil, nil
	}
}

func (peer *eventPeer) routeGone(route int) {
	peer.connMu.Lock()
	defer peer.connMu.Unlock()
	if peer.dialing != nil && peer.dialRoute == route {
		peer.dialing()
	}
	if peer.conn != nil && peer.connRoute == route {
		peer.conn.Close()
		peer.conn, peer.reader, peer.writer = nil, nil, nil
	}
}

// attempt sends one event over one route. sent reports whether any of it may have reached the receiver.
func (peer *eventPeer) attempt(route int, event eventRequest) (result *eventResult, roundTrip time.Duration, sent bool, observed string) {
	peer.connMu.Lock()
	if peer.conn != nil && peer.connRoute != route {
		peer.conn.Close()
		peer.conn, peer.reader, peer.writer = nil, nil, nil
	}
	conn, reader, writer := peer.conn, peer.reader, peer.writer
	peer.connMu.Unlock()
	if conn != nil && !idle(conn) {
		peer.drop(conn)
		conn = nil
	}
	if conn == nil {
		// The connect is one SYN; the handshake gets the mesh's declared window, the same rule a probe meets.
		ctx, cancel := context.WithTimeout(context.Background(), peer.window)
		peer.connMu.Lock()
		peer.dialing, peer.dialRoute = cancel, route
		peer.connMu.Unlock()
		dialer := tls.Dialer{NetDialer: &net.Dialer{Control: oneShot, KeepAlive: -1}, Config: peer.tlsConfig}
		raw, err := dialer.DialContext(ctx, "tcp", peer.routes[route])
		peer.connMu.Lock()
		peer.dialing = nil
		peer.connMu.Unlock()
		cancel()
		if err != nil {
			return nil, 0, false, "unreachable"
		}
		conn = raw.(*tls.Conn)
		if conn.ConnectionState().NegotiatedProtocol != eventALPN {
			conn.Close()
			return nil, 0, false, "protocol-unavailable"
		}
		reader, writer = scanEvent(conn), json.NewEncoder(conn)
		peer.connMu.Lock()
		peer.conn, peer.connRoute, peer.reader, peer.writer = conn, route, reader, writer
		peer.connMu.Unlock()
	}

	started := time.Now()
	if writer.Encode(event) != nil || !reader.Scan() {
		peer.drop(conn)
		return nil, 0, true, "unknown-send"
	}
	roundTrip = time.Since(started)
	var reply eventResult
	if json.Unmarshal(reader.Bytes(), &reply) != nil || reply.Kind != "artifact.result" || reply.ID != event.ID ||
		reply.SHA256 != event.Digest || reply.Source != peer.from || reply.Recipient != peer.to {
		peer.drop(conn)
		return nil, 0, true, "protocol-fault"
	}
	return &reply, roundTrip, true, ""
}

func (peer *eventPeer) request(service *eventService, event eventRequest) submitResult {
	// One persistent connection per destination. Concurrent local callers can use other peers immediately, while a
	// busy peer returns backpressure.
	if !peer.mu.TryLock() {
		return submitResult{Error: "peer_busy"}
	}
	defer peer.mu.Unlock()
	if peer.closed {
		return submitResult{Error: "peer_closed"}
	}
	peer.connMu.Lock()
	broken := peer.broken
	peer.connMu.Unlock()
	if broken != "" {
		return submitResult{Error: "route_broken", Broken: broken}
	}

	var faults []routeFault
	note := func(route int, observed string) {
		faults = append(faults, service.fault(event.ID, observed, peer.to, routeName(route)))
	}
	order := []int{peer.current}
	if len(peer.routes) > 1 {
		order = append(order, 1-peer.current)
	}
	unknown := false
	for _, route := range order {
		result, roundTrip, sent, observed := peer.attempt(route, event)
		if result == nil {
			note(route, observed)
			unknown = unknown || sent
			continue
		}
		// The route that confirmed carries the next event.
		peer.current = route
		if result.Repeat {
			note(route, "repeat:artifact.result")
		}
		reply := submitResult{Result: result, Route: routeName(route), RequestUS: roundTrip.Microseconds(), Faults: faults}
		if result.ResidenceUS > 0 {
			reply.WireUS = max(0, reply.RequestUS-result.ResidenceUS)
		}
		return reply
	}
	if !unknown {
		// Nothing was sent on any route: the event certainly did not arrive.
		return submitResult{Error: "peer_unavailable", Faults: faults}
	}
	if len(peer.routes) == 1 {
		note(0, "no-alternate-declared")
	}
	peer.connMu.Lock()
	peer.broken = "event " + event.ID + " was sent and no route confirmed it"
	broken = peer.broken
	peer.connMu.Unlock()
	if service.changed != nil {
		service.changed()
	}
	return submitResult{Error: "route_broken", Broken: broken, Faults: faults}
}

func (peer *eventPeer) restore(service *eventService, evidence string) submitResult {
	if strings.TrimSpace(evidence) == "" {
		return submitResult{Error: "evidence_required"}
	}
	peer.mu.Lock()
	defer peer.mu.Unlock()
	peer.connMu.Lock()
	defer peer.connMu.Unlock()
	if peer.broken == "" {
		return submitResult{Error: "route_not_broken"}
	}
	peer.broken = ""
	return submitResult{Faults: []routeFault{service.fault("", "restored: "+evidence, peer.to, "")}}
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
