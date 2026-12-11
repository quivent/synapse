package main

import (
	"bufio"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"os/exec"
	"strings"
	"sync"
	"time"
)

// Forwarding carries a daemon's own connection over the mesh, so fleet daemons reach each other's services through
// links we own instead of a public edge. A node declares the local services it offers its peers, and the local
// ports that lead to a peer's service. Each forwarded connection is its own TLS connection on the mesh port, under
// its own protocol name, so the kernel's flow control and one-try rule apply to it directly. When the mesh finds a
// peer gone, every stream with that peer closes at that moment, on both sides: the daemon on top learns from the
// event, and reconnects when the route is back.
//
// A stream's own end is an event on the held link too. The dialing node names each stream; when the serving node's
// side of it ends, for any reason, it tells the dialer on the link the two already hold ("ended"), and the dialer
// closes its side. A stream that only the serving side writes to (an event stream) is otherwise never found gone by
// the dialer: no send of its own finds the route, and a network that drops an idle flow sends no reset. 2026-12-09:
// cobalt's side of push → sync's stream ended at the first push after a quiet spell; jay-mac's side stayed open, and
// sync heard no push for two hours.

// A node whose forwarded connections are all held refuses the next one: the process stays alive, and every forward
// on it is reset. That is an event, heard at the refusal that finds it full (never by a probe): it is logged, recorded
// as a route fault, published in status.json (forward.full_since, forward.refused), and handed to the declared
// hearer (forward.heard, a command run once per full spell with the event as JSON in place of "{event}"). The first
// release after it is the event that the node has room again. 2026-12-11: jay-mac's forwards were all refused for
// half an hour (08:50-09:19 UTC) and nothing said so; streams whose readers had left were still held.

const (
	streamALPN     = "relay-mesh-stream/1"
	streamCapacity = 512 // open forwarded connections per node, declared; forward.capacity overrides it
)

// forwardOptions is the node's declaration about its forwarded connections (config "forward").
type forwardOptions struct {
	Capacity int      `json:"capacity,omitempty"`
	Heard    []string `json:"heard,omitempty"` // the command that hears a full node: argv, "{event}" replaced
}

type serviceConfig struct {
	Address string   `json:"address"`         // a loopback address on this node
	Peers   []string `json:"peers,omitempty"` // empty: every mesh peer
}

type forwardConfig struct {
	Listen  string `json:"listen"` // a loopback address on this node
	Peer    string `json:"peer"`
	Service string `json:"service"`
}

type forwarder struct {
	m         *mesh
	services  map[string]serviceConfig
	forwards  []forwardConfig
	slots     chan struct{}
	mu        sync.Mutex
	streams   map[string]map[net.Conn]struct{} // peer -> open connections, both ends
	dialed    map[string][]net.Conn            // peer + "/" + stream -> the connections of a stream this node opened
	listeners []net.Listener
	closed    bool
	capacity  int
	heard     []string
	fullSince time.Time // zero while there is room
	refused   int       // connections refused for want of room, since this node started
}

func loopback(address string) bool {
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return false
	}
	ip := net.ParseIP(host)
	return host == "localhost" || ip != nil && ip.IsLoopback()
}

func newForwarder(m *mesh, cfg config) (*forwarder, error) {
	capacity := streamCapacity
	var heard []string
	if cfg.Forward != nil {
		if cfg.Forward.Capacity < 0 || len(cfg.Forward.Heard) > 0 && cfg.Forward.Heard[0] == "" {
			return nil, fmt.Errorf("invalid forward declaration")
		}
		if cfg.Forward.Capacity > 0 {
			capacity = cfg.Forward.Capacity
		}
		heard = cfg.Forward.Heard
	}
	f := &forwarder{m: m, services: map[string]serviceConfig{}, slots: make(chan struct{}, capacity),
		streams: map[string]map[net.Conn]struct{}{}, dialed: map[string][]net.Conn{}, capacity: capacity, heard: heard}
	for name, service := range cfg.Services {
		if !nodeName.MatchString(name) || !loopback(service.Address) {
			return nil, fmt.Errorf("service %q must name a loopback address", name)
		}
		// A service may name any member, including one learned from a join after this node started.
		for _, peer := range service.Peers {
			if !nodeName.MatchString(peer) {
				return nil, fmt.Errorf("service %q names an invalid peer %q", name, peer)
			}
		}
		f.services[name] = service
	}
	for _, forward := range cfg.Forwards {
		// The peer may be one this node learns from a join: the forward opens to it once it is known.
		if !nodeName.MatchString(forward.Peer) || !nodeName.MatchString(forward.Service) || !loopback(forward.Listen) {
			return nil, fmt.Errorf("invalid forward to %q", forward.Peer)
		}
		f.forwards = append(f.forwards, forward)
	}
	if m.events != nil {
		m.events.ended = f.ended
	}
	return f, nil
}

// ended is a peer telling this node that a stream it served for us has ended on its side: ours closes now.
func (f *forwarder) ended(peer, stream string) {
	f.mu.Lock()
	conns := f.dialed[peer+"/"+stream]
	delete(f.dialed, peer+"/"+stream)
	f.mu.Unlock()
	for _, conn := range conns {
		conn.Close()
	}
}

func (f *forwarder) track(peer string, conns ...net.Conn) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return false
	}
	if f.streams[peer] == nil {
		f.streams[peer] = map[net.Conn]struct{}{}
	}
	for _, conn := range conns {
		f.streams[peer][conn] = struct{}{}
	}
	return true
}

func (f *forwarder) untrack(peer string, conns ...net.Conn) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, conn := range conns {
		delete(f.streams[peer], conn)
	}
}

// peerGone is the mesh finding a peer gone: every stream with it ends now.
func (f *forwarder) peerGone(peer string) {
	f.mu.Lock()
	conns := f.streams[peer]
	delete(f.streams, peer)
	f.mu.Unlock()
	for conn := range conns {
		conn.Close()
	}
}

func (f *forwarder) open() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	open := 0
	for _, conns := range f.streams {
		open += len(conns)
	}
	return open
}

// acquire takes room for one forwarded connection. Finding none is the full event (refuse); what for names the
// connection refused: the service and the peer it was for or from.
func (f *forwarder) acquire(service, peer, direction string) bool {
	select {
	case f.slots <- struct{}{}:
		return true
	default:
		f.refuse(service, peer, direction)
		return false
	}
}

// release gives the room back. The first release after the node was full is the event that it has room again.
func (f *forwarder) release() {
	<-f.slots
	f.mu.Lock()
	since := f.fullSince
	f.fullSince = time.Time{}
	refused := f.refused
	f.mu.Unlock()
	if !since.IsZero() {
		log.Printf("forward room again: full since %s, %d refused so far", since.UTC().Format(time.RFC3339), refused)
		f.m.publish()
	}
}

// refuse is a connection refused because every forwarded connection is held. The first refusal of a full spell is
// told: logged, recorded as a fault, published, and handed to the hearer. Later ones in the same spell are counted.
func (f *forwarder) refuse(service, peer, direction string) {
	f.mu.Lock()
	f.refused++
	first := f.fullSince.IsZero()
	if first {
		f.fullSince = time.Now()
	}
	refused, open := f.refused, 0
	for _, conns := range f.streams {
		open += len(conns)
	}
	f.mu.Unlock()
	if !first {
		return
	}
	event := map[string]any{"event": "relay-mesh-forward-full", "node": f.m.cfg.ID, "at": time.Now().UTC().Format(time.RFC3339Nano),
		"capacity": f.capacity, "open_connections": open, "refused": refused, "service": service, "peer": peer,
		"direction": direction, "held": f.held()}
	line, _ := json.Marshal(event)
	log.Printf("forward full: %s", line)
	if f.m.events != nil {
		f.m.events.fault("", "forward-full:"+direction+":"+service, peer, "")
	}
	f.m.publish()
	if len(f.heard) > 0 {
		go f.tell(string(line))
	}
}

// held is the open connections by peer, for the full event: where the room went.
func (f *forwarder) held() map[string]int {
	f.mu.Lock()
	defer f.mu.Unlock()
	held := map[string]int{}
	for peer, conns := range f.streams {
		if len(conns) > 0 {
			held[peer] = len(conns)
		}
	}
	return held
}

// tell hands the full event to the declared hearer, once.
func (f *forwarder) tell(event string) {
	argv := make([]string, len(f.heard))
	for i, arg := range f.heard {
		argv[i] = strings.ReplaceAll(arg, "{event}", event)
	}
	out, err := exec.Command(argv[0], argv[1:]...).CombinedOutput()
	if err != nil {
		log.Printf("forward full: the hearer failed: %v: %s", err, strings.TrimSpace(string(out)))
		return
	}
	log.Printf("forward full: told %s: %s", argv[0], strings.TrimSpace(string(out)))
}

// start opens the local ports that lead to peers' services.
func (f *forwarder) start() error {
	for _, forward := range f.forwards {
		listener, err := net.Listen("tcp", forward.Listen)
		if err != nil {
			return err
		}
		f.mu.Lock()
		f.listeners = append(f.listeners, listener)
		f.mu.Unlock()
		go f.accept(listener, forward)
	}
	return nil
}

func (f *forwarder) accept(listener net.Listener, forward forwardConfig) {
	for {
		local, err := listener.Accept()
		if err != nil {
			return
		}
		if !f.acquire(forward.Service, forward.Peer, "out") {
			local.Close()
			continue
		}
		go func() {
			defer f.release()
			f.carry(local, forward)
		}()
	}
}

// carry opens one stream to the peer's service, on the current route and then the alternate, and splices it to the
// local connection.
func (f *forwarder) carry(local net.Conn, forward forwardConfig) {
	peer := f.m.events.peer(forward.Peer)
	if peer == nil {
		local.Close() // not a member this node knows yet
		return
	}
	var remote *tls.Conn
	for _, route := range peer.order() {
		options := peer.tlsConfig.Clone()
		options.NextProtos = []string{streamALPN}
		dialer := tls.Dialer{NetDialer: &net.Dialer{Control: oneShot, KeepAlive: -1}, Config: options}
		conn, err := dialer.Dial("tcp", peer.routes[route])
		if err != nil {
			continue
		}
		if conn.(*tls.Conn).ConnectionState().NegotiatedProtocol != streamALPN {
			conn.Close()
			continue
		}
		remote = conn.(*tls.Conn)
		break
	}
	if remote == nil {
		local.Close()
		peer.unreachable() // found just in time: no route to the peer
		return
	}
	stream := newEventID()
	header, _ := json.Marshal(map[string]string{"service": forward.Service, "stream": stream})
	if _, err := remote.Write(append(header, '\n')); err != nil {
		local.Close()
		remote.Close()
		return
	}
	if !f.track(forward.Peer, local, remote) {
		local.Close()
		remote.Close()
		return
	}
	defer f.untrack(forward.Peer, local, remote)
	f.mu.Lock()
	f.dialed[forward.Peer+"/"+stream] = []net.Conn{local, remote}
	f.mu.Unlock()
	defer func() {
		f.mu.Lock()
		delete(f.dialed, forward.Peer+"/"+stream)
		f.mu.Unlock()
	}()
	splice(remote, remote, local)
}

// serve answers a peer's stream: it names a service this node offers to that peer, and is spliced to it.
func (f *forwarder) serve(conn *tls.Conn, from string) {
	if !f.acquire("", from, "in") {
		return
	}
	defer f.release()
	reader := bufio.NewReaderSize(conn, 512)
	line, err := reader.ReadSlice('\n')
	if err != nil {
		return
	}
	var header struct {
		Service string `json:"service"`
		Stream  string `json:"stream"` // named by a dialer that hears "ended"; absent from older dialers
	}
	if json.Unmarshal(line, &header) != nil {
		return
	}
	service, ok := f.services[header.Service]
	if !ok || len(service.Peers) > 0 && !contains(service.Peers, from) {
		return
	}
	local, err := net.Dial("tcp", service.Address)
	if err != nil {
		return
	}
	if !f.track(from, conn, local) {
		local.Close()
		return
	}
	defer f.untrack(from, conn, local)
	splice(reader, conn, local)
	// Its end is told to the dialer on the held link, which a dropped flow does not stop.
	if eventID.MatchString(header.Stream) {
		if peer := f.m.events.peer(from); peer != nil {
			go peer.notify(notice{State: "ended", Route: f.m.events.id, Stream: header.Stream})
		}
	}
}

func contains(list []string, value string) bool {
	for _, item := range list {
		if item == value {
			return true
		}
	}
	return false
}

type halfCloser interface{ CloseWrite() error }

// splice copies both ways. An end passes on as a half-close, so a request can finish while its reply still flows;
// a failure in either direction ends both.
func splice(aReader io.Reader, a, b net.Conn) {
	var once sync.Once
	end := func() {
		once.Do(func() {
			a.Close()
			b.Close()
		})
	}
	var wait sync.WaitGroup
	pipe := func(dst net.Conn, src io.Reader) {
		defer wait.Done()
		if _, err := io.Copy(dst, src); err != nil && !errors.Is(err, net.ErrClosed) {
			end()
			return
		}
		if closer, ok := dst.(halfCloser); ok {
			if closer.CloseWrite() == nil {
				return
			}
		}
		end()
	}
	wait.Add(2)
	go pipe(b, aReader)
	go pipe(a, b)
	wait.Wait()
	end()
}

func (f *forwarder) close() {
	f.mu.Lock()
	f.closed = true
	listeners := f.listeners
	streams := f.streams
	f.streams = map[string]map[net.Conn]struct{}{}
	f.mu.Unlock()
	for _, listener := range listeners {
		listener.Close()
	}
	for _, conns := range streams {
		for conn := range conns {
			conn.Close()
		}
	}
}

type forwardStatus struct {
	Services  map[string]serviceConfig `json:"services,omitempty"`
	Forwards  []forwardConfig          `json:"forwards,omitempty"`
	Open      int                      `json:"open"`
	Capacity  int                      `json:"capacity"`
	FullSince string                   `json:"full_since,omitempty"` // every forwarded connection is held: forwards are refused
	Refused   int                      `json:"refused,omitempty"`
}

func (f *forwarder) status() forwardStatus {
	status := forwardStatus{Services: f.services, Forwards: f.forwards, Open: f.open(), Capacity: f.capacity}
	f.mu.Lock()
	if !f.fullSince.IsZero() {
		status.FullSince = f.fullSince.UTC().Format(time.RFC3339Nano)
	}
	status.Refused = f.refused
	f.mu.Unlock()
	return status
}
