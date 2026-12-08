package main

import (
	"crypto/tls"
	"encoding/json"
	"errors"
	"net"
	"strings"
	"sync"
	"time"
)

// An eventPeer is this node's side of every route to one peer: the primary address and, if declared, an alternate.
// Each route holds at most one connection, shared by every event to that peer.
type eventPeer struct {
	service   *eventService
	to        string
	tlsConfig *tls.Config

	mu      sync.Mutex
	routes  []string
	links   []*eventLink
	dialing []*dial
	current int
	broken  string
	closed  bool
}

type dial struct {
	done chan struct{}
	link *eventLink
	err  error
}

// An eventLink is one held connection. Its reader delivers each reply to the event waiting for it, and its close to
// every event still waiting, the moment either happens.
type eventLink struct {
	peer  *eventPeer
	route int
	conn  *tls.Conn
	write sync.Mutex

	mu      sync.Mutex
	waiting map[string]chan []byte
	done    bool
}

var (
	errPeerClosed = errors.New("peer closed")
	// The peer connects out only: this node reaches it on the connection it opens to us, never by dialing.
	errConnectsToUs = errors.New("connects-to-us")
)

func newEventPeer(service *eventService, to, address string, options *tls.Config) *eventPeer {
	peer := &eventPeer{service: service, to: to, tlsConfig: options}
	peer.addRoute(address)
	return peer
}

func (peer *eventPeer) addRoute(address string) {
	peer.routes = append(peer.routes, address)
	peer.links = append(peer.links, nil)
	peer.dialing = append(peer.dialing, nil)
}

func routeName(route int) string {
	if route == 0 {
		return "primary"
	}
	return "alternate"
}

func (peer *eventPeer) brokenReason() string {
	peer.mu.Lock()
	defer peer.mu.Unlock()
	return peer.broken
}

// up reports whether any route to the peer holds a connection.
func (peer *eventPeer) up() bool {
	peer.mu.Lock()
	defer peer.mu.Unlock()
	for _, link := range peer.links {
		if link != nil {
			return true
		}
	}
	return false
}

// link returns the held connection for a route, connecting once if there is none. Concurrent events share one
// connect and its outcome.
func (peer *eventPeer) link(route int) (*eventLink, error) {
	peer.mu.Lock()
	if peer.closed {
		peer.mu.Unlock()
		return nil, errPeerClosed
	}
	if link := peer.links[route]; link != nil {
		peer.mu.Unlock()
		return link, nil
	}
	if pending := peer.dialing[route]; pending != nil {
		peer.mu.Unlock()
		<-pending.done
		return pending.link, pending.err
	}
	address := peer.routes[route]
	if address == "" {
		peer.mu.Unlock()
		return nil, errConnectsToUs
	}
	pending := &dial{done: make(chan struct{})}
	peer.dialing[route] = pending
	peer.mu.Unlock()

	pending.link, pending.err = peer.connect(route, address)
	peer.mu.Lock()
	peer.dialing[route] = nil
	if pending.link != nil && peer.closed {
		pending.link.conn.Close()
		pending.link, pending.err = nil, errPeerClosed
	}
	if pending.link != nil {
		peer.links[route] = pending.link
	}
	peer.mu.Unlock()
	close(pending.done)
	if pending.link != nil {
		go pending.link.read()
		peer.linkedUp(route)
		if peer.service.linked != nil {
			peer.service.linked(peer.to, true)
		}
	}
	return pending.link, pending.err
}

// linkedUp is the event that follows a broken route: a fresh link to the peer is its route back, so the broken mark
// clears with that link as the evidence, and senders send the same event IDs again (the receiver answers a repeat
// with its receipt). Events trigger next events; an operator restore stays for a route that returns some other way.
func (peer *eventPeer) linkedUp(route int) {
	peer.mu.Lock()
	broken := peer.broken
	peer.broken = ""
	peer.mu.Unlock()
	if broken == "" {
		return
	}
	peer.service.fault("", "restored: route "+routeName(route)+" linked again after: "+broken, peer.to, routeName(route))
	if peer.service.changed != nil {
		peer.service.changed()
	}
}

// adopt makes a connection the peer opened to us (reverseALPN) this node's link to it, and reads it until it ends.
// A connect-out-only node is reached this way.
func (peer *eventPeer) adopt(conn *tls.Conn) {
	link := &eventLink{peer: peer, route: 0, conn: conn, waiting: map[string]chan []byte{}}
	peer.mu.Lock()
	if peer.closed {
		peer.mu.Unlock()
		return
	}
	previous := peer.links[0]
	peer.links[0] = link
	peer.mu.Unlock()
	if previous != nil {
		previous.end()
	}
	peer.linkedUp(0)
	if peer.service.linked != nil {
		peer.service.linked(peer.to, true)
	}
	link.read()
}

// connect is one SYN, and a connection whose bytes go unacknowledged fails after one try (see oneShot). There is no
// deadline: the kernel's answer is the event.
func (peer *eventPeer) connect(route int, address string) (*eventLink, error) {
	dialer := tls.Dialer{NetDialer: &net.Dialer{Control: oneShot, KeepAlive: -1}, Config: peer.tlsConfig}
	raw, err := dialer.Dial("tcp", address)
	if err != nil {
		return nil, err
	}
	conn := raw.(*tls.Conn)
	if conn.ConnectionState().NegotiatedProtocol != eventALPN {
		conn.Close()
		return nil, errors.New("protocol-unavailable")
	}
	return &eventLink{peer: peer, route: route, conn: conn, waiting: map[string]chan []byte{}}, nil
}

func (link *eventLink) read() {
	scan := scanEvent(link.conn)
	for scan.Scan() {
		frame := append([]byte(nil), scan.Bytes()...)
		var head struct {
			ID string `json:"id"`
		}
		if json.Unmarshal(frame, &head) != nil {
			break
		}
		link.mu.Lock()
		reply := link.waiting[head.ID]
		delete(link.waiting, head.ID)
		link.mu.Unlock()
		if reply == nil {
			link.peer.service.fault(head.ID, "protocol-fault:unrequested-reply", link.peer.to, routeName(link.route))
			break
		}
		reply <- frame
	}
	link.end()
}

// end closes the connection and tells every waiting event at once.
func (link *eventLink) end() {
	link.conn.Close()
	link.mu.Lock()
	if link.done {
		link.mu.Unlock()
		return
	}
	link.done = true
	waiting := link.waiting
	link.waiting = nil
	link.mu.Unlock()
	for _, reply := range waiting {
		close(reply)
	}
	link.peer.lost(link)
}

// lost forgets a closed connection. When no route to the peer holds one, this node has found the route gone.
func (peer *eventPeer) lost(link *eventLink) {
	peer.mu.Lock()
	if peer.links[link.route] == link {
		peer.links[link.route] = nil
	}
	closed := peer.closed
	peer.mu.Unlock()
	if !closed && !peer.up() && peer.service.linked != nil {
		peer.service.linked(peer.to, false)
	}
}

// exchange sends one event over one route and waits for its reply or the connection's end. sent reports whether any
// of it may have reached the receiver.
func (peer *eventPeer) exchange(route int, event eventRequest) (reply []byte, roundTrip time.Duration, sent bool, observed string) {
	frame, err := json.Marshal(event)
	if err != nil {
		return nil, 0, false, "invalid"
	}
	frame = append(frame, '\n')
	for range 2 { // a connection can close between being found and being used; that one is replaced, unsent
		link, err := peer.link(route)
		if err != nil {
			if errors.Is(err, errPeerClosed) {
				return nil, 0, false, "closed"
			}
			if err.Error() == "protocol-unavailable" {
				return nil, 0, false, "protocol-unavailable"
			}
			// Found just in time: the route is not there.
			peer.unreachable()
			return nil, 0, false, "unreachable"
		}
		wait := make(chan []byte, 1)
		link.mu.Lock()
		if link.done {
			link.mu.Unlock()
			continue
		}
		if _, busy := link.waiting[event.ID]; busy {
			link.mu.Unlock()
			return nil, 0, false, "event-in-flight"
		}
		link.waiting[event.ID] = wait
		link.mu.Unlock()
		link.write.Lock()
		started := time.Now()
		_, err = link.conn.Write(frame)
		link.write.Unlock()
		if err != nil {
			link.end()
			return nil, 0, true, "unknown-send"
		}
		reply, ok := <-wait
		if !ok {
			return nil, 0, true, "unknown-send"
		}
		return reply, time.Since(started), true, ""
	}
	return nil, 0, false, "unreachable"
}

// unreachable is a real send finding no route at all. If the peer held no connection either, it is gone.
func (peer *eventPeer) unreachable() {
	if !peer.up() && peer.service.linked != nil {
		peer.service.linked(peer.to, false)
	}
}

func (peer *eventPeer) endLink(route int) {
	peer.mu.Lock()
	link := peer.links[route]
	peer.mu.Unlock()
	if link != nil {
		link.end()
	}
}

func (peer *eventPeer) order() []int {
	peer.mu.Lock()
	defer peer.mu.Unlock()
	order := []int{peer.current}
	if len(peer.routes) > 1 {
		order = append(order, 1-peer.current)
	}
	return order
}

// ensure holds a connection to the peer: on the current route, else the alternate. It runs when this node starts
// and when the peer connects to us.
func (peer *eventPeer) ensure() {
	if peer.up() {
		return
	}
	for _, route := range peer.order() {
		if _, err := peer.link(route); err == nil {
			return
		}
	}
}

func (peer *eventPeer) ran(roundTrip time.Duration, residenceUS int64) {
	if peer.service.ran != nil {
		peer.service.ran(peer.to, roundTrip, time.Duration(residenceUS)*time.Microsecond)
	}
}

// request sends an action event to the peer and returns what the receiver did.
func (peer *eventPeer) request(event eventRequest) submitResult {
	service := peer.service
	peer.mu.Lock()
	closed, broken := peer.closed, peer.broken
	peer.mu.Unlock()
	if closed {
		return submitResult{Error: "peer_closed"}
	}
	if broken != "" {
		return submitResult{Error: "route_broken", Broken: broken}
	}

	var faults []routeFault
	note := func(route int, observed string) {
		faults = append(faults, service.fault(event.ID, observed, peer.to, routeName(route)))
	}
	order := peer.order()
	unknown := false
	for _, route := range order {
		raw, roundTrip, sent, observed := peer.exchange(route, event)
		if observed == "event-in-flight" {
			return submitResult{Error: "event_in_flight"}
		}
		if raw == nil {
			note(route, observed)
			unknown = unknown || sent
			continue
		}
		var result eventResult
		if json.Unmarshal(raw, &result) != nil || result.Kind != "artifact.result" || result.ID != event.ID ||
			result.SHA256 != event.Digest || result.Source != service.id || result.Recipient != peer.to {
			peer.endLink(route)
			note(route, "protocol-fault")
			unknown = true
			continue
		}
		// The route that confirmed carries the next event.
		peer.mu.Lock()
		peer.current = route
		peer.mu.Unlock()
		peer.ran(roundTrip, result.ResidenceUS)
		if result.Repeat {
			note(route, "repeat:artifact.result")
		}
		reply := submitResult{Result: &result, Route: routeName(route), RequestUS: roundTrip.Microseconds(), Faults: faults}
		if result.ResidenceUS > 0 {
			reply.WireUS = max(0, reply.RequestUS-result.ResidenceUS)
		}
		return reply
	}
	if !unknown {
		// Nothing was sent on any route: the event certainly did not arrive.
		return submitResult{Error: "peer_unavailable", Faults: faults}
	}
	if len(order) == 1 {
		note(0, "no-alternate-declared")
	}
	peer.mu.Lock()
	peer.broken = "event " + event.ID + " was sent and no route confirmed it"
	broken = peer.broken
	peer.mu.Unlock()
	if service.changed != nil {
		service.changed()
	}
	return submitResult{Error: "route_broken", Broken: broken, Faults: faults}
}

// notify tells the peer what this node found, and reports whether it arrived. A notice that cannot be delivered is
// itself a route found gone.
func (peer *eventPeer) notify(n notice) bool {
	event := eventRequest{Kind: "route.notice", ID: newEventID(), Notice: &n}
	for _, route := range peer.order() {
		raw, roundTrip, _, _ := peer.exchange(route, event)
		var result eventResult
		if raw != nil && json.Unmarshal(raw, &result) == nil && result.Kind == "notice.result" && result.ID == event.ID {
			peer.ran(roundTrip, result.ResidenceUS)
			return true
		}
	}
	return false
}

// notifyHeld sends a notice only on a connection already held, never dialing for it: a join announcement must not
// open a route of its own (a receiver keeps one connection per peer, and a new one replaces the one in use).
func (peer *eventPeer) notifyHeld(n notice) bool {
	event := eventRequest{Kind: "route.notice", ID: newEventID(), Notice: &n}
	for _, route := range peer.order() {
		peer.mu.Lock()
		held := peer.links[route] != nil
		peer.mu.Unlock()
		if !held {
			continue
		}
		raw, roundTrip, _, _ := peer.exchange(route, event)
		var result eventResult
		if raw != nil && json.Unmarshal(raw, &result) == nil && result.Kind == "notice.result" && result.ID == event.ID {
			peer.ran(roundTrip, result.ResidenceUS)
			return true
		}
	}
	return false
}

func (peer *eventPeer) restore(evidence string) submitResult {
	if strings.TrimSpace(evidence) == "" {
		return submitResult{Error: "evidence_required"}
	}
	peer.mu.Lock()
	if peer.broken == "" {
		peer.mu.Unlock()
		return submitResult{Error: "route_not_broken"}
	}
	peer.broken = ""
	peer.mu.Unlock()
	return submitResult{Faults: []routeFault{peer.service.fault("", "restored: "+evidence, peer.to, "")}}
}

func (peer *eventPeer) close() {
	peer.mu.Lock()
	peer.closed = true
	links := append([]*eventLink(nil), peer.links...)
	peer.mu.Unlock()
	for _, link := range links {
		if link != nil {
			link.end()
		}
	}
}
