package main

import (
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

const testSource, testRecipient = "portico-test", "nautilus-test"

// node is one mesh daemon on loopback, wired as run() wires it.
type node struct {
	m        *mesh
	listener net.Listener
	serving  sync.WaitGroup
}

func startNode(t *testing.T, dir string, cfg config, cert tls.Certificate, trust *x509.CertPool, listener net.Listener) *node {
	t.Helper()
	client := &tls.Config{Certificates: []tls.Certificate{cert}, RootCAs: trust, MinVersion: tls.VersionTLS13}
	m, err := newMesh(dir, cfg, client)
	if err != nil {
		t.Fatal(err)
	}
	n := &node{m: m, listener: listener}
	if listener != nil {
		n.accept(listener)
	}
	return n
}

func (n *node) accept(listener net.Listener) {
	n.serving.Add(1)
	go func() {
		defer n.serving.Done()
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			n.serving.Add(1)
			go func() { defer n.serving.Done(); n.m.serve(conn.(*tls.Conn)) }()
		}
	}()
}

// stop is the daemon exiting: its listener and every connection close.
func (n *node) stop() {
	if n.listener != nil {
		n.listener.Close()
	}
	n.m.events.close()
	n.serving.Wait()
}

func listen(t *testing.T, cert tls.Certificate, trust *x509.CertPool, address string) net.Listener {
	t.Helper()
	server := &tls.Config{Certificates: []tls.Certificate{cert}, ClientCAs: trust, ClientAuth: tls.RequireAndVerifyClientCert,
		MinVersion: tls.VersionTLS13, NextProtos: []string{eventALPN, streamALPN, reverseALPN}}
	listener, err := tls.Listen("tcp", address, server)
	if err != nil {
		t.Fatal(err)
	}
	return listener
}

type pair struct {
	sender, receiver *eventService
	senderMesh       *mesh
	digest           string
	listeners        []net.Listener
}

func (p *pair) peer() *eventPeer { return p.sender.peer(testRecipient) }

// newPair starts a receiver reachable on one route, or two with alternate, and a sender that knows those routes.
func newPair(t *testing.T, alternate bool) *pair {
	t.Helper()
	trust, certificates, err := previewLabCertificates(testSource, testRecipient)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	for _, name := range []string{"source", "receiver"} {
		if err := os.Mkdir(filepath.Join(dir, name), 0700); err != nil {
			t.Fatal(err)
		}
	}
	p := &pair{}
	p.listeners = append(p.listeners, listen(t, certificates[1], trust, "127.0.0.1:0"))
	if alternate {
		p.listeners = append(p.listeners, listen(t, certificates[1], trust, "127.0.0.1:0"))
	}
	// The receiver cannot reach the sender back (port 1), so only the sender's connections carry events here.
	receiverConfig := config{ID: testRecipient, Peers: map[string]string{testSource: "127.0.0.1:1"},
		Events: &eventConfig{ReceiveFrom: []string{testSource}}}
	receiver := startNode(t, filepath.Join(dir, "receiver"), receiverConfig, certificates[1], trust, p.listeners[0])
	if alternate {
		receiver.accept(p.listeners[1])
	}
	p.receiver = receiver.m.events
	senderConfig := config{ID: testSource, Peers: map[string]string{testRecipient: p.listeners[0].Addr().String()},
		Events: &eventConfig{SendTo: []string{testRecipient}}}
	if alternate {
		senderConfig.Events.Alternates = map[string]string{testRecipient: p.listeners[1].Addr().String()}
	}
	client := &tls.Config{Certificates: []tls.Certificate{certificates[0]}, RootCAs: trust, MinVersion: tls.VersionTLS13}
	p.senderMesh, err = newMesh(filepath.Join(dir, "source"), senderConfig, client)
	if err != nil {
		t.Fatal(err)
	}
	p.sender = p.senderMesh.events
	artifact := []byte("artifact under test\n")
	hash := sha256.Sum256(artifact)
	p.digest = hex.EncodeToString(hash[:])
	if err := os.WriteFile(filepath.Join(dir, "receiver", "artifacts", p.digest), artifact, 0600); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		p.sender.close()
		for _, listener := range p.listeners {
			listener.Close()
		}
		receiver.stop()
	})
	return p
}

var counter int

func newID() string {
	counter++
	return fmt.Sprintf("00000000-0000-4000-8000-%012x", counter)
}

func (p *pair) send(id string) submitResult {
	return p.peer().request(eventRequest{Kind: "artifact.verify", ID: id, Digest: p.digest})
}

func observed(faults []routeFault) []string {
	var out []string
	for _, fault := range faults {
		out = append(out, fault.Observed+"@"+fault.Peer+"/"+fault.Route)
	}
	return out
}

func dropFirst(service *eventService) {
	var once sync.Once
	service.dropReply = func() (dropped bool) {
		once.Do(func() { dropped = true })
		return dropped
	}
}

// eventually waits for a condition in a test. The daemons never wait like this.
func eventually(t *testing.T, what string, check func() bool) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		if check() {
			return
		}
	}
	t.Fatalf("never observed: %s", what)
}

func TestARealEventClocksItself(t *testing.T) {
	p := newPair(t, false)
	reply := p.send(newID())
	if reply.Result == nil || reply.Result.Disposition != "verified" || reply.Route != "primary" || len(reply.Faults) != 0 {
		t.Fatalf("unexpected reply %+v", reply)
	}
	if reply.Result.ResidenceUS <= 0 || reply.WireUS < 0 || reply.WireUS+reply.Result.ResidenceUS != reply.RequestUS {
		t.Fatalf("stamps do not add up: %+v", reply)
	}
	// Real runs are the route's timing: no probe measured it. The link's announcement is one such run.
	links := p.senderMesh.local().Links
	if len(links) != 1 || !links[0].Connected || links[0].Samples < 1 || links[0].Samples > 2 || links[0].LastRun == "" {
		t.Fatalf("the run did not time the route: %+v", links)
	}
}

func TestAlternateRouteAndRepeatFaultsOnBothSides(t *testing.T) {
	p := newPair(t, true)
	dropFirst(p.receiver)
	reply := p.send(newID())
	if reply.Result == nil || !reply.Result.Repeat || reply.Route != "alternate" {
		t.Fatalf("expected the stored receipt over the alternate route, got %+v", reply)
	}
	want := []string{"unknown-send@" + testRecipient + "/primary", "repeat:artifact.result@" + testRecipient + "/alternate"}
	if got := observed(reply.Faults); !slices.Equal(got, want) {
		t.Fatalf("sender faults %v, want %v", got, want)
	}
	if p.receiver.status().Faults != 1 {
		t.Fatalf("receiver did not record the repeat")
	}
	next := p.send(newID())
	if next.Route != "alternate" || next.Result == nil || next.Result.Repeat || len(next.Faults) != 0 {
		t.Fatalf("unexpected next reply %+v", next)
	}
}

func TestNoAlternateBreaksLoudlyUntilRestored(t *testing.T) {
	p := newPair(t, false)
	dropFirst(p.receiver)
	id := newID()
	reply := p.send(id)
	want := []string{"unknown-send@" + testRecipient + "/primary", "no-alternate-declared@" + testRecipient + "/primary"}
	if reply.Error != "route_broken" || reply.Broken == "" || !slices.Equal(observed(reply.Faults), want) {
		t.Fatalf("expected a broken route, got %+v", reply)
	}
	if again := p.send(newID()); again.Error != "route_broken" {
		t.Fatalf("a broken route sent another event: %+v", again)
	}
	if status := p.sender.status(); status.Broken[testRecipient] == "" {
		t.Fatalf("status does not show the break: %+v", status)
	}
	if p.peer().restore(" ").Error != "evidence_required" {
		t.Fatal("restored without evidence")
	}
	if restored := p.peer().restore("receiver reply path repaired"); restored.Error != "" {
		t.Fatalf("restore failed: %+v", restored)
	}
	if p.peer().restore("again").Error != "route_not_broken" {
		t.Fatal("restored a route that was not broken")
	}
	resent := p.send(id)
	if resent.Result == nil || !resent.Result.Repeat {
		t.Fatalf("expected the stored receipt, got %+v", resent)
	}
}

func TestABrokenRouteClearsWhenAFreshLinkComesUp(t *testing.T) {
	// Events trigger next events: the route's return (a fresh link) is the event after the break; no operator step.
	p := newPair(t, false)
	dropFirst(p.receiver)
	id := newID()
	if reply := p.send(id); reply.Error != "route_broken" {
		t.Fatalf("expected a broken route, got %+v", reply)
	}
	p.peer().endLink(0)
	if _, err := p.peer().link(0); err != nil {
		t.Fatalf("the route did not link again: %v", err)
	}
	if status := p.sender.status(); status.Broken[testRecipient] != "" {
		t.Fatalf("a fresh link left the route broken: %+v", status)
	}
	resent := p.send(id)
	if resent.Result == nil || !resent.Result.Repeat {
		t.Fatalf("expected the receiver's stored receipt for the same ID, got %+v", resent)
	}
}

func TestGoneIsFoundJustInTime(t *testing.T) {
	p := newPair(t, false)
	p.listeners[0].Close()
	if gone := p.senderMesh.gone(); len(gone) != 0 {
		t.Fatalf("a route nobody used is not gone: %v", gone)
	}
	reply := p.send(newID())
	if reply.Error != "peer_unavailable" || p.sender.status().Broken != nil {
		t.Fatalf("an event that never left must not break the route: %+v", reply)
	}
	if gone := p.senderMesh.gone(); !slices.Equal(gone, []string{testRecipient}) {
		t.Fatalf("the send found the route gone, but the mesh says %v", gone)
	}
}

func TestAClosedConnectionIsHeardAtOnce(t *testing.T) {
	p := newPair(t, false)
	if reply := p.send(newID()); reply.Result == nil {
		t.Fatalf("first send failed: %+v", reply)
	}
	// The receiver closes its side, as its exit would. The sender's reader hears it with nothing pending.
	p.receiver.closeInbound(testSource)
	eventually(t, "the route found gone", func() bool { return slices.Equal(p.senderMesh.gone(), []string{testRecipient}) })
	// The next event connects again, cleanly, and the route is up.
	reply := p.send(newID())
	if reply.Result == nil || reply.Result.Repeat || len(reply.Faults) != 0 || len(p.senderMesh.gone()) != 0 {
		t.Fatalf("expected a clean send on a fresh connection, got %+v", reply)
	}
}

func TestReceiverGoneMidExchangeEndsItAtOnce(t *testing.T) {
	p := newPair(t, true)
	held, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	p.receiver.dropReply = func() bool {
		first := false
		once.Do(func() { first = true })
		if first {
			close(held)
			<-release
		}
		return false
	}
	defer close(release)
	done := make(chan submitResult)
	go func() { done <- p.send(newID()) }()
	<-held
	p.receiver.closeInbound(testSource)
	reply := <-done
	if reply.Result == nil || reply.Route != "alternate" || !reply.Result.Repeat {
		t.Fatalf("expected the alternate route to confirm, got %+v", reply)
	}
}

func TestArtifactAboveTheCeilingIsRefused(t *testing.T) {
	p := newPair(t, false)
	large := make([]byte, maxArtifactBytes+1)
	hash := sha256.Sum256(large)
	digest := hex.EncodeToString(hash[:])
	if err := os.WriteFile(filepath.Join(p.receiver.receipts, "..", "artifacts", digest), large, 0600); err != nil {
		t.Fatal(err)
	}
	reply := p.peer().request(eventRequest{Kind: "artifact.verify", ID: newID(), Digest: digest})
	if reply.Result == nil || reply.Result.Disposition != "refused" {
		t.Fatalf("expected the oversized artifact refused, got %+v", reply)
	}
}

// testMesh is several daemons on loopback, each bound to the others as run() binds them.
type testMesh struct {
	t       *testing.T
	trust   *x509.CertPool
	certs   map[string]tls.Certificate
	address map[string]string
	nodes   map[string]*node
	dir     string
}

func newTestMesh(t *testing.T, names ...string) *testMesh {
	trust, certificates, err := previewLabCertificates(names...)
	if err != nil {
		t.Fatal(err)
	}
	tm := &testMesh{t: t, trust: trust, certs: map[string]tls.Certificate{}, address: map[string]string{},
		nodes: map[string]*node{}, dir: t.TempDir()}
	listeners := map[string]net.Listener{}
	for i, name := range names {
		tm.certs[name] = certificates[i]
		listeners[name] = listen(t, certificates[i], trust, "127.0.0.1:0")
		tm.address[name] = listeners[name].Addr().String()
	}
	for _, name := range names {
		tm.start(name, listeners[name])
	}
	t.Cleanup(func() {
		for _, n := range tm.nodes {
			n.stop()
		}
	})
	return tm
}

func (tm *testMesh) start(name string, listener net.Listener) {
	cfg := config{ID: name, Peers: map[string]string{}}
	for peer, address := range tm.address {
		if peer != name {
			cfg.Peers[peer] = address
		}
	}
	dir := filepath.Join(tm.dir, name)
	os.Mkdir(dir, 0700)
	n := startNode(tm.t, dir, cfg, tm.certs[name], tm.trust, listener)
	tm.nodes[name] = n
	n.m.events.bind()
}

func (tm *testMesh) allUp() bool {
	for _, n := range tm.nodes {
		for _, l := range n.m.local().Links {
			if !l.Connected {
				return false
			}
		}
	}
	return true
}

func (tm *testMesh) heard(at, reporter string) []string {
	m := tm.nodes[at].m
	m.mu.Lock()
	defer m.mu.Unlock()
	var routes []string
	for route := range m.heard[reporter] {
		routes = append(routes, route)
	}
	slices.Sort(routes)
	return routes
}

func TestRouteGoneIsBroadcastAndAReturnIsAnEvent(t *testing.T) {
	tm := newTestMesh(t, "alpha", "bravo", "charlie")
	eventually(t, "every node bound to every peer", tm.allUp)

	tm.nodes["bravo"].stop()
	eventually(t, "alpha and charlie find bravo gone", func() bool {
		return slices.Equal(tm.nodes["alpha"].m.gone(), []string{"bravo"}) && slices.Equal(tm.nodes["charlie"].m.gone(), []string{"bravo"})
	})
	eventually(t, "alpha hears it from charlie", func() bool { return slices.Equal(tm.heard("alpha", "charlie"), []string{"bravo"}) })
	path := filepath.Join(t.TempDir(), "status.json")
	if err := tm.nodes["alpha"].m.snapshot(path); err != nil {
		t.Fatal(err)
	}
	data, _ := os.ReadFile(path)
	if !strings.Contains(string(data), `"gone":{"bravo":["alpha","charlie"]}`) || !strings.Contains(string(data), `"id":"alpha"`) {
		t.Fatalf("status %s lacks the shared view", data)
	}
	for _, l := range tm.nodes["alpha"].m.local().Links {
		if l.To == "bravo" && (l.Connected || l.Since <= 0) {
			t.Fatalf("bravo's link should be gone with the time it went: %+v", l)
		}
	}

	// Bravo starts again. Its connecting to the others is the event that brings the route back; nobody polled for it.
	tm.start("bravo", listen(t, tm.certs["bravo"], tm.trust, tm.address["bravo"]))
	eventually(t, "every route up again", tm.allUp)
	eventually(t, "alpha hears charlie's route is back", func() bool { return len(tm.heard("alpha", "charlie")) == 0 })
}

func TestNothingMovesWithoutAnEvent(t *testing.T) {
	tm := newTestMesh(t, "alpha", "bravo")
	eventually(t, "bound", tm.allUp)
	alpha := tm.nodes["alpha"].m
	same := func(a, b report) bool {
		return slices.EqualFunc(a.Links, b.Links, func(x, y link) bool { return x == y })
	}
	eventually(t, "the binding notices settle", func() bool {
		before := alpha.local()
		time.Sleep(50 * time.Millisecond)
		return same(before, alpha.local())
	})
	select {
	case <-alpha.changed:
	default:
	}
	before := alpha.local()
	time.Sleep(500 * time.Millisecond)
	select {
	case <-alpha.changed:
		t.Fatal("status changed with no event")
	default:
	}
	if after := alpha.local(); !same(before, after) {
		t.Fatalf("the mesh measured something nobody sent: %+v -> %+v", before, after)
	}
}

func TestActionsNeedTheAllowlistNoticesDoNot(t *testing.T) {
	tm := newTestMesh(t, "alpha", "bravo")
	eventually(t, "bound", tm.allUp)
	reply := tm.nodes["alpha"].m.events.peer("bravo").request(eventRequest{Kind: "artifact.verify", ID: newID(),
		Digest: strings.Repeat("0", 64)})
	if reply.Result == nil || reply.Result.Disposition != "not_allowed" {
		t.Fatalf("bravo acted for a peer it does not receive from: %+v", reply)
	}
}
