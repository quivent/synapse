package main

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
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

type pair struct {
	sender, receiver *eventService
	digest           string
	listeners        []net.Listener
}

// newPair starts a receiver on routes listeners and a sender whose first route is primary and, with alternate, the
// second one. Without listen the primary address refuses connections.
func newPair(t *testing.T, alternate bool) *pair {
	t.Helper()
	trust, certificates, err := previewLabCertificates(testSource, testRecipient)
	if err != nil {
		t.Fatal(err)
	}
	dial := &tls.Config{RootCAs: trust, Certificates: []tls.Certificate{certificates[0]}, MinVersion: tls.VersionTLS13}
	accept := &tls.Config{ClientCAs: trust, ClientAuth: tls.RequireAndVerifyClientCert,
		Certificates: []tls.Certificate{certificates[1]}, MinVersion: tls.VersionTLS13, NextProtos: []string{eventALPN}}
	dir := t.TempDir()
	for _, name := range []string{"source", "receiver"} {
		if err := os.Mkdir(filepath.Join(dir, name), 0700); err != nil {
			t.Fatal(err)
		}
	}
	receiverConfig := config{ID: testRecipient, Peers: map[string]string{testSource: "127.0.0.1"},
		Events: &eventConfig{ReceiveFrom: []string{testSource}}}
	receiver, err := newEventService(filepath.Join(dir, "receiver"), receiverConfig, dial)
	if err != nil {
		t.Fatal(err)
	}
	p := &pair{receiver: receiver}
	m := mesh{cfg: receiverConfig, events: receiver, heard: map[string][]string{}}
	var serving sync.WaitGroup
	routes := 1
	if alternate {
		routes = 2
	}
	for range routes {
		listener, err := tls.Listen("tcp", "127.0.0.1:0", accept)
		if err != nil {
			t.Fatal(err)
		}
		p.listeners = append(p.listeners, listener)
		serving.Add(1)
		go func() {
			defer serving.Done()
			for {
				conn, err := listener.Accept()
				if err != nil {
					return
				}
				serving.Add(1)
				go func() { defer serving.Done(); m.serve(conn.(*tls.Conn)) }()
			}
		}()
	}
	senderConfig := config{ID: testSource, Peers: map[string]string{testRecipient: p.listeners[0].Addr().String()},
		Events: &eventConfig{SendTo: []string{testRecipient}}}
	if alternate {
		senderConfig.Events.Alternates = map[string]string{testRecipient: p.listeners[1].Addr().String()}
	}
	p.sender, err = newEventService(filepath.Join(dir, "source"), senderConfig, dial)
	if err != nil {
		t.Fatal(err)
	}
	artifact := []byte("artifact under test\n")
	hash := sha256.Sum256(artifact)
	p.digest = hex.EncodeToString(hash[:])
	if err := os.WriteFile(filepath.Join(dir, "receiver", "artifacts", p.digest), artifact, 0600); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		for _, listener := range p.listeners {
			listener.Close()
		}
		p.sender.close()
		receiver.close()
		serving.Wait()
	})
	return p
}

var counter int

func newID() string {
	counter++
	return fmt.Sprintf("00000000-0000-4000-8000-%012x", counter)
}

func (p *pair) send(id string) submitResult {
	return p.sender.send[testRecipient].request(p.sender, eventRequest{Kind: "artifact.verify", ID: id, Digest: p.digest})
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

func TestStampsSplitTheRoundTrip(t *testing.T) {
	p := newPair(t, false)
	reply := p.send(newID())
	if reply.Result == nil || reply.Result.Disposition != "verified" || reply.Route != "primary" || len(reply.Faults) != 0 {
		t.Fatalf("unexpected reply %+v", reply)
	}
	if reply.Result.ResidenceUS <= 0 || reply.WireUS < 0 || reply.WireUS+reply.Result.ResidenceUS != reply.RequestUS {
		t.Fatalf("stamps do not add up: %+v", reply)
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
	// The route that confirmed carries the next event, with no new faults.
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
	peer := p.sender.send[testRecipient]
	if peer.restore(p.sender, " ").Error != "evidence_required" {
		t.Fatal("restored without evidence")
	}
	if restored := peer.restore(p.sender, "receiver reply path repaired"); restored.Error != "" {
		t.Fatalf("restore failed: %+v", restored)
	}
	if peer.restore(p.sender, "again").Error != "route_not_broken" {
		t.Fatal("restored a route that was not broken")
	}
	// The same event again: the receiver acted once and answers with its receipt.
	resent := p.send(id)
	if resent.Result == nil || !resent.Result.Repeat {
		t.Fatalf("expected the stored receipt, got %+v", resent)
	}
}

func TestUnreachableIsCertainNotBroken(t *testing.T) {
	p := newPair(t, false)
	p.listeners[0].Close()
	reply := p.send(newID())
	if reply.Error != "peer_unavailable" || p.sender.status().Broken != nil {
		t.Fatalf("an event that never left must not break the route: %+v", reply)
	}
}

func TestClosedIdleConnectionIsReplacedWithoutAFault(t *testing.T) {
	p := newPair(t, false)
	if reply := p.send(newID()); reply.Result == nil {
		t.Fatalf("first send failed: %+v", reply)
	}
	// The receiver notices the sender gone and closes its side between exchanges.
	p.receiver.routeGone(testSource)
	deadline := time.Now().Add(5 * time.Second)
	for {
		peer := p.sender.send[testRecipient]
		peer.connMu.Lock()
		conn := peer.conn
		peer.connMu.Unlock()
		if conn == nil || !idle(conn) || time.Now().After(deadline) {
			break
		}
	}
	reply := p.send(newID())
	if reply.Result == nil || reply.Result.Repeat || len(reply.Faults) != 0 {
		t.Fatalf("expected a clean send on a fresh connection, got %+v", reply)
	}
}

func TestRouteGoneEndsTheExchangeNow(t *testing.T) {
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
	// The probe loop notices the primary route gone.
	p.sender.routeGone(testRecipient)
	reply := <-done
	if reply.Result == nil || reply.Route != "alternate" || !reply.Result.Repeat {
		t.Fatalf("expected the alternate route to confirm, got %+v", reply)
	}
}

// node is a mesh node on loopback with a fast declared rhythm.
type node struct {
	m        *mesh
	listener net.Listener
	cancel   context.CancelFunc
	done     sync.WaitGroup
	conns    sync.Map
}

func meshNodes(t *testing.T, names ...string) map[string]*node {
	t.Helper()
	trust, certificates, err := previewLabCertificates(names...)
	if err != nil {
		t.Fatal(err)
	}
	nodes := map[string]*node{}
	for i, name := range names {
		server := &tls.Config{Certificates: []tls.Certificate{certificates[i]}, ClientCAs: trust,
			ClientAuth: tls.RequireAndVerifyClientCert, MinVersion: tls.VersionTLS13}
		listener, err := tls.Listen("tcp", "127.0.0.1:0", server)
		if err != nil {
			t.Fatal(err)
		}
		nodes[name] = &node{listener: listener}
	}
	for i, name := range names {
		n := nodes[name]
		cfg := config{ID: name, Peers: map[string]string{}, Collector: true, Rhythm: rhythm{SlotMS: 20, MissedSlots: 3}}
		for _, peer := range names {
			if peer != name {
				cfg.Peers[peer] = nodes[peer].listener.Addr().String()
			}
		}
		n.m = &mesh{cfg: cfg, series: map[string]*series{}, observed: map[string]observation{}, heard: map[string][]string{},
			changed: make(chan struct{}, 1)}
		for peer := range cfg.Peers {
			n.m.series[peer] = &series{}
		}
		client := &tls.Config{Certificates: []tls.Certificate{certificates[i]}, RootCAs: trust, MinVersion: tls.VersionTLS13}
		ctx, cancel := context.WithCancel(context.Background())
		n.cancel = cancel
		n.done.Add(1)
		go func() {
			defer n.done.Done()
			for {
				conn, err := n.listener.Accept()
				if err != nil {
					return
				}
				n.conns.Store(conn, true)
				n.done.Add(1)
				go func() { defer n.done.Done(); n.m.serve(conn.(*tls.Conn)); n.conns.Delete(conn) }()
			}
		}()
		for peer, address := range cfg.Peers {
			n.done.Add(1)
			go func() { defer n.done.Done(); n.m.peer(ctx, peer, address, client) }()
		}
	}
	t.Cleanup(func() {
		for _, n := range nodes {
			n.stop()
		}
	})
	return nodes
}

func (n *node) stop() {
	n.cancel()
	n.listener.Close()
	n.conns.Range(func(conn, _ any) bool { conn.(net.Conn).Close(); return true })
	n.done.Wait()
}

func eventually(t *testing.T, what string, check func() bool) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		if check() {
			return
		}
	}
	t.Fatalf("never observed: %s", what)
}

func TestFirstNoticerBroadcastsRouteGone(t *testing.T) {
	nodes := meshNodes(t, "alpha", "bravo", "charlie")
	eventually(t, "every route up", func() bool {
		for _, n := range nodes {
			n.m.mu.Lock()
			for _, s := range n.m.series {
				if !s.up {
					n.m.mu.Unlock()
					return false
				}
			}
			n.m.mu.Unlock()
		}
		return true
	})
	nodes["bravo"].stop()
	eventually(t, "alpha sees bravo gone", func() bool { return slices.Equal(nodes["alpha"].m.gone(), []string{"bravo"}) })
	eventually(t, "alpha hears charlie report bravo gone", func() bool {
		nodes["alpha"].m.mu.Lock()
		defer nodes["alpha"].m.mu.Unlock()
		return slices.Equal(nodes["alpha"].m.heard["charlie"], []string{"bravo"})
	})
	path := filepath.Join(t.TempDir(), "status.json")
	if err := nodes["alpha"].m.snapshot(path); err != nil {
		t.Fatal(err)
	}
	data, _ := os.ReadFile(path)
	for _, want := range []string{`"gone":{"bravo":["alpha","charlie"]}`, `"rhythm":{"slot_ms":20,"missed_slots":3}`} {
		if !strings.Contains(string(data), want) {
			t.Fatalf("status %s lacks %s", data, want)
		}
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
	reply := p.sender.send[testRecipient].request(p.sender, eventRequest{Kind: "artifact.verify", ID: newID(), Digest: digest})
	if reply.Result == nil || reply.Result.Disposition != "refused" {
		t.Fatalf("expected the oversized artifact refused, got %+v", reply)
	}
}

func TestStatusIsPublishedOnEventsOnly(t *testing.T) {
	nodes := meshNodes(t, "alpha", "bravo")
	alpha := nodes["alpha"].m
	published := func() bool {
		select {
		case <-alpha.changed:
			return true
		default:
			return false
		}
	}
	eventually(t, "bravo up", func() bool {
		alpha.mu.Lock()
		defer alpha.mu.Unlock()
		return alpha.series["bravo"].up
	})
	// A collection round completes once every connected peer has reported.
	for published() {
	}
	eventually(t, "a collection round", published)
	for published() {
	}
	nodes["bravo"].stop()
	eventually(t, "the route going publishes", published)
	for published() {
	}
	// With bravo gone nothing changes: no further snapshot is asked for.
	time.Sleep(10 * time.Duration(alpha.cfg.Rhythm.SlotMS) * time.Millisecond)
	if published() {
		t.Fatal("status published without an event")
	}
}
