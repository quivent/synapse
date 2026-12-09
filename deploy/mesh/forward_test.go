package main

import (
	"bytes"
	"crypto/rand"
	"io"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// echo serves a loopback service that returns every byte it reads, then closes its side.
func echo(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { listener.Close() })
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func() {
				io.Copy(conn, conn)
				conn.(*net.TCPConn).CloseWrite()
			}()
		}
	}()
	return listener.Addr().String()
}

// forwardPair starts bravo offering "echo" (to peers, or to everyone when nil) and alpha forwarding a local port to
// the named service on bravo. It returns both nodes and alpha's local address.
func forwardPair(t *testing.T, service string, peers []string) (*node, *node, string) {
	t.Helper()
	trust, certificates, err := previewLabCertificates("alpha", "bravo")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	alphaListener := listen(t, certificates[0], trust, "127.0.0.1:0")
	bravoListener := listen(t, certificates[1], trust, "127.0.0.1:0")
	bravoConfig := config{ID: "bravo", Peers: map[string]string{"alpha": alphaListener.Addr().String(), "charlie": "127.0.0.1:1"},
		Services: map[string]serviceConfig{"echo": {Address: echo(t), Peers: peers}}}
	alphaConfig := config{ID: "alpha", Peers: map[string]string{"bravo": bravoListener.Addr().String()},
		Forwards: []forwardConfig{{Listen: "127.0.0.1:0", Peer: "bravo", Service: service}}}
	for _, name := range []string{"alpha", "bravo"} {
		os.Mkdir(filepath.Join(dir, name), 0700)
	}
	bravo := startNode(t, filepath.Join(dir, "bravo"), bravoConfig, certificates[1], trust, bravoListener)
	alpha := startNode(t, filepath.Join(dir, "alpha"), alphaConfig, certificates[0], trust, alphaListener)
	if err := alpha.m.forward.start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		alpha.m.forward.close()
		bravo.m.forward.close()
		alpha.stop()
		bravo.stop()
	})
	return alpha, bravo, alpha.m.forward.listeners[0].Addr().String()
}

func TestForwardCarriesBothWaysAndPassesTheEnd(t *testing.T) {
	alpha, _, local := forwardPair(t, "echo", nil)
	conn, err := net.Dial("tcp", local)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	sent := make([]byte, 1<<20)
	rand.Read(sent)
	go func() {
		conn.Write(sent)
		conn.(*net.TCPConn).CloseWrite() // the request ends; its reply still flows
	}()
	received, err := io.ReadAll(conn)
	if err != nil || !bytes.Equal(sent, received) {
		t.Fatalf("echo through the mesh: %d of %d bytes, %v", len(received), len(sent), err)
	}
	eventually(t, "the stream released", func() bool { return alpha.m.forward.open() == 0 })
}

func TestServiceOfferedToOthersRefuses(t *testing.T) {
	_, _, local := forwardPair(t, "echo", []string{"charlie"})
	assertRefused(t, local)
}

func TestUnknownServiceRefuses(t *testing.T) {
	_, _, local := forwardPair(t, "missing", nil)
	assertRefused(t, local)
}

func assertRefused(t *testing.T, local string) {
	t.Helper()
	conn, err := net.Dial("tcp", local)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	conn.Write([]byte("hello"))
	if n, err := conn.Read(make([]byte, 8)); n != 0 || err == nil {
		t.Fatalf("expected the stream closed, read %d bytes, %v", n, err)
	}
}

func TestPeerGoneEndsItsStreamsAtOnce(t *testing.T) {
	alpha, _, local := forwardPair(t, "echo", nil)
	conn, err := net.Dial("tcp", local)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	conn.Write([]byte("ping"))
	if _, err := io.ReadFull(conn, make([]byte, 4)); err != nil {
		t.Fatal(err)
	}
	// The mesh finds bravo gone. The client is told by the close, not by a timer.
	started := time.Now()
	alpha.m.linked("bravo", false)
	if n, err := conn.Read(make([]byte, 8)); n != 0 || err == nil {
		t.Fatalf("stream still open after the peer went: %d bytes, %v", n, err)
	}
	if waited := time.Since(started); waited > time.Second {
		t.Fatalf("the close took %v", waited)
	}
}

// A service or forward naming a member this node has not learned yet must not stop the node from starting.
func TestServicesAndForwardsMayNameMembersLearnedLater(t *testing.T) {
	cfg := config{ID: "alpha", Peers: map[string]string{"bravo": "127.0.0.1:1"},
		Services: map[string]serviceConfig{"register": {Address: "127.0.0.1:2", Peers: []string{"later"}}},
		Forwards: []forwardConfig{{Listen: "127.0.0.1:3", Peer: "later", Service: "register"}}}
	if _, err := newForwarder(&mesh{}, cfg); err != nil {
		t.Fatalf("a learned member must be nameable: %v", err)
	}
}

// The serving node's end of a stream reaches the dialer on the held link, even when the stream's own flow carries
// nothing back (a network that drops an idle flow sends no reset): the dialer closes its side when told.
func TestServedStreamEndIsToldOnTheHeldLink(t *testing.T) {
	alpha, bravo, local := forwardPair(t, "echo", nil)
	conn, err := net.Dial("tcp", local)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	conn.Write([]byte("ping"))
	if _, err := io.ReadFull(conn, make([]byte, 4)); err != nil {
		t.Fatal(err)
	}
	var stream string
	eventually(t, "the stream named", func() bool {
		alpha.m.forward.mu.Lock()
		defer alpha.m.forward.mu.Unlock()
		for key := range alpha.m.forward.dialed {
			stream = key[len("bravo/"):]
		}
		return stream != ""
	})
	// Bravo tells alpha its side ended; nothing arrives on the stream itself.
	started := time.Now()
	if !bravo.m.events.peer("alpha").notify(notice{State: "ended", Route: "bravo", Stream: stream}) {
		t.Fatal("the notice did not arrive")
	}
	if n, err := conn.Read(make([]byte, 8)); n != 0 || err == nil {
		t.Fatalf("stream still open after its end was told: %d bytes, %v", n, err)
	}
	if waited := time.Since(started); waited > time.Second {
		t.Fatalf("the close took %v", waited)
	}
}

// Every stream a node serves tells its dialer when it ends, by the name the dialer gave it.
func TestServingNodeTellsTheEnd(t *testing.T) {
	alpha, _, local := forwardPair(t, "echo", nil)
	heard := make(chan string, 4)
	told := alpha.m.events.ended
	alpha.m.events.ended = func(from, stream string) { heard <- from + "/" + stream; told(from, stream) }
	conn, err := net.Dial("tcp", local)
	if err != nil {
		t.Fatal(err)
	}
	conn.Write([]byte("ping"))
	conn.(*net.TCPConn).CloseWrite()
	io.ReadAll(conn)
	conn.Close()
	select {
	case got := <-heard:
		if len(got) <= len("bravo/") || got[:len("bravo/")] != "bravo/" || !eventID.MatchString(got[len("bravo/"):]) {
			t.Fatalf("heard %q", got)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the serving node did not tell the end")
	}
}

func TestEndedNoticeIsValidatedLikeAnyOther(t *testing.T) {
	ok := eventRequest{Kind: "route.notice", ID: newEventID(), Notice: &notice{State: "ended", Route: "bravo", Stream: newEventID()}}
	if !ok.valid() {
		t.Fatal("a well-formed ended notice was refused")
	}
	for _, n := range []notice{{State: "ended", Route: "bravo"}, {State: "ended", Route: "bravo", Stream: "x"},
		{State: "gone", Route: "bravo", Stream: newEventID()}} {
		n := n
		if (eventRequest{Kind: "route.notice", ID: newEventID(), Notice: &n}).valid() {
			t.Fatalf("accepted %+v", n)
		}
	}
}
