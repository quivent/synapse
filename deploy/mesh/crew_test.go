package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

// fakeDaemon answers every carried frame with {"accepted": true} and records who carried it.
type fakeDaemon struct {
	mu   sync.Mutex
	from []string
}

func (d *fakeDaemon) serve(t *testing.T, path string) {
	listener, err := net.Listen("unix", path)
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
			scan := bufio.NewScanner(conn)
			if scan.Scan() {
				var request struct {
					From string `json:"from"`
				}
				json.Unmarshal(scan.Bytes(), &request)
				d.mu.Lock()
				d.from = append(d.from, request.From)
				d.mu.Unlock()
				conn.Write([]byte("{\"accepted\":true}\n"))
			}
			conn.Close()
		}
	}()
}

func crewFrameJSON(id, kind, from, to string) json.RawMessage {
	return crewFrameTo(id, kind, from, to, "b1")
}

func crewFrameTo(id, kind, from, to, crewID string) json.RawMessage {
	return json.RawMessage(fmt.Sprintf(`{"schema":"weave.event/1","id":%q,"kind":%q,"sender":{"crew":"a","session":"s","account":"x","server":%q},"recipient":{"crew":%q,"session":"t","account":"x","server":%q},"source":"tracker/1","parent":null,"body":{},"replyAllowed":false}`, id, kind, from, crewID, to))
}

// crewMesh starts alpha and bravo with crew daemon directories and charlie holding the log. Bravo runs two crew
// daemons, one per endpoint (b1 and b2), when withDaemon; each records what reached it.
func crewMesh(t *testing.T, withDaemon bool) (map[string]*node, map[string]*fakeDaemon, string) {
	t.Helper()
	names := []string{"alpha", "bravo", "charlie"}
	trust, certificates, err := previewLabCertificates(names...)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	// Unix socket paths must stay short.
	sockets, err := os.MkdirTemp("/tmp", "crew")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(sockets) })
	registry := filepath.Join(dir, "registry.json")
	os.WriteFile(registry, []byte(`{"kinds":["help","delivery_ack"],"maxFrameBytes":3072}`), 0600)
	listeners, addresses := map[string]net.Listener{}, map[string]string{}
	for i, name := range names {
		listeners[name] = listen(t, certificates[i], trust, "127.0.0.1:0")
		addresses[name] = listeners[name].Addr().String()
	}
	daemons := map[string]*fakeDaemon{"b1": {}, "b2": {}}
	nodes := map[string]*node{}
	for i, name := range names {
		cfg := config{ID: name, Peers: map[string]string{}, Crew: &crewConfig{Registry: registry, LogHolder: "charlie"}}
		for peer, address := range addresses {
			if peer != name {
				cfg.Peers[peer] = address
			}
		}
		if name == "charlie" {
			cfg.Crew.LogFile = "crew-log.jsonl"
		} else {
			cfg.Crew.Daemons = filepath.Join(sockets, name)
			os.Mkdir(cfg.Crew.Daemons, 0700)
			if name == "bravo" && withDaemon {
				for crewID, daemon := range daemons {
					daemon.serve(t, filepath.Join(cfg.Crew.Daemons, endpointKey(crewID, "t", "x")+".sock"))
				}
			}
		}
		os.Mkdir(filepath.Join(dir, name), 0700)
		nodes[name] = startNode(t, filepath.Join(dir, name), cfg, certificates[i], trust, listeners[name])
	}
	t.Cleanup(func() {
		for _, n := range nodes {
			n.stop()
		}
	})
	return nodes, daemons, filepath.Join(dir, "charlie", "crew-log.jsonl")
}

func TestCrewEventGoesDirectlyToTheRecipientsDaemon(t *testing.T) {
	nodes, daemons, _ := crewMesh(t, true)
	reply := nodes["alpha"].m.events.submitCrew(submitEvent{eventRequest: eventRequest{Kind: "crew.event",
		Frame: crewFrameJSON("e1", "help", "alpha", "bravo")}})
	if reply.Result == nil || reply.Result.Disposition != "delivered" || string(reply.Result.Answer) != `{"accepted":true}` {
		t.Fatalf("unexpected reply %+v", reply)
	}
	if reply.Result.ResidenceUS <= 0 || reply.WireUS+reply.Result.ResidenceUS != reply.RequestUS {
		t.Fatalf("stamps do not add up: %+v", reply)
	}
	// A second endpoint on the same node has its own daemon; each frame reaches only its recipient's.
	if reply := nodes["alpha"].m.events.submitCrew(submitEvent{eventRequest: eventRequest{Kind: "crew.event",
		Frame: crewFrameTo("e2", "help", "alpha", "bravo", "b2")}}); reply.Result == nil || reply.Result.Disposition != "delivered" {
		t.Fatalf("the second endpoint: %+v", reply)
	}
	for crewID, want := range map[string]int{"b1": 1, "b2": 1} {
		daemon := daemons[crewID]
		daemon.mu.Lock()
		got := daemon.from
		daemon.mu.Unlock()
		if len(got) != want || got[0] != "alpha" {
			t.Fatalf("daemon %s should have one frame, carried by alpha: %v", crewID, got)
		}
	}
}

func TestCrewEventBetweenEndpointsOnOneNodeStaysOnIt(t *testing.T) {
	nodes, daemons, _ := crewMesh(t, true)
	reply := nodes["bravo"].m.events.submitCrew(submitEvent{eventRequest: eventRequest{Kind: "crew.event",
		Frame: crewFrameJSON("e9", "help", "bravo", "bravo")}})
	if reply.Result == nil || reply.Result.Disposition != "delivered" || reply.Route != "local" {
		t.Fatalf("unexpected reply %+v", reply)
	}
	daemons["b1"].mu.Lock()
	defer daemons["b1"].mu.Unlock()
	if len(daemons["b1"].from) != 1 || daemons["b1"].from[0] != "bravo" {
		t.Fatalf("b1 should have one frame from bravo: %v", daemons["b1"].from)
	}
}

func TestAnEndpointWithoutItsDaemonIsCertainNotDelivered(t *testing.T) {
	nodes, _, _ := crewMesh(t, true)
	reply := nodes["alpha"].m.events.submitCrew(submitEvent{eventRequest: eventRequest{Kind: "crew.event",
		Frame: crewFrameTo("e3", "help", "alpha", "bravo", "b3")}})
	if reply.Result == nil || reply.Result.Disposition != "no_crew_daemon" {
		t.Fatalf("unexpected reply %+v", reply)
	}
}

func TestCrewEventChecksWhatTheMeshVouchesFor(t *testing.T) {
	nodes, _, _ := crewMesh(t, true)
	send := func(frame json.RawMessage) string {
		return nodes["alpha"].m.events.submitCrew(submitEvent{eventRequest: eventRequest{Kind: "crew.event", Frame: frame}}).Error
	}
	if got := send(crewFrameJSON("e1", "invented", "alpha", "bravo")); got != "unregistered_kind" {
		t.Fatalf("an unregistered kind: %q", got)
	}
	if got := send(crewFrameJSON("e2", "help", "bravo", "charlie")); got != "sender_not_this_node" {
		t.Fatalf("a frame from another node: %q", got)
	}
	if got := send(json.RawMessage(`{"id":"` + strings.Repeat("x", 4000) + `"}`)); got != "invalid_frame" {
		t.Fatalf("an oversized frame: %q", got)
	}
}

func TestANodeWithoutACrewDaemonIsCertainNotDelivered(t *testing.T) {
	nodes, _, _ := crewMesh(t, false)
	reply := nodes["alpha"].m.events.submitCrew(submitEvent{eventRequest: eventRequest{Kind: "crew.event",
		Frame: crewFrameJSON("e1", "help", "alpha", "bravo")}})
	if reply.Result == nil || reply.Result.Disposition != "no_crew_daemon" {
		t.Fatalf("unexpected reply %+v", reply)
	}
}

func TestTheLogHolderCommitsEachFrameOnce(t *testing.T) {
	nodes, _, logPath := crewMesh(t, true)
	frame := crewFrameJSON("e1", "help", "alpha", "bravo")
	for i, repeat := range []bool{false, true} {
		reply := nodes["alpha"].m.events.submitCrew(submitEvent{eventRequest: eventRequest{Kind: "crew.log", Frame: frame}})
		if reply.Result == nil || reply.Result.Disposition != "committed" || reply.Result.Repeat != repeat {
			t.Fatalf("log attempt %d: %+v", i, reply)
		}
	}
	data, _ := os.ReadFile(logPath)
	if lines := strings.Count(string(data), "\n"); lines != 1 || !strings.Contains(string(data), `"from":"alpha"`) {
		t.Fatalf("the log should hold the frame once, from alpha: %s", data)
	}
}
