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
	return json.RawMessage(fmt.Sprintf(`{"schema":"weave.event/1","id":%q,"kind":%q,"sender":{"crew":"a","session":"s","account":"x","server":%q},"recipient":{"crew":"b","session":"t","account":"x","server":%q},"source":"tracker/1","parent":null,"body":{},"replyAllowed":false}`, id, kind, from, to))
}

// crewMesh starts alpha and bravo with crew daemons (bravo's only when withDaemon) and charlie holding the log.
func crewMesh(t *testing.T, withDaemon bool) (map[string]*node, *fakeDaemon, string) {
	t.Helper()
	names := []string{"alpha", "bravo", "charlie"}
	trust, certificates, err := previewLabCertificates(names...)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	// Unix socket paths must stay short.
	sockets, err := os.MkdirTemp("", "crew")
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
	daemon := &fakeDaemon{}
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
		} else if name == "alpha" || withDaemon {
			cfg.Crew.Daemon = filepath.Join(sockets, name+".sock")
			daemon.serve(t, cfg.Crew.Daemon)
		}
		os.Mkdir(filepath.Join(dir, name), 0700)
		nodes[name] = startNode(t, filepath.Join(dir, name), cfg, certificates[i], trust, listeners[name])
	}
	t.Cleanup(func() {
		for _, n := range nodes {
			n.stop()
		}
	})
	return nodes, daemon, filepath.Join(dir, "charlie", "crew-log.jsonl")
}

func TestCrewEventGoesDirectlyToTheRecipientsDaemon(t *testing.T) {
	nodes, daemon, _ := crewMesh(t, true)
	reply := nodes["alpha"].m.events.submitCrew(submitEvent{eventRequest: eventRequest{Kind: "crew.event",
		Frame: crewFrameJSON("e1", "help", "alpha", "bravo")}})
	if reply.Result == nil || reply.Result.Disposition != "delivered" || string(reply.Result.Answer) != `{"accepted":true}` {
		t.Fatalf("unexpected reply %+v", reply)
	}
	if reply.Result.ResidenceUS <= 0 || reply.WireUS+reply.Result.ResidenceUS != reply.RequestUS {
		t.Fatalf("stamps do not add up: %+v", reply)
	}
	daemon.mu.Lock()
	defer daemon.mu.Unlock()
	if len(daemon.from) != 1 || daemon.from[0] != "alpha" {
		t.Fatalf("the daemon should be told alpha carried it: %v", daemon.from)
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
