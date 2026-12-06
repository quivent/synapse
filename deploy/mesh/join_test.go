package main

import (
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// A node behind a router joins: it knows one member, connects out only, and announces itself. The other member
// learns it from the join event, with no configuration edited, and reaches it on the connection it opened.
func TestAConnectOutNodeJoinsThroughOneMemberAndIsReachedOnItsOwnConnections(t *testing.T) {
	names := []string{"alpha", "bravo", "mac"}
	trust, certificates, err := previewLabCertificates(names...)
	if err != nil {
		t.Fatal(err)
	}
	// Unix socket paths must stay short.
	sockets, err := os.MkdirTemp("/tmp", "join")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(sockets) })
	dir := sockets
	registry := filepath.Join(dir, "registry.json")
	os.WriteFile(registry, []byte(`{"kinds":["help","delivery_ack"],"maxFrameBytes":3072}`), 0600)
	listeners := map[string]net.Listener{}
	for i, name := range names[:2] {
		listeners[name] = listen(t, certificates[i], trust, "127.0.0.1:0")
	}
	address := func(name string) string { return listeners[name].Addr().String() }
	configs := map[string]config{
		"alpha": {ID: "alpha", Bind: address("alpha"), Peers: map[string]string{"bravo": address("bravo")}},
		"bravo": {ID: "bravo", Bind: address("bravo"), Peers: map[string]string{"alpha": address("alpha")}},
		"mac":   {ID: "mac", ConnectOut: true, Peers: map[string]string{"alpha": address("alpha")}},
	}
	daemon := &fakeDaemon{}
	nodes := map[string]*node{}
	for i, name := range names {
		cfg := configs[name]
		cfg.Crew = &crewConfig{Registry: registry, LogHolder: "alpha", Daemons: filepath.Join(sockets, name+"-d")}
		if name == "alpha" {
			cfg.Crew.LogFile = "crew-log.jsonl"
		}
		os.Mkdir(cfg.Crew.Daemons, 0700)
		if name == "mac" {
			daemon.serve(t, filepath.Join(cfg.Crew.Daemons, endpointKey("b1", "t", "x")+".sock"))
		}
		os.Mkdir(filepath.Join(dir, name), 0700)
		nodes[name] = startNode(t, filepath.Join(dir, name), cfg, certificates[i], trust, listeners[name])
		if err := nodes[name].m.events.start(); err != nil {
			t.Fatal(err)
		}
		nodes[name].m.events.bind()
	}
	t.Cleanup(func() {
		for _, n := range nodes {
			n.stop()
		}
	})

	eventually(t, "bravo learns mac from the join event", func() bool { return nodes["bravo"].m.events.peer("mac") != nil })
	eventually(t, "bravo keeps what it learned", func() bool {
		learned, _ := os.ReadFile(filepath.Join(dir, "bravo", "learned.json"))
		return strings.Contains(string(learned), `"mac": ""`)
	})
	// Bravo never dials mac: mac connects to bravo once it hears bravo is up, and bravo sends on that connection.
	send := func() *eventResult {
		frame := json.RawMessage(strings.ReplaceAll(string(crewFrameTo("j1", "help", "bravo", "mac", "b1")), `"server":"bravo"},"recipient"`, `"server":"bravo"},"recipient"`))
		return nodes["bravo"].m.events.submitCrew(submitEvent{eventRequest: eventRequest{Kind: "crew.event", Frame: frame}}).Result
	}
	eventually(t, "bravo reaches mac", func() bool {
		r := send()
		return r != nil && r.Disposition == "delivered"
	})
	daemon.mu.Lock()
	defer daemon.mu.Unlock()
	if len(daemon.from) == 0 || daemon.from[0] != "bravo" {
		t.Fatalf("mac's daemon should have bravo's frame: %v", daemon.from)
	}
}
