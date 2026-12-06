// relay-mesh binds Relay's daemons to each other with authenticated, held connections and carries events between
// them. It never polls: what it knows about a route comes from real events (see events.go).
package main

import (
	"bufio"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"
)

// The last stamped runs kept per route for its percentiles.
const window = 100

// Connections still in their TLS handshake. There is no handshake deadline; this declared capacity bounds them.
const handshakeCapacity = 64

type config struct {
	ID     string            `json:"id"`
	Bind   string            `json:"bind"`
	Peers  map[string]string `json:"peers"`
	Events *eventConfig      `json:"events,omitempty"`
	// Local services this node offers its peers, and local ports that lead to a peer's service (forward.go).
	Services map[string]serviceConfig `json:"services,omitempty"`
	Forwards []forwardConfig          `json:"forwards,omitempty"`
	// Direct crew events and their log (crew.go).
	Crew *crewConfig `json:"crew,omitempty"`
}

type link struct {
	To        string `json:"to"`
	Connected bool   `json:"connected"`
	// Timing from stamped events: each run's round trip less the receiver's residence.
	Samples int    `json:"samples"`
	P50     int64  `json:"p50_us"`
	P95     int64  `json:"p95_us"`
	P99     int64  `json:"p99_us"`
	LastRun string `json:"last_run,omitempty"`
	// When the link last came up or was found gone, in Unix seconds. Presence reads it as the time of that event.
	Since float64 `json:"since,omitempty"`
}

type report struct {
	ID    string `json:"id"`
	Links []link `json:"links"`
}

type linkState struct {
	up      bool
	seen    bool // found up or gone at least once; a route never used is neither
	changed time.Time
	runs    []int64
	next    int
	last    time.Time
}

type mesh struct {
	cfg      config
	mu       sync.Mutex
	links    map[string]*linkState
	observed map[string]report          // each peer's own report, from its latest notice
	heard    map[string]map[string]bool // peer -> routes it reports gone
	events   *eventService
	forward  *forwarder
	// Status is published on events. A send here asks the writer for one snapshot.
	changed    chan struct{}
	handshakes chan struct{}
}

func newMesh(dir string, cfg config, client *tls.Config) (*mesh, error) {
	if !nodeName.MatchString(cfg.ID) || len(cfg.Peers) == 0 {
		return nil, fmt.Errorf("invalid mesh identity or empty peer list")
	}
	m := &mesh{cfg: cfg, links: map[string]*linkState{}, observed: map[string]report{}, heard: map[string]map[string]bool{},
		changed: make(chan struct{}, 1), handshakes: make(chan struct{}, handshakeCapacity)}
	for id := range cfg.Peers {
		if !nodeName.MatchString(id) || id == cfg.ID {
			return nil, fmt.Errorf("invalid peer")
		}
		m.links[id] = &linkState{}
	}
	events, err := newEventService(dir, cfg, client)
	if err != nil {
		return nil, err
	}
	events.meshEvents = meshEvents{changed: m.publish, linked: m.linked, ran: m.ran, noticed: m.noticed,
		arrived: m.arrived, report: m.local}
	m.events = events
	if m.forward, err = newForwarder(m, cfg); err != nil {
		return nil, err
	}
	return m, nil
}

func (m *mesh) publish() {
	select {
	case m.changed <- struct{}{}:
	default:
	}
}

// linked is this node finding its route to a peer up, or gone. A change goes to every other peer as a notice.
func (m *mesh) linked(peer string, up bool) {
	m.mu.Lock()
	s := m.links[peer]
	changed := s.up != up || !s.seen
	s.up, s.seen = up, true
	if changed {
		s.changed = time.Now()
	}
	if !up {
		delete(m.observed, peer)
	}
	m.mu.Unlock()
	if !up {
		m.forward.peerGone(peer)
	}
	if !changed {
		return
	}
	m.publish()
	state := "gone"
	if up {
		state = "up"
	}
	m.events.broadcast(state, peer)
}

// ran records one stamped exchange with a peer: a real event timed by its own stamps.
func (m *mesh) ran(peer string, roundTrip, residence time.Duration) {
	wire := max(0, (roundTrip - residence).Microseconds())
	m.mu.Lock()
	s := m.links[peer]
	if len(s.runs) < window {
		s.runs = append(s.runs, wire)
	} else {
		s.runs[s.next] = wire
		s.next = (s.next + 1) % window
	}
	s.last = time.Now()
	m.mu.Unlock()
	m.publish()
}

func (m *mesh) noticed(from string, n notice) {
	m.mu.Lock()
	if m.heard[from] == nil {
		m.heard[from] = map[string]bool{}
	}
	if n.State == "gone" {
		m.heard[from][n.Route] = true
	} else {
		delete(m.heard[from], n.Route)
	}
	if n.Report != nil && n.Report.ID == from {
		m.observed[from] = *n.Report
	}
	m.mu.Unlock()
	m.publish()
}

// arrived is a peer connecting to this node: it is there, so this node connects back if it holds no connection.
func (m *mesh) arrived(from string) {
	if peer := m.events.peers[from]; peer != nil {
		go peer.ensure()
	}
}

func (m *mesh) gone() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	var routes []string
	for name, s := range m.links {
		if s.seen && !s.up {
			routes = append(routes, name)
		}
	}
	sort.Strings(routes)
	return routes
}

func (m *mesh) local() report {
	m.mu.Lock()
	defer m.mu.Unlock()
	r := report{ID: m.cfg.ID, Links: make([]link, 0, len(m.links))}
	for name, s := range m.links {
		l := link{To: name, Connected: s.up, Samples: len(s.runs)}
		if !s.changed.IsZero() {
			l.Since = float64(s.changed.UnixMicro()) / 1e6
		}
		if len(s.runs) > 0 {
			ordered := append([]int64(nil), s.runs...)
			sort.Slice(ordered, func(i, j int) bool { return ordered[i] < ordered[j] })
			q := func(p int) int64 { return ordered[(len(ordered)*p+99)/100-1] }
			l.P50, l.P95, l.P99 = q(50), q(95), q(99)
			l.LastRun = s.last.UTC().Format(time.RFC3339Nano)
		}
		r.Links = append(r.Links, l)
	}
	sort.Slice(r.Links, func(i, j int) bool { return r.Links[i].To < r.Links[j].To })
	return r
}

// Probes from nodes of the earlier version, which still poll. This node answers them and asks nothing.
type probe struct {
	Sequence uint64 `json:"seq"`
	Collect  bool   `json:"collect,omitempty"`
}
type pong struct {
	Sequence uint64  `json:"seq"`
	Report   *report `json:"report,omitempty"`
}

func (m *mesh) serve(conn *tls.Conn) {
	defer conn.Close()
	select {
	case m.handshakes <- struct{}{}:
	default:
		return
	}
	if raw, ok := conn.NetConn().(syscall.Conn); ok {
		if control, err := raw.SyscallConn(); err == nil {
			oneShot("tcp", "", control)
		}
	}
	err := conn.Handshake()
	<-m.handshakes
	if err != nil {
		return
	}
	cert := conn.ConnectionState().PeerCertificates[0]
	from := cert.Subject.CommonName
	if _, allowed := m.cfg.Peers[from]; !allowed || cert.VerifyHostname(from) != nil {
		return
	}
	switch conn.ConnectionState().NegotiatedProtocol {
	case eventALPN:
		m.events.serve(conn, from)
		return
	case streamALPN:
		m.forward.serve(conn, from)
		return
	}
	scan := bufio.NewScanner(conn)
	scan.Buffer(make([]byte, 1024), 4096)
	out := json.NewEncoder(conn)
	for scan.Scan() {
		var in probe
		if json.Unmarshal(scan.Bytes(), &in) != nil || in.Sequence == 0 {
			return
		}
		answer := pong{Sequence: in.Sequence}
		if in.Collect {
			r := m.local()
			answer.Report = &r
		}
		if out.Encode(answer) != nil {
			return
		}
	}
}

func (m *mesh) snapshot(path string) error {
	reports := []report{m.local()}
	// Each route and the nodes that report it gone, this one included.
	gone := map[string][]string{}
	for _, route := range m.gone() {
		gone[route] = append(gone[route], m.cfg.ID)
	}
	m.mu.Lock()
	for _, remote := range m.observed {
		reports = append(reports, remote)
	}
	for reporter, routes := range m.heard {
		for route := range routes {
			gone[route] = append(gone[route], reporter)
		}
	}
	m.mu.Unlock()
	for _, reporters := range gone {
		sort.Strings(reporters)
	}
	sort.Slice(reports, func(i, j int) bool { return reports[i].ID < reports[j].ID })
	status := m.events.status()
	value := struct {
		ID string `json:"id"`
		At int64  `json:"at_ms"`
		// The daemon that wrote this. A reader learns it has exited from the kernel, not from the file's age.
		PID     int                 `json:"pid"`
		Start   string              `json:"start,omitempty"`
		Reports []report            `json:"reports"`
		Gone    map[string][]string `json:"gone,omitempty"`
		Events  eventStatus         `json:"events"`
		Forward forwardStatus       `json:"forward"`
	}{m.cfg.ID, time.Now().UnixMilli(), os.Getpid(), processStart(), reports, gone, status, m.forward.status()}
	data, err := json.Marshal(value)
	if err != nil {
		return err
	}
	if err = os.WriteFile(path+".new", data, 0600); err != nil {
		return err
	}
	return os.Rename(path+".new", path)
}

var nodeName = regexp.MustCompile(`^[a-z][a-z0-9-]{0,62}$`)

func makeCSR(dir, id string) error {
	if !nodeName.MatchString(id) {
		return fmt.Errorf("invalid node id")
	}
	keyPath := filepath.Join(dir, "key.pem")
	var key *ecdsa.PrivateKey
	if data, err := os.ReadFile(keyPath); err == nil {
		block, _ := pem.Decode(data)
		if block == nil {
			return fmt.Errorf("invalid private key")
		}
		key, err = x509.ParseECPrivateKey(block.Bytes)
		if err != nil {
			return err
		}
	} else {
		if !os.IsNotExist(err) {
			return err
		}
		key, err = ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			return err
		}
		encoded, err := x509.MarshalECPrivateKey(key)
		if err != nil {
			return err
		}
		if err = os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: encoded}), 0600); err != nil {
			return err
		}
	}
	csr, err := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{Subject: pkix.Name{CommonName: id}, DNSNames: []string{id}}, key)
	if err != nil {
		return err
	}
	return pem.Encode(os.Stdout, &pem.Block{Type: "CERTIFICATE REQUEST", Bytes: csr})
}

func run(dir string) error {
	data, err := os.ReadFile(filepath.Join(dir, "config.json"))
	if err != nil {
		return err
	}
	var cfg config
	if err = json.Unmarshal(data, &cfg); err != nil {
		return err
	}
	cert, err := tls.LoadX509KeyPair(filepath.Join(dir, "cert.pem"), filepath.Join(dir, "key.pem"))
	if err != nil {
		return err
	}
	caPEM, err := os.ReadFile(filepath.Join(dir, "ca.pem"))
	if err != nil {
		return err
	}
	ca := x509.NewCertPool()
	if !ca.AppendCertsFromPEM(caPEM) {
		return fmt.Errorf("invalid mesh CA")
	}
	server := &tls.Config{Certificates: []tls.Certificate{cert}, ClientCAs: ca, ClientAuth: tls.RequireAndVerifyClientCert,
		MinVersion: tls.VersionTLS13, NextProtos: []string{eventALPN, streamALPN}}
	client := &tls.Config{Certificates: []tls.Certificate{cert}, RootCAs: ca, MinVersion: tls.VersionTLS13}
	m, err := newMesh(dir, cfg, client)
	if err != nil {
		return err
	}
	defer m.events.close()
	defer m.forward.close()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	// No kernel keepalive: a route is found gone by the send that needs it.
	plain, err := (&net.ListenConfig{KeepAlive: -1}).Listen(ctx, "tcp", cfg.Bind)
	if err != nil {
		return err
	}
	listener := tls.NewListener(plain, server)
	defer listener.Close()
	if err := m.events.start(); err != nil {
		return err
	}
	if err := m.forward.start(); err != nil {
		return err
	}
	go func() {
		<-ctx.Done()
		listener.Close()
	}()
	status := filepath.Join(dir, "status.json")
	written := make(chan struct{})
	m.publish()
	go func() {
		defer close(written)
		for {
			select {
			case <-ctx.Done():
				// A clean exit takes its status with it; a crash is seen by the reader through the process.
				os.Remove(status)
				return
			case <-m.changed:
				if err := m.snapshot(status); err != nil {
					log.Print(err)
				}
			}
		}
	}()
	defer func() { stop(); <-written }()
	m.events.bind()
	for {
		conn, err := listener.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		go m.serve(conn.(*tls.Conn))
	}
}

func main() {
	lab := flag.Bool("preview-lab", false, "run the isolated verification-to-preview exercise")
	labRecover := flag.Bool("lab-recover", false, "withhold the first result and read the stored one")
	dir := flag.String("config-dir", ".", "mesh configuration directory")
	csr := flag.String("csr", "", "create or read the node key and print a certificate request")
	eventTo := flag.String("event-to", "", "submit an artifact verification event to this peer")
	eventID := flag.String("event-id", "", "UUID of the event")
	digest := flag.String("sha256", "", "expected artifact SHA-256")
	restore := flag.String("route-restore", "", "clear a broken route to this peer")
	evidence := flag.String("evidence", "", "what repaired the route")
	flag.Parse()
	var err error
	if *lab {
		err = runPreviewLab(*labRecover, os.Stdout)
	} else if *csr != "" {
		err = makeCSR(*dir, *csr)
	} else if *eventTo != "" {
		err = eventCommand(*dir, *eventTo, *eventID, *digest)
	} else if *restore != "" {
		err = restoreCommand(*dir, *restore, *evidence)
	} else if flag.NArg() != 0 || *eventID != "" || *digest != "" || *evidence != "" {
		err = fmt.Errorf("event options require -event-to or -route-restore")
	} else {
		err = run(*dir)
	}
	if err != nil {
		log.Fatal(err)
	}
}

// processStart identifies this process beyond its PID, so a reader is not fooled by a reused PID. On Linux it is the
// start time field of /proc/self/stat; elsewhere it is empty.
func processStart() string {
	stat, err := os.ReadFile("/proc/self/stat")
	if err != nil {
		return ""
	}
	end := strings.LastIndexByte(string(stat), ')')
	if end < 0 {
		return ""
	}
	fields := strings.Fields(string(stat[end+1:]))
	if len(fields) < 20 {
		return ""
	}
	return fields[19]
}
