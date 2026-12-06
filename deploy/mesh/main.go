// relay-mesh maintains authenticated peer connections and measures application RTT.
//
// The mesh keeps one declared rhythm, like a chain's slot: a probe goes to every peer each slot, and a peer that
// misses the declared number of slots is gone. The node that notices first closes the route's exchanges and tells
// every other peer in its next probe. Nothing else in the mesh waits on a clock.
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
	"sync"
	"time"
)

const window = 100

type rhythm struct {
	SlotMS      int `json:"slot_ms,omitempty"`
	MissedSlots int `json:"missed_slots,omitempty"`
}

func (r rhythm) slot() time.Duration {
	if r.SlotMS == 0 {
		return 300 * time.Millisecond
	}
	return time.Duration(r.SlotMS) * time.Millisecond
}

// window is how long a peer has to answer before it has missed its declared slots.
func (r rhythm) window() time.Duration {
	missed := r.MissedSlots
	if missed == 0 {
		missed = 6
	}
	return time.Duration(missed) * r.slot()
}

func (r rhythm) valid() bool {
	return (r.SlotMS == 0 || r.SlotMS >= 10 && r.SlotMS <= 10000) && (r.MissedSlots == 0 || r.MissedSlots >= 2 && r.MissedSlots <= 100)
}

type config struct {
	ID        string            `json:"id"`
	Bind      string            `json:"bind"`
	Peers     map[string]string `json:"peers"`
	Collector bool              `json:"collector"`
	Rhythm    rhythm            `json:"rhythm,omitempty"`
	Events    *eventConfig      `json:"events,omitempty"`
}

type link struct {
	To        string `json:"to"`
	Connected bool   `json:"connected"`
	Samples   int    `json:"samples"`
	P50       int64  `json:"p50_us"`
	P95       int64  `json:"p95_us"`
	P99       int64  `json:"p99_us"`
}

type report struct {
	ID    string `json:"id"`
	Links []link `json:"links"`
}

type probe struct {
	Sequence uint64 `json:"seq"`
	Collect  bool   `json:"collect,omitempty"`
	// Routes the sender has seen go: its part of the mesh's shared view.
	Gone []string `json:"gone,omitempty"`
}
type pong struct {
	Sequence uint64  `json:"seq"`
	Report   *report `json:"report,omitempty"`
}

type series struct {
	up      bool
	seen    bool
	samples []int64
	next    int
}
type observation struct {
	report report
	at     time.Time
}
type mesh struct {
	cfg      config
	mu       sync.Mutex
	series   map[string]*series
	observed map[string]observation
	heard    map[string][]string // peer -> routes it reports gone
	events   *eventService
}

func (m *mesh) update(to string, rtt time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s := m.series[to]
	s.up, s.seen = true, true
	if len(s.samples) < window {
		s.samples = append(s.samples, rtt.Microseconds())
		return
	}
	s.samples[s.next] = rtt.Microseconds()
	s.next = (s.next + 1) % window
}

// lost is this node noticing that its route to a peer is gone. Exchanges on the route end now, and the next probe to
// every other peer carries the news.
func (m *mesh) lost(to string) {
	m.mu.Lock()
	s := m.series[to]
	was := s.up
	s.up = false
	s.samples = s.samples[:0]
	s.next = 0
	delete(m.observed, to)
	m.mu.Unlock()
	if was && m.events != nil {
		m.events.routeGone(to)
	}
}

func (m *mesh) gone() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	var routes []string
	for name, s := range m.series {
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
	r := report{ID: m.cfg.ID, Links: make([]link, 0, len(m.series))}
	for name, s := range m.series {
		l := link{To: name, Connected: s.up, Samples: len(s.samples)}
		if len(s.samples) > 0 {
			ordered := append([]int64(nil), s.samples...)
			sort.Slice(ordered, func(i, j int) bool { return ordered[i] < ordered[j] })
			q := func(p int) int64 { return ordered[(len(ordered)*p+99)/100-1] }
			l.P50, l.P95, l.P99 = q(50), q(95), q(99)
		}
		r.Links = append(r.Links, l)
	}
	sort.Slice(r.Links, func(i, j int) bool { return r.Links[i].To < r.Links[j].To })
	return r
}

func (m *mesh) serve(conn *tls.Conn) {
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(m.cfg.Rhythm.window()))
	if conn.Handshake() != nil {
		return
	}
	cert := conn.ConnectionState().PeerCertificates[0]
	if _, allowed := m.cfg.Peers[cert.Subject.CommonName]; !allowed {
		return
	}
	if cert.VerifyHostname(cert.Subject.CommonName) != nil {
		return
	}
	if conn.ConnectionState().NegotiatedProtocol == eventALPN {
		if m.events != nil && m.events.receive[cert.Subject.CommonName] {
			m.events.serve(conn, cert.Subject.CommonName)
		}
		return
	}
	scan := bufio.NewScanner(conn)
	scan.Buffer(make([]byte, 1024), 4096)
	out := json.NewEncoder(conn)
	from := cert.Subject.CommonName
	for {
		// The peer probes once a slot; one that misses its declared slots is gone.
		conn.SetDeadline(time.Now().Add(m.cfg.Rhythm.window()))
		if !scan.Scan() {
			return
		}
		var in probe
		if json.Unmarshal(scan.Bytes(), &in) != nil || in.Sequence == 0 {
			return
		}
		m.mu.Lock()
		if len(in.Gone) == 0 {
			delete(m.heard, from)
		} else {
			m.heard[from] = in.Gone
		}
		m.mu.Unlock()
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

func (m *mesh) peer(ctx context.Context, id, address string, client *tls.Config) {
	slot := time.NewTicker(m.cfg.Rhythm.slot())
	defer slot.Stop()
	for ctx.Err() == nil {
		if err := m.exchange(ctx, id, address, client); err != nil {
			m.lost(id)
			// Try again at the next slot.
			select {
			case <-ctx.Done():
				return
			case <-slot.C:
			}
		}
	}
}

func (m *mesh) exchange(ctx context.Context, id, address string, client *tls.Config) error {
	options := client.Clone()
	options.ServerName = id
	// One SYN for the connect; the handshake has the declared window, like any probe.
	dialer := tls.Dialer{NetDialer: &net.Dialer{Control: oneShot, KeepAlive: -1}, Config: options}
	handshake, cancel := context.WithTimeout(ctx, m.cfg.Rhythm.window())
	conn, err := dialer.DialContext(handshake, "tcp", address)
	cancel()
	if err != nil {
		return err
	}
	defer conn.Close()
	scan := bufio.NewScanner(conn)
	scan.Buffer(make([]byte, 1024), 16*1024)
	out := json.NewEncoder(conn)
	tick := time.NewTicker(m.cfg.Rhythm.slot())
	defer tick.Stop()
	for seq := uint64(1); ; seq++ {
		collect := m.cfg.Collector && seq%5 == 1
		conn.SetDeadline(time.Now().Add(m.cfg.Rhythm.window()))
		start := time.Now()
		if err := out.Encode(probe{Sequence: seq, Collect: collect, Gone: m.gone()}); err != nil {
			return err
		}
		if !scan.Scan() {
			return fmt.Errorf("peer response ended: %v", scan.Err())
		}
		rtt := time.Since(start)
		var response pong
		if json.Unmarshal(scan.Bytes(), &response) != nil || response.Sequence != seq {
			return fmt.Errorf("unexpected peer response")
		}
		if !collect {
			m.update(id, rtt)
		}
		if collect && response.Report != nil && response.Report.ID == id {
			m.mu.Lock()
			m.observed[id] = observation{report: *response.Report, at: time.Now()}
			m.mu.Unlock()
		}
		select {
		case <-ctx.Done():
			return nil
		case <-tick.C:
		}
	}
}

func (m *mesh) snapshot(path string) error {
	local := m.local()
	reports := []report{local}
	// Each route and the nodes that report it gone, this one included.
	gone := map[string][]string{}
	for _, route := range m.gone() {
		gone[route] = append(gone[route], m.cfg.ID)
	}
	m.mu.Lock()
	// A peer's report leaves with its route, so every one here is current.
	for _, remote := range m.observed {
		reports = append(reports, remote.report)
	}
	for reporter, routes := range m.heard {
		for _, route := range routes {
			gone[route] = append(gone[route], reporter)
		}
	}
	m.mu.Unlock()
	for _, reporters := range gone {
		sort.Strings(reporters)
	}
	sort.Slice(reports, func(i, j int) bool { return reports[i].ID < reports[j].ID })
	var events *eventStatus
	if m.events != nil {
		status := m.events.status()
		events = &status
	}
	value := struct {
		At      int64               `json:"at_ms"`
		Rhythm  rhythm              `json:"rhythm"`
		Reports []report            `json:"reports"`
		Gone    map[string][]string `json:"gone,omitempty"`
		Events  *eventStatus        `json:"events,omitempty"`
	}{time.Now().UnixMilli(), rhythm{int(m.cfg.Rhythm.slot() / time.Millisecond), int(m.cfg.Rhythm.window() / m.cfg.Rhythm.slot())}, reports, gone, events}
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
	m := mesh{series: map[string]*series{}, observed: map[string]observation{}, heard: map[string][]string{}}
	if err = json.Unmarshal(data, &m.cfg); err != nil {
		return err
	}
	if !nodeName.MatchString(m.cfg.ID) || len(m.cfg.Peers) == 0 {
		return fmt.Errorf("invalid mesh identity or empty peer list")
	}
	if !m.cfg.Rhythm.valid() {
		return fmt.Errorf("invalid rhythm: slot_ms 10-10000, missed_slots 2-100")
	}
	for id := range m.cfg.Peers {
		if !nodeName.MatchString(id) || id == m.cfg.ID {
			return fmt.Errorf("invalid peer")
		}
		m.series[id] = &series{}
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
	server := &tls.Config{Certificates: []tls.Certificate{cert}, ClientCAs: ca, ClientAuth: tls.RequireAndVerifyClientCert, MinVersion: tls.VersionTLS13}
	client := &tls.Config{Certificates: []tls.Certificate{cert}, RootCAs: ca, MinVersion: tls.VersionTLS13}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if m.cfg.Events != nil {
		m.events, err = newEventService(dir, m.cfg, client)
		if err != nil {
			return err
		}
		defer m.events.close()
		if len(m.events.receive) > 0 {
			server.NextProtos = []string{eventALPN}
		}
	}
	// No kernel keepalive: the rhythm is the mesh's only detector.
	plain, err := (&net.ListenConfig{KeepAlive: -1}).Listen(ctx, "tcp", m.cfg.Bind)
	if err != nil {
		return err
	}
	listener := tls.NewListener(plain, server)
	defer listener.Close()
	if m.events != nil {
		if err := m.events.start(); err != nil {
			return err
		}
	}
	for id, address := range m.cfg.Peers {
		go m.peer(ctx, id, address, client)
	}
	go func() {
		<-ctx.Done()
		listener.Close()
	}()
	go func() {
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			if err := m.snapshot(filepath.Join(dir, "status.json")); err != nil {
				log.Print(err)
			}
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
	for {
		conn, err := listener.Accept()
		if err != nil {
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
