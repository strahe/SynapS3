package db

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/strahe/synaps3/internal/config"
	"github.com/strahe/synaps3/internal/testpg"
	"github.com/strahe/synaps3/internal/testwait"
	"github.com/uptrace/bun"
)

func TestInstanceLockAdmitsOneHolderPerSchema(t *testing.T) {
	cfg, database := newInstanceLockSchema(t)
	parent, cancelParent := context.WithCancel(t.Context())
	defer cancelParent()
	_, release, err := LockInstance(parent, cfg)
	if err != nil {
		t.Fatalf("LockInstance() error = %v", err)
	}
	t.Cleanup(release)

	if _, _, err := LockInstance(t.Context(), cfg); !errors.Is(err, ErrInstanceLocked) {
		t.Fatalf("second LockInstance() error = %v, want %v", err, ErrInstanceLocked)
	}
	var holders int
	if err := database.NewRaw(`SELECT count(*) FROM pg_locks
		WHERE locktype = 'advisory' AND granted AND objsubid = 2
		  AND database = (SELECT oid FROM pg_database WHERE datname = current_database())
		  AND classid = 1398361651
		  AND objid = (SELECT oid FROM pg_namespace WHERE nspname = current_schema())`).Scan(t.Context(), &holders); err != nil {
		t.Fatalf("reading pg_locks: %v", err)
	}
	if holders != 1 {
		t.Fatalf("instance locks on the schema = %d, want 1", holders)
	}

	otherCfg, _ := newInstanceLockSchema(t)
	_, releaseOther, err := LockInstance(t.Context(), otherCfg)
	if err != nil {
		t.Fatalf("LockInstance() on another schema error = %v, want success", err)
	}
	releaseOther()

	cancelParent()
	if _, _, err := LockInstance(t.Context(), cfg); !errors.Is(err, ErrInstanceLocked) {
		t.Fatalf("LockInstance() after cancelling the holder's context error = %v, want %v", err, ErrInstanceLocked)
	}

	release()
	_, releaseAgain, err := LockInstance(t.Context(), cfg)
	if err != nil {
		t.Fatalf("LockInstance() right after release error = %v, want success", err)
	}
	releaseAgain()
}

func TestInstanceLockIsRestoredWhenItsSessionEnds(t *testing.T) {
	cfg, database := newInstanceLockSchema(t)
	lockCtx, release, err := lockInstance(t.Context(), cfg, 10*time.Millisecond)
	if err != nil {
		t.Fatalf("lockInstance() error = %v", err)
	}
	t.Cleanup(release)

	first := instanceLockHolder(t, database)
	terminateBackend(t, database, first)
	waitForInstanceLockHolder(t, database, func(pid int32) bool { return pid != 0 && pid != first })

	if err := lockCtx.Err(); err != nil {
		t.Fatalf("lock context ended after the session was restored: %v", context.Cause(lockCtx))
	}
	if _, _, err := LockInstance(t.Context(), cfg); !errors.Is(err, ErrInstanceLocked) {
		t.Fatalf("LockInstance() after the session was restored error = %v, want %v", err, ErrInstanceLocked)
	}
}

func TestInstanceLockContextEndsWhenAnotherHolderTakesOver(t *testing.T) {
	cfg, database := newInstanceLockSchema(t)
	lockCtx, release, err := lockInstance(t.Context(), cfg, 200*time.Millisecond)
	if err != nil {
		t.Fatalf("lockInstance() error = %v", err)
	}
	t.Cleanup(release)

	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	deadline := time.After(testwait.Timeout)
	var terminated int32
	for {
		if pid := instanceLockHolder(t, database); pid != 0 && pid != terminated {
			terminateBackend(t, database, pid)
			terminated = pid
		}
		_, releaseCompetitor, err := LockInstance(t.Context(), cfg)
		if err == nil {
			t.Cleanup(releaseCompetitor)
			break
		}
		if !errors.Is(err, ErrInstanceLocked) {
			t.Fatalf("competing LockInstance() error = %v", err)
		}
		select {
		case <-ticker.C:
		case <-deadline:
			t.Fatal("the competitor never took the lock")
		}
	}

	select {
	case <-lockCtx.Done():
	case <-time.After(testwait.Timeout):
		t.Fatal("lock context did not end after another holder took the lock")
	}
	if cause := context.Cause(lockCtx); !errors.Is(cause, ErrInstanceLockLost) {
		t.Fatalf("lock context cause = %v, want %v", cause, ErrInstanceLockLost)
	}
}

func TestInstanceLockWaitsForItsOwnSessionCutOffByTheNetwork(t *testing.T) {
	cfg, database := newInstanceLockSchema(t)
	proxy := newSessionProxy(t, cfg.DSN)
	proxied := cfg
	proxied.DSN = proxy.dsn
	lockCtx, release, err := lockInstance(t.Context(), proxied, 10*time.Millisecond)
	if err != nil {
		t.Fatalf("lockInstance() error = %v", err)
	}
	t.Cleanup(release)
	first := instanceLockHolder(t, database)

	requests := proxy.cutClients()
	proxy.waitForLockRequests(t, lockCtx, requests+2)

	proxy.cutServers()
	waitForInstanceLockHolder(t, database, func(pid int32) bool { return pid != 0 && pid != first })
	if err := lockCtx.Err(); err != nil {
		t.Fatalf("lock context ended after the session was restored: %v", context.Cause(lockCtx))
	}
}

func TestInstanceLockWaitsForItsOwnSessionWhoseLockReplyWasLost(t *testing.T) {
	cfg, database := newInstanceLockSchema(t)
	proxy := newSessionProxy(t, cfg.DSN)
	proxied := cfg
	proxied.DSN = proxy.dsn
	lockCtx, release, err := lockInstance(t.Context(), proxied, 10*time.Millisecond)
	if err != nil {
		t.Fatalf("lockInstance() error = %v", err)
	}
	t.Cleanup(release)
	first := instanceLockHolder(t, database)

	proxy.cutLockRequests(true)
	terminateBackend(t, database, first)
	cutOff := waitForInstanceLockHolder(t, database, func(pid int32) bool { return pid != 0 && pid != first })
	requests := proxy.cutLockRequests(false)
	proxy.waitForLockRequests(t, lockCtx, requests+2)

	proxy.cutServers()
	waitForInstanceLockHolder(t, database, func(pid int32) bool { return pid != 0 && pid != cutOff })
	if err := lockCtx.Err(); err != nil {
		t.Fatalf("lock context ended after the session was restored: %v", context.Cause(lockCtx))
	}
}

func TestInstanceLockSessionWithoutStartTimeMatchesByPID(t *testing.T) {
	start := time.Now()
	sessions := []lockSession{{pid: 7, start: &start}}
	if !(lockSession{pid: 7}).in(sessions) {
		t.Fatal("a session with a known pid and no start time is not matched")
	}
	other := start.Add(time.Second)
	if (lockSession{pid: 7, start: &other}).in(sessions) {
		t.Fatal("a session with a known pid and another start time is matched")
	}
}

// sessionProxy forwards connections to PostgreSQL, counts the lock requests
// they carry, and can cut either side of them. Its DSN uses the simple query
// protocol.
type sessionProxy struct {
	dsn      string
	listener net.Listener

	mu           sync.Mutex
	lockRequests int
	cutLocking   bool
	clients      []net.Conn
	servers      []net.Conn
	cut          []net.Conn
}

func newSessionProxy(t *testing.T, dsn string) *sessionProxy {
	t.Helper()
	parsed, err := pgx.ParseConfig(dsn)
	if err != nil {
		t.Fatalf("parsing DSN: %v", err)
	}
	if strings.HasPrefix(parsed.Host, "/") {
		t.Skip("needs a TCP connection to PostgreSQL")
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listening: %v", err)
	}
	p := &sessionProxy{listener: listener}
	host, port, _ := net.SplitHostPort(listener.Addr().String())
	if u, err := url.Parse(dsn); err == nil && (u.Scheme == "postgres" || u.Scheme == "postgresql") {
		query := u.Query()
		query.Del("host")
		query.Del("port")
		query.Set("default_query_exec_mode", "simple_protocol")
		u.Host, u.RawQuery = listener.Addr().String(), query.Encode()
		p.dsn = u.String()
	} else {
		p.dsn = dsn + " host=" + host + " port=" + port + " default_query_exec_mode=simple_protocol"
	}
	t.Cleanup(p.close)
	go p.serve(net.JoinHostPort(parsed.Host, strconv.Itoa(int(parsed.Port))))
	return p
}

func (p *sessionProxy) serve(target string) {
	for {
		client, err := p.listener.Accept()
		if err != nil {
			return
		}
		server, err := net.Dial("tcp", target)
		if err != nil {
			_ = client.Close()
			continue
		}
		p.mu.Lock()
		p.clients = append(p.clients, client)
		p.servers = append(p.servers, server)
		p.mu.Unlock()
		go p.forward(client, server)
		go func() { _, _ = io.Copy(client, server) }()
	}
}

// forward copies client to server. While cutLocking is set, it closes client
// and keeps server open right before it forwards a lock request.
func (p *sessionProxy) forward(client, server net.Conn) {
	buf := make([]byte, 64<<10)
	for {
		n, err := client.Read(buf)
		cut := false
		if bytes.Contains(buf[:n], []byte("pg_try_advisory_lock")) {
			p.mu.Lock()
			p.lockRequests++
			if cut = p.cutLocking; cut {
				_ = client.Close()
				p.cut = append(p.cut, server)
			}
			p.mu.Unlock()
		}
		if _, werr := server.Write(buf[:n]); werr != nil || err != nil || cut {
			return
		}
	}
}

// cutClients closes the client side of every open connection and keeps the
// server side open. It returns the number of lock requests forwarded so far.
func (p *sessionProxy) cutClients() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, conn := range p.clients {
		_ = conn.Close()
	}
	p.cut = append(p.cut, p.servers...)
	p.clients, p.servers = nil, nil
	return p.lockRequests
}

// cutLockRequests sets cutLocking and returns the number of lock requests
// forwarded so far.
func (p *sessionProxy) cutLockRequests(cut bool) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.cutLocking = cut
	return p.lockRequests
}

// cutServers closes the server side of the connections cutClients cut.
func (p *sessionProxy) cutServers() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, conn := range p.cut {
		_ = conn.Close()
	}
	p.cut = nil
}

// waitForLockRequests waits until the proxy has seen want lock requests and
// fails if lockCtx ends first.
func (p *sessionProxy) waitForLockRequests(t *testing.T, lockCtx context.Context, want int) {
	t.Helper()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	deadline := time.After(testwait.Timeout)
	for {
		p.mu.Lock()
		got := p.lockRequests
		p.mu.Unlock()
		if got >= want {
			return
		}
		select {
		case <-ticker.C:
		case <-lockCtx.Done():
			t.Fatalf("lock context ended while its own session still held the lock: %v", context.Cause(lockCtx))
		case <-deadline:
			t.Fatalf("proxy saw %d lock requests, want %d", got, want)
		}
	}
}

func (p *sessionProxy) close() {
	_ = p.listener.Close()
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, conn := range slices.Concat(p.clients, p.servers, p.cut) {
		_ = conn.Close()
	}
}

func newInstanceLockSchema(t *testing.T) (config.DatabaseConfig, *bun.DB) {
	t.Helper()
	cfg := config.DatabaseConfig{Driver: "postgres", DSN: testpg.SchemaDSN(t), MaxOpenConns: 1, MaxIdleConns: 1}
	database, err := New(cfg)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	t.Cleanup(func() {
		if err := database.Close(); err != nil {
			t.Errorf("close PostgreSQL test database: %v", err)
		}
	})
	return cfg, database
}

// instanceLockHolder returns the backend holding the instance lock of the
// schema database uses, or 0.
func instanceLockHolder(t *testing.T, database *bun.DB) int32 {
	t.Helper()
	var pid int32
	if err := database.NewRaw(`SELECT COALESCE((SELECT pid FROM pg_locks
		WHERE locktype = 'advisory' AND granted AND objsubid = 2
		  AND database = (SELECT oid FROM pg_database WHERE datname = current_database())
		  AND classid = ?
		  AND objid = (SELECT oid FROM pg_namespace WHERE nspname = current_schema())), 0)`, instanceLockClass).Scan(t.Context(), &pid); err != nil {
		t.Fatalf("reading the instance lock holder: %v", err)
	}
	return pid
}

// waitForInstanceLockHolder waits until done accepts the holder and returns it.
func waitForInstanceLockHolder(t *testing.T, database *bun.DB, done func(pid int32) bool) int32 {
	t.Helper()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	deadline := time.After(testwait.Timeout)
	for {
		pid := instanceLockHolder(t, database)
		if done(pid) {
			return pid
		}
		select {
		case <-ticker.C:
		case <-deadline:
			t.Fatal("the instance lock holder did not change as expected")
		}
	}
}

func terminateBackend(t *testing.T, database *bun.DB, pid int32) {
	t.Helper()
	if pid == 0 {
		t.Fatal("no backend holds the instance lock")
	}
	if _, err := database.ExecContext(t.Context(), `SELECT pg_terminate_backend(?)`, pid); err != nil {
		t.Fatalf("terminating backend %d: %v", pid, err)
	}
}
