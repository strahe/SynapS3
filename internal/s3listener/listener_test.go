package s3listener

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"testing"
	"time"

	"github.com/strahe/synaps3/internal/testwait"
)

func TestBudgets(t *testing.T) {
	const timeout = time.Minute
	type call struct {
		write   bool
		blocked time.Duration
		moved   int
	}
	read := func(blocked time.Duration, moved int) call { return call{false, blocked, moved} }
	write := func(blocked time.Duration, moved int) call { return call{true, blocked, moved} }

	tests := []struct {
		name          string
		calls         []call
		wantReadLeft  time.Duration
		wantWriteLeft time.Duration
	}{
		{
			name:          "a trickled request header uses the read budget up",
			calls:         []call{read(59*time.Second, 1), read(time.Second, 1)},
			wantReadLeft:  0,
			wantWriteLeft: timeout,
		},
		{
			name: "idle time before answered requests does not add up",
			calls: []call{
				read(40*time.Second, 500), write(0, 200),
				read(40*time.Second, 500), write(0, 200),
				read(40*time.Second, 500), write(0, 200),
			},
			wantReadLeft:  timeout,
			wantWriteLeft: timeout,
		},
		{
			name:          "an upload that moves progressBytes starts the read budget over",
			calls:         []call{read(30*time.Second, progressBytes/2), read(29*time.Second, progressBytes/2)},
			wantReadLeft:  timeout,
			wantWriteLeft: timeout,
		},
		{
			name:          "an upload slower than that runs past the read budget",
			calls:         []call{read(40*time.Second, progressBytes/2), read(30*time.Second, progressBytes/4)},
			wantReadLeft:  -10 * time.Second,
			wantWriteLeft: timeout,
		},
		{
			name:          "a download that moves progressBytes starts the write budget over",
			calls:         []call{write(30*time.Second, progressBytes/2), write(29*time.Second, progressBytes/2)},
			wantReadLeft:  timeout,
			wantWriteLeft: timeout,
		},
		{
			name:          "a download slower than that runs past the write budget",
			calls:         []call{write(40*time.Second, progressBytes/2), write(30*time.Second, progressBytes/4)},
			wantReadLeft:  timeout,
			wantWriteLeft: -10 * time.Second,
		},
		{
			name:          "a write that sends nothing leaves the read budget as it is",
			calls:         []call{read(30*time.Second, 100), write(time.Second, 0)},
			wantReadLeft:  30 * time.Second,
			wantWriteLeft: 59 * time.Second,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := newConn(nil, timeout, timeout)
			for _, call := range tt.calls {
				d := &c.read
				if call.write {
					d = &c.write
				}
				c.settle(d, call.blocked, call.moved)
			}
			if got := c.read.budget.left(); got != tt.wantReadLeft {
				t.Errorf("read budget left = %v, want %v", got, tt.wantReadLeft)
			}
			if got := c.write.budget.left(); got != tt.wantWriteLeft {
				t.Errorf("write budget left = %v, want %v", got, tt.wantWriteLeft)
			}
		})
	}
}

func TestReadIsGivenOnlyTheBudgetThatIsLeft(t *testing.T) {
	rec := &recorder{}
	c := newConn(rec, time.Minute, time.Minute)
	c.settle(&c.read, 40*time.Second, 1)

	before := time.Now()
	if _, err := c.Read(make([]byte, 1)); err != nil {
		t.Fatal(err)
	}
	requireDeadline(t, rec.readDeadline, before, time.Now(), 20*time.Second)
}

func TestDeadlineSetThroughConnectionCannotExtendTheBudget(t *testing.T) {
	for name, deadline := range map[string]time.Time{
		"later than the budget": time.Now().Add(time.Hour),
		"cleared":               {},
	} {
		t.Run(name, func(t *testing.T) {
			rec := &recorder{}
			c := newConn(rec, time.Minute, time.Minute)
			if err := c.SetReadDeadline(deadline); err != nil {
				t.Fatal(err)
			}

			before := time.Now()
			if _, err := c.Read(make([]byte, 1)); err != nil {
				t.Fatal(err)
			}
			requireDeadline(t, rec.readDeadline, before, time.Now(), time.Minute)
		})
	}
}

func TestWritePiecesEndWhereTheBudgetStartsOver(t *testing.T) {
	rec := &recorder{}
	c := newConn(rec, time.Minute, time.Minute)
	c.settle(&c.write, 40*time.Second, progressBytes-100)

	before := time.Now()
	n, err := c.Write(make([]byte, 2*progressBytes))
	if err != nil || n != 2*progressBytes {
		t.Fatalf("Write() = %d, %v; want %d", n, err, 2*progressBytes)
	}
	if want := []int{100, progressBytes, progressBytes - 100}; !slices.Equal(rec.writes, want) {
		t.Fatalf("piece sizes = %v, want %v", rec.writes, want)
	}
	requireDeadline(t, rec.writeDeadline, before, time.Now(), time.Minute)
}

func TestReadFromSilentClientTimesOut(t *testing.T) {
	server, _ := connect(t, 20*time.Millisecond, time.Hour)
	requireTimeout(t, func() error {
		_, err := server.Read(make([]byte, 1))
		return err
	})
}

func TestWriteToClientThatStopsReadingTimesOut(t *testing.T) {
	server, _ := connect(t, time.Hour, 20*time.Millisecond)
	chunk := make([]byte, 1<<20)
	requireTimeout(t, func() error {
		for {
			if _, err := server.Write(chunk); err != nil {
				return err
			}
		}
	})
}

func TestDeadlineSetThroughConnectionApplies(t *testing.T) {
	server, _ := connect(t, time.Hour, time.Hour)
	if err := server.SetReadDeadline(time.Now()); err != nil {
		t.Fatal(err)
	}
	requireTimeout(t, func() error {
		_, err := server.Read(make([]byte, 1))
		return err
	})
}

func TestWriteLargerThanOnePieceArrivesWhole(t *testing.T) {
	server, client := connect(t, time.Hour, time.Hour)
	want := make([]byte, 5*progressBytes+123)
	for i := range want {
		want[i] = byte(i)
	}
	written := make(chan error, 1)
	go func() {
		n, err := server.Write(want)
		if err == nil && n != len(want) {
			err = fmt.Errorf("Write() = %d, want %d", n, len(want))
		}
		written <- err
	}()

	got := make([]byte, len(want))
	if err := client.SetReadDeadline(time.Now().Add(testwait.Timeout)); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadFull(client, got); err != nil {
		t.Fatal(err)
	}
	if err := <-written; err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatal("client received different bytes than the server wrote")
	}
}

func TestCloseWriteReachesTheClient(t *testing.T) {
	server, client := connect(t, time.Hour, time.Hour)
	half, ok := server.(interface{ CloseWrite() error })
	if !ok {
		t.Fatal("wrapped connection has no CloseWrite")
	}
	if err := half.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	if err := client.SetReadDeadline(time.Now().Add(testwait.Timeout)); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
		t.Fatalf("client Read() error = %v, want EOF", err)
	}
}

func connect(t *testing.T, readTimeout, writeTimeout time.Duration) (server, client net.Conn) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	wrapped := Wrap(readTimeout, writeTimeout)(ln)
	t.Cleanup(func() { _ = wrapped.Close() })

	client, err = net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })

	server, err = wrapped.Accept()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = server.Close() })
	return server, client
}

func requireTimeout(t *testing.T, call func() error) {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- call() }()
	select {
	case err := <-done:
		var netErr net.Error
		if !errors.As(err, &netErr) || !netErr.Timeout() {
			t.Fatalf("error = %v, want a timeout", err)
		}
	case <-time.After(testwait.Timeout):
		t.Fatal("call did not time out")
	}
}

// recorder is a connection that never blocks and records how it was used.
type recorder struct {
	net.Conn
	readDeadline  time.Time
	writeDeadline time.Time
	writes        []int
}

func (r *recorder) Read([]byte) (int, error) { return 1, nil }

func (r *recorder) Write(p []byte) (int, error) {
	r.writes = append(r.writes, len(p))
	return len(p), nil
}

func (r *recorder) SetReadDeadline(t time.Time) error {
	r.readDeadline = t
	return nil
}

func (r *recorder) SetWriteDeadline(t time.Time) error {
	r.writeDeadline = t
	return nil
}

// requireDeadline checks that a call started between before and after was
// given want to finish.
func requireDeadline(t *testing.T, got, before, after time.Time, want time.Duration) {
	t.Helper()
	if got.Before(before.Add(want)) || got.After(after.Add(want)) {
		t.Fatalf("deadline is %v after the call started, want %v", got.Sub(before), want)
	}
}
