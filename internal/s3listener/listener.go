// Package s3listener times out reads and writes on S3 connections that stop
// making progress.
//
// Each direction of a connection has a budget: the total time its reads, or
// its writes, may spend blocked. Moving progressBytes in a direction starts
// that direction's budget over, and sending data starts the read budget over.
// A read or write that would outlast its budget fails with a timeout.
//
// A deadline set through the connection still applies: the earlier of it and
// the end of the budget wins.
package s3listener

import (
	"errors"
	"net"
	"sync"
	"time"
)

// progressBytes is how much a direction must move within its timeout.
const progressBytes = 8 << 10

// Wrap returns a wrapper that applies the timeouts to every connection the
// listener accepts. Both timeouts must be positive.
func Wrap(readTimeout, writeTimeout time.Duration) func(net.Listener) net.Listener {
	return func(ln net.Listener) net.Listener {
		return &listener{Listener: ln, readTimeout: readTimeout, writeTimeout: writeTimeout}
	}
}

type listener struct {
	net.Listener
	readTimeout  time.Duration
	writeTimeout time.Duration
}

func (l *listener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return newConn(c, l.readTimeout, l.writeTimeout), nil
}

type conn struct {
	net.Conn

	mu    sync.Mutex
	read  direction
	write direction
}

type direction struct {
	budget   budget
	deadline time.Time // set through the connection
	limit    time.Time // end of the budget for the call in progress
}

type budget struct {
	timeout time.Duration
	blocked time.Duration
	moved   int
}

func newConn(c net.Conn, readTimeout, writeTimeout time.Duration) *conn {
	return &conn{
		Conn:  c,
		read:  direction{budget: budget{timeout: readTimeout}},
		write: direction{budget: budget{timeout: writeTimeout}},
	}
}

func (b *budget) left() time.Duration {
	return b.timeout - b.blocked
}

func (b *budget) spend(blocked time.Duration, moved int) {
	b.blocked += blocked
	b.moved += moved
	if b.moved >= progressBytes {
		b.reset()
	}
}

func (b *budget) reset() {
	b.blocked, b.moved = 0, 0
}

func (c *conn) Read(p []byte) (int, error) {
	start := time.Now()
	if _, err := c.arm(&c.read, start); err != nil {
		return 0, err
	}
	n, err := c.Conn.Read(p)
	c.settle(&c.read, time.Since(start), n)
	return n, err
}

// Write sends p in pieces that each end where the write budget starts over,
// so that a piece never waits on bytes the budget does not require.
func (c *conn) Write(p []byte) (int, error) {
	var written int
	for len(p) > 0 {
		start := time.Now()
		need, err := c.arm(&c.write, start)
		if err != nil {
			return written, err
		}
		n, err := c.Conn.Write(p[:min(len(p), need)])
		c.settle(&c.write, time.Since(start), n)
		written += n
		if err != nil {
			return written, err
		}
		p = p[n:]
	}
	return written, nil
}

func (c *conn) SetDeadline(t time.Time) error {
	if err := c.SetReadDeadline(t); err != nil {
		return err
	}
	return c.SetWriteDeadline(t)
}

func (c *conn) SetReadDeadline(t time.Time) error {
	return c.setDeadline(&c.read, t)
}

func (c *conn) SetWriteDeadline(t time.Time) error {
	return c.setDeadline(&c.write, t)
}

func (c *conn) CloseWrite() error {
	if half, ok := c.Conn.(interface{ CloseWrite() error }); ok {
		return half.CloseWrite()
	}
	return errors.ErrUnsupported
}

// arm starts a call on d and returns how many bytes start d's budget over.
func (c *conn) arm(d *direction, start time.Time) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	d.limit = start.Add(d.budget.left())
	return progressBytes - d.budget.moved, c.apply(d)
}

func (c *conn) settle(d *direction, blocked time.Duration, moved int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	d.limit = time.Time{}
	d.budget.spend(blocked, moved)
	if d == &c.write && moved > 0 {
		c.read.budget.reset()
	}
}

func (c *conn) setDeadline(d *direction, t time.Time) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	d.deadline = t
	return c.apply(d)
}

func (c *conn) apply(d *direction) error {
	t := earlier(d.deadline, d.limit)
	if d == &c.write {
		return c.Conn.SetWriteDeadline(t)
	}
	return c.Conn.SetReadDeadline(t)
}

// earlier returns the earlier of two deadlines, where the zero time is none.
func earlier(a, b time.Time) time.Time {
	if a.IsZero() || (!b.IsZero() && b.Before(a)) {
		return b
	}
	return a
}
