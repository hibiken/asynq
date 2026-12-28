// Copyright 2020 Kentaro Hibino. All rights reserved.
// Use of this source code is governed by a MIT license
// that can be found in the LICENSE file.

package testutil

import (
	"bytes"
	"context"
	"net"
	"os"
	"sync/atomic"
)

// LossyDialer dials connections that can lose the reply to a Lua script.
// Redis runs the script, but the client gets a read timeout instead of the reply.
type LossyDialer struct {
	scripts atomic.Int64
	lose    atomic.Int64
}

// LoseReplies makes the replies to the next n scripts get lost.
func (d *LossyDialer) LoseReplies(n int) {
	d.lose.Store(int64(n))
}

// Scripts returns the number of scripts sent so far.
func (d *LossyDialer) Scripts() int {
	return int(d.scripts.Load())
}

// Dial can be used as the Dialer option of a redis client.
func (d *LossyDialer) Dial(ctx context.Context, network, addr string) (net.Conn, error) {
	conn, err := new(net.Dialer).DialContext(ctx, network, addr)
	if err != nil {
		return nil, err
	}
	return &lossyConn{Conn: conn, dialer: d}, nil
}

type lossyConn struct {
	net.Conn
	dialer *LossyDialer
	lost   bool
}

func (c *lossyConn) Write(b []byte) (int, error) {
	if bytes.Contains(b, []byte("evalsha")) {
		c.dialer.scripts.Add(1)
		c.lost = c.dialer.lose.Add(-1) >= 0
	}
	return c.Conn.Write(b)
}

func (c *lossyConn) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	if c.lost && err == nil {
		return 0, os.ErrDeadlineExceeded
	}
	return n, err
}
