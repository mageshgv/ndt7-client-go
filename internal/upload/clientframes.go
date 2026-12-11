package upload

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha1"
	"encoding/base64"
	"net"
	"net/http"
	"time"

	"github.com/gorilla/websocket"
)

// buildClientFrames has gorilla/websocket build the frames a client sends for
// each message. websocket.NewPreparedMessage builds only the frames a server
// sends. A client's are masked, and gorilla builds and keeps them the first
// time the message is written from a client connection, which would be the
// upload's first write of each size. Writing each message once here, to a
// connection that exists only in memory, builds them before the test.
//
// gorilla keeps a message's frames per kind of connection: client or server,
// compressed or not, and compression level. Neither this connection nor the
// test's negotiates compression and both keep the default level, so the
// test's writes use the frames built here.
func buildClientFrames(messages []message) error {
	conn, err := dialDiscard()
	if err != nil {
		return err
	}
	defer conn.Close()
	for _, m := range messages {
		if err := conn.WritePreparedMessage(m.prepared); err != nil {
			return err
		}
	}
	return nil
}

// dialDiscard opens a client connection to a discardConn.
func dialDiscard() (*websocket.Conn, error) {
	dialer := websocket.Dialer{
		NetDialContext: func(context.Context, string, string) (net.Conn, error) {
			return &discardConn{}, nil
		},
	}
	conn, _, err := dialer.Dial("ws://localhost/", nil)
	return conn, err
}

// discardConn is the server's end of a WebSocket connection that exists only in
// memory: it answers the client's opening handshake and discards everything
// written after it.
type discardConn struct {
	request  []byte
	response *bytes.Reader
}

func (c *discardConn) Write(p []byte) (int, error) {
	if c.response != nil {
		return len(p), nil
	}
	c.request = append(c.request, p...)
	if !bytes.Contains(c.request, []byte("\r\n\r\n")) {
		return len(p), nil
	}
	req, err := http.ReadRequest(bufio.NewReader(bytes.NewReader(c.request)))
	if err != nil {
		return 0, err
	}
	// The accept key is defined in RFC 6455, section 4.2.2.
	accept := sha1.Sum([]byte(req.Header.Get("Sec-WebSocket-Key") + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"))
	c.response = bytes.NewReader([]byte("HTTP/1.1 101 Switching Protocols\r\n" +
		"Upgrade: websocket\r\n" +
		"Connection: Upgrade\r\n" +
		"Sec-WebSocket-Accept: " + base64.StdEncoding.EncodeToString(accept[:]) + "\r\n\r\n"))
	return len(p), nil
}

// Read returns the handshake's response, then io.EOF.
func (c *discardConn) Read(p []byte) (int, error) {
	if c.response == nil {
		return 0, net.ErrClosed
	}
	return c.response.Read(p)
}

func (*discardConn) Close() error                     { return nil }
func (*discardConn) LocalAddr() net.Addr              { return &net.TCPAddr{} }
func (*discardConn) RemoteAddr() net.Addr             { return &net.TCPAddr{} }
func (*discardConn) SetDeadline(time.Time) error      { return nil }
func (*discardConn) SetReadDeadline(time.Time) error  { return nil }
func (*discardConn) SetWriteDeadline(time.Time) error { return nil }
