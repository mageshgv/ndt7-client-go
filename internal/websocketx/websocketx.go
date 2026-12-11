// Package websocketx contains websocket extensions.
package websocketx

import (
	"crypto/tls"
	"io"
	"net"
	"time"

	"github.com/gorilla/websocket"
)

// Conn is the interface of a websocket.Conn used for mocking.
type Conn interface {
	Close() error
	ReadMessage() (messageType int, p []byte, err error)
	NextReader() (messageType int, r io.Reader, err error)
	SetReadLimit(limit int64)
	SetReadDeadline(t time.Time) error
	SetWriteDeadline(t time.Time) error
	WritePreparedMessage(pm *websocket.PreparedMessage) error
	NetConn() net.Conn
}

// CloseSocket closes the socket under conn at once, under TLS too: closing TLS
// first waits to send its closing alert, which a full send buffer or a network
// that stopped carrying anything holds up for seconds.
func CloseSocket(conn Conn) {
	socket := conn.NetConn()
	if tlsConn, ok := socket.(*tls.Conn); ok {
		socket = tlsConn.NetConn()
	}
	if socket != nil {
		socket.Close()
	}
}
