package ndt7

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/m-lab/go/testingx"
	"github.com/m-lab/locate/api/locate"
	v2 "github.com/m-lab/locate/api/v2"
	"github.com/m-lab/locate/locatetest"
	"github.com/m-lab/ndt-server/ndt7/ndt7test"
	"github.com/m-lab/ndt7-client-go/internal/params"
	"github.com/m-lab/ndt7-client-go/internal/websocketx"
	"github.com/m-lab/ndt7-client-go/spec"
)

const (
	clientName    = "ndt7-client-go-tests"
	clientVersion = "0.1.0"
)

type f struct{}

func (x *f) Nearest(ctx context.Context, service string) ([]v2.Target, error) {
	return []v2.Target{
		{
			Machine: "127.0.0.1",
			URLs:    map[string]string{},
		},
	}, nil
}

func newMockedClient() *Client {
	client := NewClient(clientName, clientVersion)
	// Override locate to return a fake IP address
	client.Locate = &f{}
	// Override connect to return a fake websocket connection
	client.connect = func(
		dialer websocket.Dialer, ctx context.Context, urlStr string,
		requestHeader http.Header) (*websocket.Conn, *http.Response, error,
	) {
		return &websocket.Conn{}, &http.Response{}, nil
	}
	// Override the download function to basically do nothing
	client.download = func(
		ctx context.Context, conn websocketx.Conn, ch chan<- spec.Measurement,
	) error {
		close(ch)
		// Note that we cannot close the websocket connection because
		// it's just a zero initialized connection (see above)
		return nil
	}
	client.prepareUpload = func() (testFn, error) { return client.download, nil }
	return client
}

func TestDownloadCase(t *testing.T) {
	ctx := context.Background()
	client := newMockedClient()
	ch, err := client.StartDownload(ctx)
	testingx.Must(t, err, "failed to start download")
	for range ch {
		t.Fatal("did not expect to see an event here")
	}
}

func TestUploadCase(t *testing.T) {
	ctx := context.Background()
	client := newMockedClient()
	ch, err := client.StartUpload(ctx)
	testingx.Must(t, err, "failed to start upload")
	for range ch {
		t.Fatal("did not expect to see an event here")
	}
}

func TestStartDiscoverServerError(t *testing.T) {
	ctx := context.Background()
	client := NewClient(clientName, clientVersion)
	badURL := &url.URL{Path: "\t"}
	l := locate.NewClient(MakeUserAgent(clientName, clientVersion))
	l.BaseURL = badURL
	client.Locate = l // cause URL parse to fail
	_, err := client.start(ctx, nil, "")
	if err == nil {
		t.Fatal("We expected an error here")
	}
}

func TestStartConnectError(t *testing.T) {
	ctx := context.Background()
	client := NewClient(clientName, clientVersion)
	client.Server = "\t" // cause URL parse to fail
	_, err := client.start(ctx, nil, params.DownloadURLPath)
	if err == nil {
		t.Fatal("We expected an error here")
	}
}

// newLocator returns a locate.Client that returns the given server URLs.
func newLocator(t *testing.T, serverURLs ...string) *locatetest.LocatorV2 {
	machines := make([]string, 0, len(serverURLs))
	for _, serverURL := range serverURLs {
		parsed, err := url.Parse(serverURL)
		testingx.Must(t, err, "failed to parse URL")
		machines = append(machines, parsed.Host)
	}
	return &locatetest.LocatorV2{
		TargetInfo: locatetest.NewTargetInfoNdt7(machines...),
	}
}

func TestIntegrationDownload(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping test in short mode")
	}
	h, fs := ndt7test.NewNDT7Server(t)
	defer os.RemoveAll(h.DataDir)
	defer fs.Close()
	l := locatetest.NewLocateServerV2(newLocator(t, fs.URL))
	client := NewClient(clientName, clientVersion)
	client.Scheme = "ws"
	u, err := url.Parse(l.URL + "/v2/nearest")
	testingx.Must(t, err, "failed to parse locatetest url")

	loc := locate.NewClient(MakeUserAgent(clientName, clientVersion))
	loc.BaseURL = u
	client.Locate = loc

	ch, err := client.StartDownload(context.Background())
	testingx.Must(t, err, "download failed to start")

	tot := 0
	for range ch {
		// We already test that measurements follow our expectations
		// in internal/download/download_test.go.
		tot++
	}
	if tot <= 0 {
		t.Fatal("Expected at least a measurement")
	}
	if len(client.Results()) == 0 {
		t.Fatal("Failed to collect any results")
	}
}

func TestIntegrationUpload(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping test in short mode")
	}
	h, fs := ndt7test.NewNDT7Server(t)
	defer os.RemoveAll(h.DataDir)
	defer fs.Close()
	l := locatetest.NewLocateServerV2(newLocator(t, fs.URL))
	client := NewClient(clientName, clientVersion)
	client.Scheme = "ws"
	u, err := url.Parse(l.URL + "/v2/nearest")
	testingx.Must(t, err, "failed to parse locate URL: %s", l.URL+"/v2/nearest")

	loc := locate.NewClient(MakeUserAgent(clientName, clientVersion))
	loc.BaseURL = u
	client.Locate = loc

	ch, err := client.StartUpload(context.Background())
	testingx.Must(t, err, "upload failed to start")

	tot := 0
	for range ch {
		tot++
		// We already test that measurements follow our expectations
		// in internal/upload/upload_test.go.
	}
	if tot <= 0 {
		t.Fatal("Expected at least a measurement")
	}
}

func TestIntegrationDownloadServiceURL(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping test in short mode")
	}
	h, fs := ndt7test.NewNDT7Server(t)
	defer os.RemoveAll(h.DataDir)
	defer fs.Close()

	u, err := url.Parse(fs.URL)
	testingx.Must(t, err, "failed to parse ndt7test server url")

	t.Run("success", func(t *testing.T) {
		client := NewClient(clientName, clientVersion)
		client.Scheme = "ws"
		client.ServiceURL = &url.URL{
			Scheme: "ws",
			Host:   u.Host,
			Path:   params.DownloadURLPath,
		}

		ch, err := client.StartDownload(context.Background())
		testingx.Must(t, err, "download failed to start")

		tot := 0
		for range ch {
			// We already test that measurements follow our expectations
			// in internal/download/download_test.go.
			tot++
		}
		if tot <= 0 {
			t.Fatal("Expected at least a measurement")
		}
	})
	t.Run("unknown-service", func(t *testing.T) {
		client := NewClient(clientName, clientVersion)
		client.Scheme = "ws"
		client.ServiceURL = &url.URL{
			Scheme: "ws",
			Host:   u.Host,
			Path:   "unknown-service-path",
		}

		_, err := client.StartDownload(context.Background())
		if err != ErrServiceUnsupported {
			t.Fatal("Expected error with unknown-service-path", err)
		}
	})
}

func TestDownloadNoTargets(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping test in short mode")
	}

	h, fs := ndt7test.NewNDT7Server(t)
	defer os.RemoveAll(h.DataDir)
	defer fs.Close()
	// The first URL is intentionally invalid to test the retry loop.
	l := locatetest.NewLocateServerV2(newLocator(t, "https://invalid", fs.URL))
	client := NewClient(clientName, clientVersion)
	client.Scheme = "ws"
	u, err := url.Parse(l.URL + "/v2/nearest")
	testingx.Must(t, err, "failed to parse locate URL: %s", l.URL+"/v2/nearest")
	loc := locate.NewClient(MakeUserAgent(clientName, clientVersion))
	loc.BaseURL = u
	client.Locate = loc

	// This should succeed by using the second URL since the first one fails.
	ch, err := client.StartDownload(context.Background())
	testingx.Must(t, err, "failed to download first attempt")
	tot := 0
	for range ch {
		tot++
	}
	if tot <= 0 {
		t.Fatal("Expected at least a measurement")
	}
	// Second attempt should return ErrNoTargets since all the available
	// servers have been tried.
	_, err = client.StartDownload(context.Background())
	if err != ErrNoTargets {
		t.Fatalf("Expected no target error: %v", err)
	}
}

func TestUploadBadConnection(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping test in short mode")
	}

	h, fs := ndt7test.NewNDT7Server(t)
	defer os.RemoveAll(h.DataDir)
	defer fs.Close()

	client := NewClient(clientName, clientVersion)
	client.Scheme = "ws"
	u, err := url.Parse(fs.URL)
	testingx.Must(t, err, "failed to parse ndt7test server URL: %s", fs.URL)
	client.Server = u.Host

	// Shutdown the server so the client fails to connect.
	fs.Close()

	// First attempt should succeed.
	_, err = client.StartDownload(context.Background())
	if err == nil {
		t.Fatal("expected error downloading from closed ndt7test server")
	}
}

// stallingConn is a connection that stops carrying what the client writes from
// the first write stallAt picks, as a network that drops out would: from then
// on a write returns only at its deadline or when the connection is closed.
// What the server sends still arrives.
type stallingConn struct {
	net.Conn
	stallAt  func(p []byte, written int) bool
	mu       sync.Mutex
	written  int
	deadline time.Time
	stalled  bool
	closed   chan struct{}
	once     sync.Once
}

// dialStalling dials connections that stall from the first write stallAt
// picks.
func dialStalling(stallAt func(p []byte, written int) bool) func(context.Context, string, string) (net.Conn, error) {
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		c, err := (&net.Dialer{}).DialContext(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		return &stallingConn{Conn: c, stallAt: stallAt, closed: make(chan struct{})}, nil
	}
}

// atPong picks the client's first pong, which can be seen only without TLS.
func atPong(p []byte, _ int) bool {
	return len(p) > 0 && p[0] == 0x80|websocket.PongMessage
}

func (c *stallingConn) SetWriteDeadline(t time.Time) error {
	c.mu.Lock()
	c.deadline = t
	c.mu.Unlock()
	return c.Conn.SetWriteDeadline(t)
}

func (c *stallingConn) SetDeadline(t time.Time) error {
	c.mu.Lock()
	c.deadline = t
	c.mu.Unlock()
	return c.Conn.SetDeadline(t)
}

func (c *stallingConn) Write(p []byte) (int, error) {
	c.mu.Lock()
	if c.stallAt(p, c.written) {
		c.stalled = true
	}
	c.written += len(p)
	stalled, deadline := c.stalled, c.deadline
	c.mu.Unlock()
	if !stalled {
		return c.Conn.Write(p)
	}
	var timeout <-chan time.Time
	if !deadline.IsZero() {
		timer := time.NewTimer(time.Until(deadline))
		defer timer.Stop()
		timeout = timer.C
	}
	select {
	case <-timeout:
		return 0, os.ErrDeadlineExceeded
	case <-c.closed:
		return 0, net.ErrClosed
	}
}

func (c *stallingConn) Close() error {
	c.once.Do(func() { close(c.closed) })
	return c.Conn.Close()
}

// pingingHandler is a server's upload test that pings the client every 100 ms
// and reads what it sends, until it closes the connection after closeAfter.
func pingingHandler(closeAfter time.Duration) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		upgrader := websocket.Upgrader{Subprotocols: []string{params.SecWebSocketProtocol}}
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		go func() {
			for conn.WriteControl(websocket.PingMessage, []byte("0"), time.Now().Add(time.Second)) == nil {
				time.Sleep(100 * time.Millisecond)
			}
		}()
		time.AfterFunc(closeAfter, func() { conn.Close() })
		for {
			_, rd, err := conn.NextReader()
			if err != nil {
				return
			}
			io.Copy(io.Discard, rd)
		}
	}
}

// waitForEnd waits for the test's channel to close, failing t if it is still
// open after within.
func waitForEnd(t *testing.T, ch <-chan spec.Measurement, within time.Duration) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		for range ch {
		}
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(within):
		t.Fatalf("the test was still running after %v", within)
	}
}

// A pong stuck on a network that stopped carrying anything holds the write
// lock the upload waits for: the upload still ends, at the pong's deadline.
func TestStuckPongEndsAtTheMaxTestDuration(t *testing.T) {
	srv := httptest.NewServer(pingingHandler(time.Second))
	t.Cleanup(srv.Close)
	client := NewClient(clientName, clientVersion)
	client.Scheme = "ws"
	client.Server = strings.TrimPrefix(srv.URL, "http://")
	client.Dialer.NetDialContext = dialStalling(atPong)
	client.maxTestDuration = 2 * time.Second

	ch, err := client.StartUpload(context.Background())
	testingx.Must(t, err, "failed to start upload")
	waitForEnd(t, ch, client.maxTestDuration+2*time.Second)
}

// Cancelling a test ends it at once, even while a write is stuck on a network
// that stopped carrying anything, over TLS as well.
func TestCancellingEndsTheTest(t *testing.T) {
	for _, tc := range []struct {
		name   string
		server func(http.Handler) *httptest.Server
		scheme string
	}{
		{"ws", httptest.NewServer, "ws"},
		{"wss", httptest.NewTLSServer, "wss"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			srv := tc.server(pingingHandler(time.Minute))
			t.Cleanup(srv.Close)
			client := NewClient(clientName, clientVersion)
			client.Scheme = tc.scheme
			client.Server = strings.TrimPrefix(strings.TrimPrefix(srv.URL, "http://"), "https://")
			client.Dialer.NetDialContext = dialStalling(func(_ []byte, written int) bool { return written >= 1<<20 })
			client.Dialer.TLSClientConfig = &tls.Config{InsecureSkipVerify: true}

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			ch, err := client.StartUpload(ctx)
			testingx.Must(t, err, "failed to start upload")
			time.AfterFunc(time.Second, cancel)
			waitForEnd(t, ch, 2*time.Second)
		})
	}
}

func TestOnConnectedComesBeforeTheTest(t *testing.T) {
	client := newMockedClient()
	var started atomic.Bool
	startedBeforeConnected := false
	client.OnConnected = func(*websocket.Conn) {
		// A test started already has run by now.
		time.Sleep(100 * time.Millisecond)
		startedBeforeConnected = started.Load()
	}
	client.prepareUpload = func() (testFn, error) {
		return func(ctx context.Context, conn websocketx.Conn, ch chan<- spec.Measurement) error {
			started.Store(true)
			close(ch)
			return nil
		}, nil
	}
	ch, err := client.StartUpload(context.Background())
	testingx.Must(t, err, "failed to start upload")
	for range ch {
	}
	if startedBeforeConnected {
		t.Fatal("the test started before OnConnected was called")
	}
}

// failingConn is a connection whose writes fail from failAt on, while what the
// server sends still arrives.
type failingConn struct {
	net.Conn
	failAt time.Time
}

func (c *failingConn) Write(p []byte) (int, error) {
	if time.Now().After(c.failAt) {
		return 0, errors.New("write failed")
	}
	return c.Conn.Write(p)
}

// reportingHandler is a server's upload test that sends a measurement every
// 50 ms and reads what the client sends, until it closes the connection after
// closeAfter.
func reportingHandler(closeAfter time.Duration) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		upgrader := websocket.Upgrader{Subprotocols: []string{params.SecWebSocketProtocol}}
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		go func() {
			for {
				_, rd, err := conn.NextReader()
				if err != nil {
					return
				}
				io.Copy(io.Discard, rd)
			}
		}()
		for end := time.Now().Add(closeAfter); time.Now().Before(end); time.Sleep(50 * time.Millisecond) {
			if err := conn.WriteMessage(websocket.TextMessage, []byte("{}")); err != nil {
				return
			}
		}
	}
}

// An upload stops reading the server's measurements once it stops writing,
// here at a write that fails while the server goes on measuring.
func TestUploadStopsReadingWhenItStopsWriting(t *testing.T) {
	srv := httptest.NewServer(reportingHandler(5 * time.Second))
	t.Cleanup(srv.Close)
	client := NewClient(clientName, clientVersion)
	client.Scheme = "ws"
	client.Server = strings.TrimPrefix(srv.URL, "http://")
	failAt := time.Now().Add(500 * time.Millisecond)
	client.Dialer.NetDialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		c, err := (&net.Dialer{}).DialContext(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		return &failingConn{Conn: c, failAt: failAt}, nil
	}

	ch, err := client.StartUpload(context.Background())
	testingx.Must(t, err, "failed to start upload")
	waitForEnd(t, ch, 2*time.Second)
}
