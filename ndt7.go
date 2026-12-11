// Package ndt7 contains a ndt7 client.
//
// The client will automatically discover a suitable server to use
// by default. However, you can also manually discover a server and
// configure the client accordingly.
//
// The code configures reasonable I/O timeouts. We recommend to also
// provide contexts with whole-operation timeouts attached, as we
// do in the code example provided as part of this package.
package ndt7

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"runtime"
	"time"

	"github.com/gorilla/websocket"
	"github.com/m-lab/locate/api/locate"
	v2 "github.com/m-lab/locate/api/v2"
	"github.com/m-lab/ndt7-client-go/internal/download"
	"github.com/m-lab/ndt7-client-go/internal/params"
	"github.com/m-lab/ndt7-client-go/internal/upload"
	"github.com/m-lab/ndt7-client-go/internal/websocketx"
	"github.com/m-lab/ndt7-client-go/spec"
)

const (
	// libraryName is the name of this library
	libraryName = "ndt7-client-go"

	// libraryVersion is the version of this library
	libraryVersion = "0.10.1"
)

var (
	// ErrServiceUnsupported is returned if an unknown service URL is provided.
	ErrServiceUnsupported = errors.New("unsupported service url")

	// ErrNoTargets is returned if all Locate targets have been tried.
	ErrNoTargets = errors.New("no targets available")
)

// Locator is an interface used to locate a server.
type Locator interface {
	Nearest(ctx context.Context, service string) ([]v2.Target, error)
}

// connectFn is the type of the function used to create
// a new *websocket.Conn connection.
type connectFn = func(
	dialer websocket.Dialer,
	ctx context.Context, urlStr string,
	requestHeader http.Header,
) (*websocket.Conn, *http.Response, error)

// testFn is the type of the function running a test.
type testFn = func(
	ctx context.Context, conn websocketx.Conn, ch chan<- spec.Measurement,
) error

// DefaultWebSocketHandshakeTimeout is the default timeout configured
// by NewClient in the Client.Dialer.HandshakeTimeout field.
const DefaultWebSocketHandshakeTimeout = 7 * time.Second

// LatestMeasurements contains the latest Measurement sent by the server and the client,
// plus the latest ConnectionInfo sent by the server.
type LatestMeasurements struct {
	Server         spec.Measurement
	Client         spec.Measurement
	ConnectionInfo *spec.ConnectionInfo
}

// Client is a ndt7 client.
type Client struct {
	// ClientName is the name of the software running ndt7 tests. It's set by
	// NewClient; you may want to change this value.
	ClientName string

	// ClientVersion is the version of the software running ndt7 tests. It's
	// set by NewClient; you may want to change this value.
	ClientVersion string

	// Dialer is the optional websocket Dialer. It's set to its
	// default value by NewClient; you may override it.
	Dialer websocket.Dialer

	// FQDN is the server FQDN currently used by the Client. The FQDN is set
	// by Client at runtime. (read-only)
	FQDN string

	// Server is an optional server name. Client will use this target server if
	// not empty. Takes precedence over ServiceURL and Locate API.
	Server string

	// ServiceURL is an optional service url, fully specifying the scheme,
	// resource, and HTTP parameters. Takes precedence over the Locate API.
	ServiceURL *url.URL

	// Locate is used to discover nearby healthy servers using the Locate API.
	// NewClient defaults to the public Locate API URL. You may override it.
	Locate Locator

	// Scheme is the scheme to use with Server and Locate modes. It's set to
	// "wss" by NewClient, change it to "ws" for unencrypted ndt7.
	Scheme string

	// OnConnected, when set, is called with each test's connection once its
	// WebSocket handshake is done, before the test sends or reads anything.
	// What the connection has carried by then is the TLS and WebSocket
	// handshakes, which the server's counters include and its clock does not.
	OnConnected func(conn *websocket.Conn)

	// connect is the function for connecting a specific
	// websocket cnnection. It's set to its default value by
	// NewClient, but you may override it.
	connect connectFn

	// download is the function running the download test. We
	// set it in NewClient and you may override it.
	download testFn

	// prepareUpload prepares what the upload test sends and returns the
	// function running it. StartUpload calls it before connecting. We set
	// it in NewClient and you may override it.
	prepareUpload func() (testFn, error)

	// maxTestDuration is the longest a test runs. NewClient sets it to
	// params.MaxTestDuration.
	maxTestDuration time.Duration

	// targets and tIndex cache the results from the Locate API.
	targets []v2.Target
	tIndex  map[string]int

	results map[spec.TestKind]*LatestMeasurements
}

// MakeUserAgent creates the user agent string.
func MakeUserAgent(clientName, clientVersion string) string {
	return clientName + "/" + clientVersion + " " + libraryName + "/" + libraryVersion
}

// NewClient creates a new client instance identified by the specified
// clientName and clientVersion. M-Lab services may reject requests coming
// from clients that do not identify themselves properly.
func NewClient(clientName, clientVersion string) *Client {
	results := map[spec.TestKind]*LatestMeasurements{}
	return &Client{
		ClientName:    clientName,
		ClientVersion: clientVersion,
		connect: func(
			dialer websocket.Dialer, ctx context.Context, urlStr string,
			requestHeader http.Header) (*websocket.Conn, *http.Response, error,
		) {
			return dialer.DialContext(ctx, urlStr, requestHeader)
		},
		Dialer: websocket.Dialer{
			HandshakeTimeout: DefaultWebSocketHandshakeTimeout,
		},
		download: download.Run,
		Locate: locate.NewClient(
			MakeUserAgent(clientName, clientVersion),
		),
		tIndex:        map[string]int{},
		prepareUpload: upload.Prepare,
		Scheme:        "wss",
		results:       results,

		maxTestDuration: params.MaxTestDuration,
	}
}

// doConnect establishes a websocket connection.
func (c *Client) doConnect(ctx context.Context, serviceURL string) (*websocket.Conn, error) {
	URL, _ := url.Parse(serviceURL)
	q := URL.Query()
	q.Set("client_arch", runtime.GOARCH)
	q.Set("client_library_name", libraryName)
	q.Set("client_library_version", libraryVersion)
	q.Set("client_name", c.ClientName)
	q.Set("client_os", runtime.GOOS)
	q.Set("client_version", c.ClientVersion)
	URL.RawQuery = q.Encode()
	headers := http.Header{}
	headers.Add("Sec-WebSocket-Protocol", params.SecWebSocketProtocol)
	headers.Add("User-Agent", MakeUserAgent(c.ClientName, c.ClientVersion))
	conn, _, err := c.connect(c.Dialer, ctx, URL.String(), headers)
	if err != nil {
		return nil, err
	}
	// Answer pings from their own goroutine. The default handler sends the
	// pong from the reading goroutine, which then waits for the write lock
	// while the upload writes a message, so the server's measurements are read
	// late and the last ones not at all. A write that times out fails every
	// later write on the connection, so a pong's deadline, which covers waiting
	// for the lock as well as writing, is one no test reaches: a pong waits as
	// long as it must while a loss is repaired, and one stuck on a network that
	// stopped carrying anything still ends.
	deadline := time.Now().Add(c.maxTestDuration)
	conn.SetPingHandler(func(data string) error {
		go func() {
			_ = conn.WriteControl(websocket.PongMessage, []byte(data), deadline)
		}()
		return nil
	})
	return conn, nil
}

// nextURLFromLocate returns the next URL to try from the Locate API.
// If it's the first time we're calling this function, it contacts the Locate
// API. Subsequently, it returns the next URL from the cache.
// If there are no more URLs to try, it returns an error.
func (c *Client) nextURLFromLocate(ctx context.Context, p string) (string, error) {
	if len(c.targets) == 0 {
		targets, err := c.Locate.Nearest(ctx, "ndt/ndt7")
		if err != nil {
			return "", err
		}
		// cache targets on success.
		c.targets = targets
	}
	k := c.Scheme + "://" + p
	if c.tIndex[k] < len(c.targets) {
		r := c.targets[c.tIndex[k]].URLs[k]
		c.tIndex[k]++
		return r, nil
	}
	return "", ErrNoTargets
}

// tryConnect tries to establish a websocket connection. If successful, returns
// a channel where measurements are written.
func (c *Client) tryConnect(ctx context.Context, f testFn, s string) (<-chan spec.Measurement, error) {
	u, err := url.Parse(s)
	if err != nil {
		return nil, err
	}
	c.FQDN = u.Hostname()
	conn, err := c.doConnect(ctx, u.String())
	if err != nil {
		return nil, err
	}
	if c.OnConnected != nil {
		c.OnConnected(conn)
	}
	ch := make(chan spec.Measurement)
	go c.collectData(ctx, f, conn, ch)
	return ch, nil
}

// start is the function for starting a test.
func (c *Client) start(ctx context.Context, f testFn, p string) (<-chan spec.Measurement, error) {
	var customURL *url.URL
	// Either the server or service url fields override the Locate API.
	// First check for the server.
	if c.Server != "" && (p == params.DownloadURLPath || p == params.UploadURLPath) {
		customURL = &url.URL{
			Scheme: c.Scheme,
			Host:   c.Server,
			Path:   p,
		}
	}
	// Second, check for the service url.
	if c.ServiceURL != nil && (c.ServiceURL.Path == params.DownloadURLPath || c.ServiceURL.Path == params.UploadURLPath) {
		// Override scheme to match the provided service url.
		c.Scheme = c.ServiceURL.Scheme
		customURL = c.ServiceURL
	} else if c.ServiceURL != nil {
		return nil, ErrServiceUnsupported
	}

	// If a custom URL was provided, use it.
	if customURL != nil {
		return c.tryConnect(ctx, f, customURL.String())
	}

	// If we have no URLs, use the Locate API. In case of failure, try the next
	// URL until there are no more URLs available.
	for {
		s, err := c.nextURLFromLocate(ctx, p)
		if err != nil {
			return nil, err
		}
		ch, err := c.tryConnect(ctx, f, s)
		if err != nil {
			continue
		}
		return ch, nil
	}
}

// collectData runs the test f on conn and forwards its measurements to outch.
// Reads and writes don't watch ctx, so conn is closed when ctx ends: the test
// then ends at once, whatever it is waiting for.
func (c *Client) collectData(ctx context.Context, f testFn, conn websocketx.Conn, outch chan<- spec.Measurement) {
	inch := make(chan spec.Measurement)
	defer close(outch)
	stop := context.AfterFunc(ctx, func() { websocketx.CloseSocket(conn) })
	defer stop()
	go f(ctx, conn, inch)

	for m := range inch {
		switch m.Origin {
		case spec.OriginClient:
			c.results[m.Test].Client = m
		case spec.OriginServer:
			// The server only sends ConnectionInfo once at the beginning of
			// the test, thus if we want to know the client IP and test UUID
			// we need to store it separately.
			if m.ConnectionInfo != nil {
				c.results[m.Test].ConnectionInfo = m.ConnectionInfo
			}
			c.results[m.Test].Server = m
		}
		outch <- m
	}
}

// StartDownload discovers a ndt7 server (if needed) and starts a download. On
// success it returns a channel where measurements are emitted. This channel is
// closed when the download ends. On failure, the error is non nil and you
// should not attempt using the channel. A side effect of starting the download
// is that, if you did not specify a server FQDN, we will discover a server
// for you and store that value into the c.FQDN field.
func (c *Client) StartDownload(ctx context.Context) (<-chan spec.Measurement, error) {
	c.results[spec.TestDownload] = &LatestMeasurements{}
	return c.start(ctx, c.download, params.DownloadURLPath)
}

// StartUpload is like StartDownload but for the upload. It prepares the
// messages it sends before connecting.
func (c *Client) StartUpload(ctx context.Context) (<-chan spec.Measurement, error) {
	c.results[spec.TestUpload] = &LatestMeasurements{}
	run, err := c.prepareUpload()
	if err != nil {
		return nil, err
	}
	return c.start(ctx, run, params.UploadURLPath)
}

// Results returns the test results map.
func (c *Client) Results() map[spec.TestKind]*LatestMeasurements {
	return c.results
}
