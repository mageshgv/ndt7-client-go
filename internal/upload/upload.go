// Package upload contains ndt7 upload code
package upload

import (
	"context"
	"encoding/json"
	"errors"
	"math/rand"
	"time"

	"github.com/gorilla/websocket"
	"github.com/m-lab/ndt7-client-go/internal/params"
	"github.com/m-lab/ndt7-client-go/internal/websocketx"
	"github.com/m-lab/ndt7-client-go/spec"
)

// randomLetters returns size random letters, what the upload's messages carry.
func randomLetters(size int) []byte {
	const letterBytes = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ"
	data := make([]byte, size)
	// This is not the fastest algorithm to generate a random string, yet it
	// is most likely good enough for our purposes. See [1] for a comprehensive
	// discussion regarding how to generate a random string in Golang.
	//
	// .. [1] https://stackoverflow.com/a/31832326/4354461
	//
	// Also, the ndt7 specification does not require us to use this algorithm
	// and we could send purely random data as well. We're sending textual data
	// here just because in some debugging cases it's easier to read.
	for i := range data {
		data[i] = letterBytes[rand.Intn(len(letterBytes))]
	}
	return data
}

// makePreparedMessage prepares a binary message carrying data. gorilla/websocket
// copies data, so messages can be made from the same letters.
var makePreparedMessage = func(data []byte) (*websocket.PreparedMessage, error) {
	return websocket.NewPreparedMessage(websocket.BinaryMessage, data)
}

// errNonTextMessage indicates we've got a non textual message
var errNonTextMessage = errors.New("Received non textual message")

// readcounterflow reads counter flow message. Errors are reported via errCh.
func readcounterflow(ctx context.Context, conn websocketx.Conn, ch chan<- spec.Measurement,
	errCh chan<- error) {
	conn.SetReadLimit(params.MaxMessageSize)
	for ctx.Err() == nil {
		// Implementation note: this guarantees that the websocket engine
		// is processing messages. Here we're using as timeout the timeout
		// for the whole upload, so that we know that this goroutine is
		// active for most of the time we care about, even in the case in
		// which the server is not sending us any messages.
		err := conn.SetReadDeadline(time.Now().Add(params.UploadTimeout))
		if err != nil {
			errCh <- err
			return
		}
		mtype, mdata, err := conn.ReadMessage()
		if err != nil {
			errCh <- err
			return
		}
		if mtype != websocket.TextMessage {
			errCh <- errNonTextMessage
			return
		}
		var measurement spec.Measurement
		if err := json.Unmarshal(mdata, &measurement); err != nil {
			errCh <- err
			return
		}
		measurement.Origin = spec.OriginServer
		measurement.Test = spec.TestUpload
		ch <- measurement
	}
	// Signal we've finished reading counterflow messages.
	errCh <- nil
}

// emit emits an event during the upload.
func emit(ch chan<- spec.Measurement, elapsed time.Duration, numBytes int64) {
	ch <- spec.Measurement{
		AppInfo: &spec.AppInfo{
			ElapsedTime: int64(elapsed) / int64(time.Microsecond),
			NumBytes:    numBytes,
		},
		Test:   spec.TestUpload,
		Origin: spec.OriginClient,
	}
}

// message is a prepared message and the size of its payload.
type message struct {
	size     int
	prepared *websocket.PreparedMessage
}

// makeMessages prepares one message of every size the upload sends, from
// params.InitialMessageSize, doubling, up to params.MaxMessageSize, each the
// start of the same random letters, and the frames a client sends for each.
func makeMessages() ([]message, error) {
	data := randomLetters(params.MaxMessageSize)
	var out []message
	for size := params.InitialMessageSize; size <= params.MaxMessageSize; size *= 2 {
		prepared, err := makePreparedMessage(data[:size])
		if err != nil {
			return nil, err
		}
		out = append(out, message{size: size, prepared: prepared})
	}
	if err := buildClientFrames(out); err != nil {
		return nil, err
	}
	return out, nil
}

// Prepare prepares the messages the upload sends and returns the test that
// sends them. Building a message takes long enough to leave the link idle, so
// everything the upload writes is built here, before connecting, and the
// upload's writes neither build nor allocate anything.
func Prepare() (func(ctx context.Context, conn websocketx.Conn, ch chan<- spec.Measurement) error, error) {
	messages, err := makeMessages()
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context, conn websocketx.Conn, ch chan<- spec.Measurement) error {
		return run(ctx, conn, ch, messages)
	}, nil
}

// upload runs the upload until the context is done or the upload
// timeout expires. It uses the provided websocket conn. It sends the
// first of messages, and moves to the next, twice as large, once the
// bytes written reach params.ScalingFraction times the current size.
// It emits the amount of bytes written on the provided chan. The
// returned error is mainly useful for testing, as this code is meant
// to run in its own goroutine setup by the caller.
//
// Note that upload closes the out channel.
func upload(ctx context.Context, conn websocketx.Conn, out chan<- int64, messages []message) error {
	defer close(out)
	m := 0
	var total int64
	for ctx.Err() == nil {
		err := conn.SetWriteDeadline(time.Now().Add(params.IOTimeout))
		if err != nil {
			return err
		}
		if err := conn.WritePreparedMessage(messages[m].prepared); err != nil {
			return err
		}
		// Note that the following is slightly inaccurate because we
		// are ignoring the WebSocket overhead et al.
		total += int64(messages[m].size)
		out <- total
		if m+1 < len(messages) && int64(messages[m].size) <= total/params.ScalingFraction {
			m++
		}
	}
	return nil
}

// uploadAsync runs the upload and returns a channel where progress is
// emitted. The channel will be close when done.
func uploadAsync(ctx context.Context, conn websocketx.Conn, messages []message) <-chan int64 {
	out := make(chan int64)
	go upload(ctx, conn, out, messages)
	return out
}

// run runs the upload test, sending the prepared messages. It runs until
// the ctx is expired or the upload timeout is expired. It uses the
// provided conn. It emits on the provided channel upload measurements,
// and stops reading the server's as soon as it stops writing.
// The returned error is mainly useful for making this function have the
// same API of download.Run, for which it makes more sense to return an
// error.
//
// Note that run closes both ch and conn.
func run(ctx context.Context, conn websocketx.Conn, ch chan<- spec.Measurement, messages []message) error {
	defer close(ch)
	defer conn.Close()
	ctx, cancel := context.WithTimeout(ctx, params.UploadTimeout)
	defer cancel()
	errCh := make(chan error)
	defer close(errCh)
	go readcounterflow(ctx, conn, ch, errCh)
	start := time.Now()
	prev := start
	for tot := range uploadAsync(ctx, conn, messages) {
		now := time.Now()
		if now.Sub(prev) > params.UpdateInterval {
			emit(ch, now.Sub(start), tot)
			prev = now
		}
	}
	// The upload has stopped writing, at its time limit or at a write that
	// failed. What the server measures from now on counts time in which the
	// upload wrote nothing, so the reading stops here too.
	websocketx.CloseSocket(conn)

	err := <-errCh
	if err != nil {
		return err
	}
	return nil
}
