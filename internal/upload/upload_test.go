package upload

import (
	"context"
	"encoding/json"
	"errors"
	"runtime"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/m-lab/ndt7-client-go/internal/mocks"
	"github.com/m-lab/ndt7-client-go/internal/params"
	"github.com/m-lab/ndt7-client-go/spec"
)

// mustMakeMessages makes the messages an upload sends, failing t if it cannot.
func mustMakeMessages(t *testing.T) []message {
	t.Helper()
	messages, err := makeMessages()
	if err != nil {
		t.Fatal(err)
	}
	return messages
}

func TestNormal(t *testing.T) {
	outch := make(chan spec.Measurement)
	ctx, cancel := context.WithTimeout(
		context.Background(), time.Duration(time.Second),
	)
	defer cancel()
	conn := mocks.Conn{
		MessageByteArray: []byte("{}"),
		ReadMessageType:  websocket.TextMessage,
	}
	messages := mustMakeMessages(t)
	go func() {
		err := run(ctx, &conn, outch, messages)
		if err != nil {
			t.Errorf("error: %v", err)
		}
	}()
	tot := 0
	// Drain the channel and count the number of Measurements read.
	for range outch {
		tot++
	}
	if tot <= 0 {
		t.Fatal("Expected at least one message")
	}
}

func TestSetReadDeadlineError(t *testing.T) {
	mockedErr := errors.New("mocked error")
	conn := mocks.Conn{
		SetReadDeadlineResult: mockedErr,
	}
	ch := make(chan spec.Measurement, 128)
	errCh := make(chan error)
	go readcounterflow(context.Background(), &conn, ch, errCh)
	if err := <-errCh; err != mockedErr {
		t.Fatal("Not the error we expected")
	}
}

func TestReadMessageError(t *testing.T) {
	mockedErr := errors.New("mocked error")
	conn := mocks.Conn{
		ReadMessageResult: mockedErr,
	}
	ch := make(chan spec.Measurement, 128)
	errCh := make(chan error)
	defer close(errCh)
	go readcounterflow(context.Background(), &conn, ch, errCh)
	if err := <-errCh; err != mockedErr {
		t.Fatal("Not the error we expected")
	}
}

func TestReadNonTextMessageError(t *testing.T) {
	conn := mocks.Conn{
		ReadMessageType:  websocket.BinaryMessage,
		MessageByteArray: []byte("abcdef"),
	}
	ch := make(chan spec.Measurement, 128)
	errCh := make(chan error)
	defer close(errCh)
	go readcounterflow(context.Background(), &conn, ch, errCh)
	if err := <-errCh; err != errNonTextMessage {
		t.Fatal("Not the error we expected")
	}
}

func TestReadNonJSONError(t *testing.T) {
	conn := mocks.Conn{
		ReadMessageType:  websocket.TextMessage,
		MessageByteArray: []byte("{"),
	}
	ch := make(chan spec.Measurement, 128)
	errCh := make(chan error)
	defer close(errCh)
	go readcounterflow(context.Background(), &conn, ch, errCh)
	err := <-errCh
	var syntaxError *json.SyntaxError
	if !errors.As(err, &syntaxError) {
		t.Fatal("Not the error we expected")
	}
}

func TestReadGoodMessage(t *testing.T) {
	conn := mocks.Conn{
		ReadMessageType:  websocket.TextMessage,
		MessageByteArray: []byte("{}"),
	}
	ch := make(chan spec.Measurement, 128)
	var count int64
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		for range ch {
			count++
			cancel()
		}
	}()
	errCh := make(chan error)
	defer close(errCh)
	go readcounterflow(ctx, &conn, ch, errCh)
	if err := <-errCh; err != nil {
		t.Fatal(err)
	}
}

func TestMakePreparedMessageError(t *testing.T) {
	mockedErr := errors.New("mocked error")
	savedFunc := makePreparedMessage
	makePreparedMessage = func(data []byte) (*websocket.PreparedMessage, error) {
		return nil, mockedErr
	}
	_, err := Prepare()
	makePreparedMessage = savedFunc
	if err != mockedErr {
		t.Fatal("Not the error we expected")
	}
}

func TestMessageSizes(t *testing.T) {
	messages := mustMakeMessages(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	out := make(chan int64)
	go upload(ctx, &mocks.Conn{}, out, messages)
	// The size doubles once the bytes written reach params.ScalingFraction
	// times it, up to params.MaxMessageSize.
	var total int64
	size := int64(params.InitialMessageSize)
	for written := range out {
		if got := written - total; got != size {
			t.Fatalf("after %d bytes a message was %d bytes, want %d", total, got, size)
		}
		total = written
		if size < params.MaxMessageSize && size <= total/params.ScalingFraction {
			size *= 2
		}
		if total > 4*params.ScalingFraction*params.MaxMessageSize {
			cancel()
		}
	}
	if size != params.MaxMessageSize {
		t.Fatalf("the size reached %d, want %d", size, params.MaxMessageSize)
	}
}

// Once the messages are made, a client writes them without building or
// allocating anything.
func TestWritesAllocateNothing(t *testing.T) {
	messages := mustMakeMessages(t)
	conn, err := dialDiscard()
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	for _, m := range messages {
		if err := conn.WritePreparedMessage(m.prepared); err != nil {
			t.Fatal(err)
		}
	}
	runtime.ReadMemStats(&after)
	if n := after.Mallocs - before.Mallocs; n != 0 {
		t.Fatalf("writing the messages allocated %d times", n)
	}
}

func TestSetWriteDeadlineError(t *testing.T) {
	mockedErr := errors.New("mocked error")
	outch := make(chan int64)
	ctx, cancel := context.WithTimeout(
		context.Background(), time.Duration(time.Second),
	)
	defer cancel()
	conn := mocks.Conn{
		SetWriteDeadlineResult: mockedErr,
	}
	go func() {
		for range outch {
			t.Error("Did not expect messages here")
		}
	}()
	err := upload(ctx, &conn, outch, mustMakeMessages(t))
	if err != mockedErr {
		t.Fatal("Not the error we expected")
	}
}

func TestWritePreparedMessageError(t *testing.T) {
	mockedErr := errors.New("mocked error")
	outch := make(chan int64)
	ctx, cancel := context.WithTimeout(
		context.Background(), time.Duration(time.Second),
	)
	defer cancel()
	conn := mocks.Conn{
		WritePreparedMessageResult: mockedErr,
	}
	go func() {
		for range outch {
			t.Error("Did not expect messages here")
		}
	}()
	err := upload(ctx, &conn, outch, mustMakeMessages(t))
	if err != mockedErr {
		t.Fatal("Not the error we expected")
	}
}
