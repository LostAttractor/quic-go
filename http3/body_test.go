package http3

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/LostAttractor/quic-go"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
)

func TestResponseBodyReading(t *testing.T) {
	mockCtrl := gomock.NewController(t)
	var buf bytes.Buffer
	buf.Write(getDataFrame([]byte("foobar")))
	str := NewMockDatagramStream(mockCtrl)
	str.EXPECT().StreamID().Return(quic.StreamID(42)).AnyTimes()
	str.EXPECT().Read(gomock.Any()).DoAndReturn(buf.Read).AnyTimes()
	reqDone := make(chan struct{})
	rb := newResponseBody(
		newStream(str, nil, nil, nil),
		-1,
		nil,
		reqDone,
	)

	data, err := io.ReadAll(rb)
	require.NoError(t, err)
	require.Equal(t, []byte("foobar"), data)
}

func TestResponseBodyUnreadTrailers(t *testing.T) {
	mockCtrl := gomock.NewController(t)
	var buf bytes.Buffer
	buf.Write(getDataFrame([]byte("foo")))
	buf.Write((&headersFrame{Length: 3}).Append(nil))
	buf.Write([]byte("bar"))
	str := NewMockDatagramStream(mockCtrl)
	str.EXPECT().StreamID().Return(quic.StreamID(42)).AnyTimes()
	str.EXPECT().Read(gomock.Any()).DoAndReturn(buf.Read).AnyTimes()
	// the trailers are rejected without being read, e.g. because they're too large
	rb := newResponseBody(
		newStream(str, newRawConn(nil, false, 2, nil, nil, nil, nil), nil, nil),
		3,
		nil,
		make(chan struct{}),
	)

	data, err := io.ReadAll(rb)
	require.ErrorIs(t, err, errHeadersFrameTooLarge)
	require.Equal(t, []byte("foo"), data)
}

func TestResponseBodyReadError(t *testing.T) {
	mockCtrl := gomock.NewController(t)
	str := NewMockDatagramStream(mockCtrl)
	str.EXPECT().StreamID().Return(quic.StreamID(42)).AnyTimes()
	str.EXPECT().Read(gomock.Any()).Return(0, assert.AnError).Times(2)
	reqDone := make(chan struct{})
	rb := newResponseBody(
		newStream(str, nil, nil, nil),
		-1,
		nil,
		reqDone,
	)

	_, err := rb.Read([]byte{0})
	require.ErrorIs(t, err, assert.AnError)
	// repeated calls to Read should return the same error
	_, err = rb.Read([]byte{0})
	require.ErrorIs(t, err, assert.AnError)
	select {
	case <-reqDone:
	default:
		t.Fatal("reqDone should be closed")
	}
}

func TestResponseBodyClose(t *testing.T) {
	mockCtrl := gomock.NewController(t)
	str := NewMockDatagramStream(mockCtrl)
	str.EXPECT().StreamID().Return(quic.StreamID(42)).AnyTimes()
	str.EXPECT().CancelRead(quic.StreamErrorCode(ErrCodeRequestCanceled)).Times(2)
	reqDone := make(chan struct{})
	rb := newResponseBody(
		newStream(str, nil, nil, nil),
		-1,
		nil,
		reqDone,
	)
	require.NoError(t, rb.Close())
	select {
	case <-reqDone:
	default:
		t.Fatal("reqDone should be closed")
	}

	// multiple calls to Close should be a no-op
	require.NoError(t, rb.Close())
}

func TestResponseBodyConcurrentClose(t *testing.T) {
	mockCtrl := gomock.NewController(t)
	str := NewMockDatagramStream(mockCtrl)
	str.EXPECT().StreamID().Return(quic.StreamID(42)).AnyTimes()
	str.EXPECT().CancelRead(quic.StreamErrorCode(ErrCodeRequestCanceled)).MaxTimes(3)
	reqDone := make(chan struct{})
	rb := newResponseBody(
		newStream(str, nil, nil, nil),
		-1,
		nil,
		reqDone,
	)

	for range 3 {
		go rb.Close()
	}
	select {
	case <-reqDone:
	case <-time.After(time.Second):
		t.Fatal("reqDone should be closed")
	}
}

func TestResponseBodyShortContent(t *testing.T) {
	var buf bytes.Buffer
	buf.Write(getDataFrame([]byte("foo")))

	mockCtrl := gomock.NewController(t)
	str := NewMockDatagramStream(mockCtrl)
	str.EXPECT().StreamID().Return(quic.StreamID(42)).AnyTimes()
	str.EXPECT().Read(gomock.Any()).DoAndReturn(buf.Read).AnyTimes()
	rb := newResponseBody(
		newStream(str, nil, nil, nil),
		6,
		nil,
		make(chan struct{}),
	)
	data, err := io.ReadAll(rb)
	require.Equal(t, []byte("foo"), data)
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	// check that repeated calls to Read also return the right error
	n, err := rb.Read([]byte{0})
	require.Zero(t, n)
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
}

func TestResponseBodyLengthLimiting(t *testing.T) {
	t.Run("along frame boundary", func(t *testing.T) {
		testResponseBodyLengthLimiting(t, true)
	})

	t.Run("in the middle of a frame", func(t *testing.T) {
		testResponseBodyLengthLimiting(t, false)
	})
}

func testResponseBodyLengthLimiting(t *testing.T, alongFrameBoundary bool) {
	var buf bytes.Buffer
	buf.Write(getDataFrame([]byte("foo")))
	buf.Write(getDataFrame([]byte("bar")))

	l := int64(4)
	if alongFrameBoundary {
		l = 3
	}
	mockCtrl := gomock.NewController(t)
	str := NewMockDatagramStream(mockCtrl)
	str.EXPECT().StreamID().Return(quic.StreamID(42)).AnyTimes()
	str.EXPECT().CancelRead(quic.StreamErrorCode(ErrCodeMessageError))
	str.EXPECT().CancelWrite(quic.StreamErrorCode(ErrCodeMessageError))
	str.EXPECT().Read(gomock.Any()).DoAndReturn(buf.Read).AnyTimes()
	rb := newResponseBody(
		newStream(str, nil, nil, nil),
		l,
		nil,
		make(chan struct{}),
	)
	data, err := io.ReadAll(rb)
	require.Equal(t, []byte("foobar")[:l], data)
	require.ErrorIs(t, err, errTooMuchData)
	// check that repeated calls to Read also return the right error
	n, err := rb.Read([]byte{0})
	require.Zero(t, n)
	require.ErrorIs(t, err, errTooMuchData)
}

// A confirmed end of the request ends the tracked receive side, like Read
// returning io.EOF, so the connection can clear the stream.
func TestRequestBodyTryReadEOFEndsReceiveSide(t *testing.T) {
	client, server := newStreamPair(t)
	var clearer mockStreamClearer
	str := newStateTrackingStream(client, &clearer, func([]byte) error { return nil })
	body := newRequestBody(newStream(str, nil, nil, nil), -1, nil, context.Background(), nil, nil)
	require.NoError(t, server.Close())
	deadline := time.Now().Add(time.Second)
	for {
		ended, err := body.TryReadEOF()
		require.NoError(t, err)
		if ended {
			break
		}
		require.True(t, time.Now().Before(deadline), "FIN not received")
		time.Sleep(time.Millisecond)
	}
	checkDatagramReceiveError(t, str, io.EOF)
	require.NoError(t, str.Close())
	require.NotNil(t, clearer.cleared)
}

func TestRequestBodyTryReadEOFPublishesTrailers(t *testing.T) {
	var encoded bytes.Buffer
	wantTrailer := http.Header{"X-Checksum": {"verified"}}
	written, err := writeTrailers(&encoded, wantTrailer, 0, nil)
	require.NoError(t, err)
	require.True(t, written)

	str := NewMockDatagramStream(gomock.NewController(t))
	str.EXPECT().StreamID().Return(quic.StreamID(0)).AnyTimes()
	str.EXPECT().Read(gomock.Any()).DoAndReturn(encoded.Read).AnyTimes()
	gomock.InOrder(
		str.EXPECT().tryReadEOF().Return(false, nil),
		str.EXPECT().tryReadEOF().Return(true, nil),
	)
	conn := newRawConn(nil, false, 1024, nil, nil, nil, nil)
	var trailer http.Header
	body := newRequestBody(newStream(str, conn, nil, nil), 0, &trailer, context.Background(), nil, nil)

	ended, err := body.TryReadEOF()
	require.NoError(t, err)
	require.False(t, ended)
	require.Empty(t, trailer)

	n, err := body.Read(make([]byte, 1))
	require.NoError(t, err)
	require.Zero(t, n)
	require.Empty(t, trailer)

	ended, err = body.TryReadEOF()
	require.NoError(t, err)
	require.True(t, ended)
	require.Equal(t, wantTrailer, trailer)
}
