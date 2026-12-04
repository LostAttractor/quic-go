package quic

import (
	"bytes"
	"context"
	"errors"
	"sync"

	"github.com/LostAttractor/quic-go/internal/utils"
	"github.com/LostAttractor/quic-go/internal/utils/ringbuffer"
	"github.com/LostAttractor/quic-go/internal/wire"
	"github.com/LostAttractor/quic-go/qlog"
	"github.com/LostAttractor/quic-go/qlogwriter"
)

const (
	maxDatagramSendQueueLen = 32
	maxDatagramRcvQueueLen  = 128
)

var (
	// ErrDatagramQueueFull means nonblocking admission accepted no datagram.
	ErrDatagramQueueFull = errors.New("QUIC DATAGRAM send queue full")
	// ErrDatagramBatchTooLarge means a batch exceeds the send queue, so it can never be admitted.
	ErrDatagramBatchTooLarge = errors.New("QUIC DATAGRAM batch exceeds the send queue")
)

// A DatagramDropReason says why a connection discarded a DATAGRAM frame,
// as reported to [Config.DatagramDropped].
type DatagramDropReason uint8

const (
	// DatagramDropReceiveQueueFull: a received datagram found the receive queue full.
	DatagramDropReceiveQueueFull DatagramDropReason = iota
	// DatagramDropTooLarge: a queued datagram fits in no packet the connection can send.
	DatagramDropTooLarge
	// DatagramDropClosed: a queued datagram was still unsent when the connection closed.
	DatagramDropClosed
)

type datagramQueue struct {
	sendMx    sync.Mutex
	sendQueue ringbuffer.RingBuffer[*wire.DatagramFrame]
	sent      chan struct{} // used to notify Add that a datagram was dequeued

	rcvMx    sync.Mutex
	rcvQueue [][]byte
	rcvd     chan struct{} // used to notify Receive that a new datagram was received

	closeErr error
	closed   chan struct{}

	hasData func()
	dropped func(DatagramDropReason, int) // Config.DatagramDropped

	logger  utils.Logger
	qlogger qlogwriter.Recorder
}

func newDatagramQueue(hasData func(), logger utils.Logger, qlogger qlogwriter.Recorder) *datagramQueue {
	return &datagramQueue{
		hasData: hasData,
		rcvd:    make(chan struct{}, 1),
		sent:    make(chan struct{}, 1),
		closed:  make(chan struct{}),
		logger:  logger,
		qlogger: qlogger,
	}
}

// Add queues a new DATAGRAM frame for sending.
// Up to 32 DATAGRAM frames will be queued.
// Once that limit is reached, Add blocks until the queue size has reduced.
func (h *datagramQueue) Add(f *wire.DatagramFrame) error {
	h.sendMx.Lock()

	for {
		// don't queue frames after the connection is closed
		select {
		case <-h.closed:
			h.sendMx.Unlock()
			return h.closeErr
		default:
		}

		if h.sendQueue.Len() < maxDatagramSendQueueLen {
			h.sendQueue.PushBack(f)
			h.sendMx.Unlock()
			h.hasData()
			return nil
		}
		select {
		case <-h.sent: // drain any stale notification, so we don't wake up immediately below
		default:
		}
		h.sendMx.Unlock()
		// The queue is full. Wait until a frame is dequeued.
		select {
		case <-h.closed:
			return h.closeErr
		case <-h.sent:
		}
		h.sendMx.Lock()
	}
}

// TryAdd queues all of ps or none of them. It copies them only after
// admission; a full queue never retains the caller.
func (h *datagramQueue) TryAdd(ps ...[]byte) error {
	if len(ps) > maxDatagramSendQueueLen {
		return ErrDatagramBatchTooLarge
	}
	h.sendMx.Lock()
	select {
	case <-h.closed:
		h.sendMx.Unlock()
		return h.closeErr
	default:
	}
	if h.sendQueue.Len()+len(ps) > maxDatagramSendQueueLen {
		h.sendMx.Unlock()
		return ErrDatagramQueueFull
	}
	for _, p := range ps {
		h.sendQueue.PushBack(&wire.DatagramFrame{DataLenPresent: true, Data: bytes.Clone(p)})
	}
	h.sendMx.Unlock()
	h.hasData()
	return nil
}

// Peek gets the next DATAGRAM frame for sending.
// If actually sent out, Pop needs to be called before the next call to Peek.
func (h *datagramQueue) Peek() *wire.DatagramFrame {
	h.sendMx.Lock()
	defer h.sendMx.Unlock()
	if h.sendQueue.Empty() {
		return nil
	}
	return h.sendQueue.PeekFront()
}

func (h *datagramQueue) Pop() {
	h.sendMx.Lock()
	defer h.sendMx.Unlock()
	_ = h.sendQueue.PopFront()
	select {
	case h.sent <- struct{}{}:
	default:
	}
}

// HandleDatagramFrame handles a received DATAGRAM frame.
func (h *datagramQueue) HandleDatagramFrame(f *wire.DatagramFrame) {
	data := make([]byte, len(f.Data))
	copy(data, f.Data)
	var queued bool
	h.rcvMx.Lock()
	if len(h.rcvQueue) < maxDatagramRcvQueueLen {
		h.rcvQueue = append(h.rcvQueue, data)
		queued = true
		select {
		case h.rcvd <- struct{}{}:
		default:
		}
	}
	h.rcvMx.Unlock()

	if !queued {
		h.drop(DatagramDropReceiveQueueFull, len(f.Data))
		if h.logger.Debug() {
			h.logger.Debugf("Discarding received DATAGRAM frame (%d bytes payload)", len(f.Data))
		}
		if h.qlogger != nil {
			h.qlogger.RecordEvent(qlog.DatagramDropped{
				Direction: qlog.DirectionReceiving,
				Raw:       qlog.RawInfo{Length: len(f.Data), PayloadLength: qlog.OmitLength},
				Trigger:   "buffer_full",
			})
		}
	}
}

// Receive gets a received DATAGRAM frame.
func (h *datagramQueue) Receive(ctx context.Context) ([]byte, error) {
	if err := context.Cause(ctx); err != nil {
		return nil, err
	}
	for {
		h.rcvMx.Lock()
		if len(h.rcvQueue) > 0 {
			data := h.rcvQueue[0]
			h.rcvQueue = h.rcvQueue[1:]
			h.rcvMx.Unlock()
			return data, nil
		}
		h.rcvMx.Unlock()
		select {
		case <-h.rcvd:
			continue
		case <-h.closed:
			return nil, h.closeErr
		case <-ctx.Done():
			return nil, context.Cause(ctx)
		}
	}
}

func (h *datagramQueue) CloseWithError(e error) {
	h.sendMx.Lock()
	h.closeErr = e
	close(h.closed)
	h.sendMx.Unlock()
	// Nothing is queued or sent anymore: report what is left as dropped.
	for f := h.Peek(); f != nil; f = h.Peek() {
		h.Pop()
		h.drop(DatagramDropClosed, len(f.Data))
	}
}

func (h *datagramQueue) drop(reason DatagramDropReason, size int) {
	if h.dropped != nil {
		h.dropped(reason, size)
	}
}
