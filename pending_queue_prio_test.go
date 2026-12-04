// SPDX-FileCopyrightText: 2023 The Pion community <https://pion.ly>
// SPDX-License-Identifier: MIT

package sctp

import (
	"testing"
)

// pushMsg queues a message of n fragments of size bytes on stream sid,
// with its stream sequence number ssn.
func pushMsg(q *pendingQueue, sid, ssn uint16, n, size int) {
	for i := 0; i < n; i++ {
		q.push(&chunkPayloadData{
			streamIdentifier:     sid,
			streamSequenceNumber: ssn,
			beginningFragment:    i == 0,
			endingFragment:       i == n-1,
			userData:             make([]byte, size),
		})
	}
}

// drain pops everything as the association does (peek, then pop it) and
// checks a message's fragments go one after another and a stream's
// messages in order. It returns the streams of the messages in the order
// sent.
func drain(t *testing.T, queue *pendingQueue) []uint16 { //nolint:cyclop
	t.Helper()
	var order []uint16
	last := map[uint16]int{}
	var in *chunkPayloadData
	for queue.size() > 0 {
		chunk := queue.peek()
		if chunk == nil {
			t.Fatal("peek nil with chunks queued")
		}
		if in != nil && chunk.streamIdentifier != in.streamIdentifier {
			t.Fatalf("stream %d cut into stream %d's message", chunk.streamIdentifier, in.streamIdentifier)
		}
		if err := queue.pop(chunk); err != nil {
			t.Fatal(err)
		}
		if chunk.beginningFragment {
			if prev, ok := last[chunk.streamIdentifier]; ok && int(chunk.streamSequenceNumber) != prev+1 {
				t.Fatalf("stream %d: ssn %d after %d", chunk.streamIdentifier, chunk.streamSequenceNumber, prev)
			}
			last[chunk.streamIdentifier] = int(chunk.streamSequenceNumber)
			order = append(order, chunk.streamIdentifier)
		}
		in = chunk
		if chunk.endingFragment {
			in = nil
		}
	}
	if queue.getNumBytes() != 0 {
		t.Fatalf("%d bytes left", queue.getNumBytes())
	}

	return order
}

func TestPendingQueueFIFOWithoutPriority(t *testing.T) {
	q := newPendingQueue()
	pushMsg(q, 1, 0, 3, 100)
	pushMsg(q, 2, 0, 1, 100)
	pushMsg(q, 1, 1, 2, 100)
	got := drain(t, q)
	want := []uint16{1, 2, 1}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("order %v, want %v", got, want)
		}
	}
}

func TestPendingQueueLevelFirst(t *testing.T) {
	q := newPendingQueue()
	q.setPriority(5, streamPriority{level: 1, weight: 1}) // download
	q.setPriority(0, streamPriority{level: 0, weight: 1}) // replies
	for i := uint16(0); i < 4; i++ {
		pushMsg(q, 5, i, 12, 1200)
	}
	pushMsg(q, 0, 0, 1, 200)
	got := drain(t, q)
	if got[0] != 0 {
		t.Fatalf("order %v: the reply did not go first", got)
	}
}

// A reply queued while a download's message is half sent waits for that
// message only.
func TestPendingQueueReplyAfterCurrentMessage(t *testing.T) {
	queue := newPendingQueue()
	queue.setPriority(0, streamPriority{level: 0, weight: 1})
	for i := uint16(0); i < 3; i++ {
		pushMsg(queue, 5, i, 12, 1200)
	}
	for i := 0; i < 5; i++ { // half of the first download message
		c := queue.peek()
		if err := queue.pop(c); err != nil {
			t.Fatal(err)
		}
	}
	pushMsg(queue, 0, 0, 1, 200)
	if c := queue.peek(); c.streamIdentifier != 5 || c.beginningFragment {
		t.Fatal("the download's message was not finished first")
	}
	got := drain(t, queue) // messages begun in drain
	if got[0] != 0 {
		t.Fatalf("order %v: want the reply right after the download's message", got)
	}
}

func TestPendingQueueWeights(t *testing.T) {
	q := newPendingQueue()
	q.setPriority(1, streamPriority{level: 1, weight: 8})
	q.setPriority(2, streamPriority{level: 1, weight: 1})
	for i := uint16(0); i < 90; i++ {
		pushMsg(q, 1, i, 1, 1000)
		pushMsg(q, 2, i, 1, 1000)
	}
	got := drain(t, q)
	n1 := 0
	for _, s := range got[:90] {
		if s == 1 {
			n1++
		}
	}
	if n1 < 76 || n1 > 84 { // 8/9 of 90 = 80
		t.Fatalf("stream 1 sent %d of the first 90 messages, want about 80", n1)
	}
}

// Priorities set with ordered chunks queued, one message half sent: the
// message is finished first, the streams keep their order.
func TestPendingQueueSetPriorityMidMessage(t *testing.T) {
	q := newPendingQueue()
	pushMsg(q, 5, 0, 4, 100)
	pushMsg(q, 7, 0, 1, 100)
	pushMsg(q, 5, 1, 2, 100)
	c := q.peek()
	if err := q.pop(c); err != nil {
		t.Fatal(err)
	}
	q.setPriority(7, streamPriority{level: 0, weight: 1})
	if c := q.peek(); c.streamIdentifier != 5 || c.beginningFragment {
		t.Fatal("5's message was not finished first")
	}
	got := drain(t, q) // messages begun in drain: 7's (first now), then 5's second
	if len(got) != 2 || got[0] != 7 || got[1] != 5 {
		t.Fatalf("order %v, want [7 5]", got)
	}
}
