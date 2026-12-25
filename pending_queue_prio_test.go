// SPDX-FileCopyrightText: 2026 The Pion community <https://pion.ly>
// SPDX-License-Identifier: MIT

package sctp

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// pushMsg queues a message of n fragments of size bytes on stream sid,
// with its stream sequence number ssn.
func pushMsg(q *pendingQueue, sid, ssn uint16, n, size int) {
	for i := range n {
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
// checks a stream's messages go in order, and, unless interleaved, that a
// message's fragments go one after another. It returns the streams of the
// messages in the order they began.
func drain(t *testing.T, queue *pendingQueue, interleaved bool) []uint16 {
	t.Helper()
	var order []uint16
	last := map[uint16]int{}
	var in *chunkPayloadData
	for queue.size() > 0 {
		chunk := queue.peek()
		require.NotNil(t, chunk, "peek nil with chunks queued")
		if !interleaved && in != nil {
			require.Equal(t, in.streamIdentifier, chunk.streamIdentifier, "a stream cut into another's message")
		}
		require.NoError(t, queue.pop(chunk))
		if chunk.beginningFragment {
			if prev, ok := last[chunk.streamIdentifier]; ok {
				require.Equal(t, prev+1, int(chunk.streamSequenceNumber), "stream %d out of order", chunk.streamIdentifier)
			}
			last[chunk.streamIdentifier] = int(chunk.streamSequenceNumber)
			order = append(order, chunk.streamIdentifier)
		}
		in = chunk
		if chunk.endingFragment {
			in = nil
		}
	}
	require.Zero(t, queue.getNumBytes())

	return order
}

// newModeQueue is a pending queue sending messages whole (DATA), or chunks
// interleaved (I-DATA) by the built-in weighted fair queueing.
func newModeQueue(t *testing.T, interleaved bool) *pendingQueue {
	t.Helper()
	queue := newPendingQueue(func() InterleavingStreamScheduler {
		return newWeightedFairQueueingPendingQueuePolicy(nil)
	})
	require.NoError(t, queue.setInterleaving(interleaved))

	return queue
}

// modes are the ones newModeQueue makes, by subtest name.
func modes() map[string]bool {
	return map[string]bool{"data": false, "idata": true}
}

// popN pops n chunks, as the association sends them.
func popN(t *testing.T, queue *pendingQueue, n int) {
	t.Helper()
	for range n {
		require.NoError(t, queue.pop(queue.peek()))
	}
}

func TestPendingQueueFIFOWithoutPriority(t *testing.T) {
	queue := newPendingQueue(nil)
	pushMsg(queue, 1, 0, 3, 100)
	pushMsg(queue, 2, 0, 1, 100)
	pushMsg(queue, 1, 1, 2, 100)
	assert.Equal(t, []uint16{1, 2, 1}, drain(t, queue, false))
	assert.False(t, queue.prioritized())
}

func TestPendingQueueLevelFirst(t *testing.T) {
	for name, interleaved := range modes() {
		t.Run(name, func(t *testing.T) {
			queue := newModeQueue(t, interleaved)
			queue.setPriority(5, streamPriority{level: 1, weight: 1}) // a download
			queue.setPriority(0, streamPriority{level: 0, weight: 1}) // replies
			for i := range uint16(4) {
				pushMsg(queue, 5, i, 12, 1200)
			}
			pushMsg(queue, 0, 0, 1, 200)
			assert.Equal(t, uint16(0), drain(t, queue, interleaved)[0], "the reply did not go first")
		})
	}
}

// A reply queued while a download's message is half sent waits for that
// message only without I-DATA, for nothing with it.
func TestPendingQueueReplyDuringMessage(t *testing.T) {
	for name, interleaved := range modes() {
		t.Run(name, func(t *testing.T) {
			queue := newModeQueue(t, interleaved)
			queue.setPriority(0, streamPriority{level: 0, weight: 1})
			for i := range uint16(3) {
				pushMsg(queue, 5, i, 12, 1200)
			}
			popN(t, queue, 5) // half of the first download message
			pushMsg(queue, 0, 0, 1, 200)
			next := queue.peek()
			if interleaved {
				assert.Equal(t, uint16(0), next.streamIdentifier, "the reply did not cut into the download's message")
			} else {
				assert.Equal(t, uint16(5), next.streamIdentifier, "the download's message was not finished first")
				assert.False(t, next.beginningFragment, "the download's message was not finished first")
			}
			assert.Equal(t, uint16(0), drain(t, queue, interleaved)[0], "the reply's message did not go next")
		})
	}
}

func TestPendingQueueWeights(t *testing.T) {
	for name, interleaved := range modes() {
		t.Run(name, func(t *testing.T) {
			queue := newModeQueue(t, interleaved)
			queue.setPriority(1, streamPriority{level: 1, weight: 8})
			queue.setPriority(2, streamPriority{level: 1, weight: 1})
			for i := range uint16(90) {
				pushMsg(queue, 1, i, 1, 1000)
				pushMsg(queue, 2, i, 1, 1000)
			}
			n1 := 0
			for _, s := range drain(t, queue, interleaved)[:90] {
				if s == 1 {
					n1++
				}
			}
			assert.InDelta(t, 80, n1, 4, "stream 1's share of the first 90 messages") // 8/9 of 90
		})
	}
}

// Priorities set with ordered chunks queued, one message half sent: the
// message is finished first, the streams keep their order.
func TestPendingQueueSetPriorityMidMessage(t *testing.T) {
	queue := newPendingQueue(nil)
	pushMsg(queue, 5, 0, 4, 100)
	pushMsg(queue, 7, 0, 1, 100)
	pushMsg(queue, 5, 1, 2, 100)
	popN(t, queue, 1)
	queue.setPriority(7, streamPriority{level: 0, weight: 1})
	next := queue.peek()
	assert.Equal(t, uint16(5), next.streamIdentifier, "5's message was not finished first")
	assert.False(t, next.beginningFragment, "5's message was not finished first")
	// The messages begun in drain: 7's (first now), then 5's second.
	assert.Equal(t, []uint16{7, 5}, drain(t, queue, false))
}

// Priorities set before I-DATA is negotiated are set again on the
// interleaving scheduler; a reset stream's is dropped.
func TestPendingQueuePriorityAcrossInterleaving(t *testing.T) {
	queue := newPendingQueue(func() InterleavingStreamScheduler {
		return newWeightedFairQueueingPendingQueuePolicy(nil)
	})
	queue.setPriority(0, streamPriority{level: 0, weight: 1})
	require.NoError(t, queue.setInterleaving(true))
	pushMsg(queue, 5, 0, 12, 1200)
	pushMsg(queue, 0, 0, 1, 200)
	assert.Equal(t, uint16(0), drain(t, queue, true)[0], "the reply did not go first")
	queue.forgetPriority(0)
	assert.False(t, queue.prioritized())

	var none *pendingQueue
	none.forgetPriority(0) // an association made without a queue (tests)
}

// A lower level goes strictly first, whatever the weights and sizes: its
// large messages before the small ones of a level 1 stream of much weight,
// which would go first by weight alone.
func TestPendingQueueLevelStrict(t *testing.T) {
	for name, interleaved := range modes() {
		t.Run(name, func(t *testing.T) {
			queue := newModeQueue(t, interleaved)
			queue.setPriority(0, streamPriority{level: 0, weight: 1})
			queue.setPriority(5, streamPriority{level: 1, weight: 100})
			for i := range uint16(4) {
				pushMsg(queue, 5, i, 1, 100)
			}
			for i := range uint16(3) {
				pushMsg(queue, 0, i, 12, 1200)
			}
			assert.Equal(t, []uint16{0, 0, 0, 5, 5, 5, 5}, drain(t, queue, interleaved))
		})
	}
}

// A stream's finish tag is in its level's virtual time. A stream that sent
// a lot at one level and then goes at another, moved there or reset and its
// id reused, shares the new level at once with the streams there.
func TestPendingQueueChangeLevel(t *testing.T) {
	const moved, peer = 1, 2
	low, high := streamPriority{level: 1, weight: 1}, streamPriority{level: 0, weight: 1}
	for _, tc := range []struct {
		name   string
		before *streamPriority // the moved stream's
		change func(t *testing.T, queue *pendingQueue)
	}{
		{"moved", &low, func(*testing.T, *pendingQueue) {}},
		{"moved with chunks queued", &low, func(_ *testing.T, queue *pendingQueue) {
			pushMsg(queue, moved, 500, 3, 100)
		}},
		{"reused", &low, func(_ *testing.T, queue *pendingQueue) { queue.forgetPriority(moved) }},
		{"reused, no priority before", nil, func(_ *testing.T, queue *pendingQueue) { queue.forgetPriority(moved) }},
		// The peer closed the stream first: our reset marker goes after.
		{"reused, reset marker sent last", &low, func(t *testing.T, queue *pendingQueue) {
			t.Helper()
			queue.forgetPriority(moved)
			pushMsg(queue, moved, 0, 1, 0)
			popN(t, queue, 1)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for name, interleaved := range modes() {
				t.Run(name, func(t *testing.T) {
					queue := newModeQueue(t, interleaved)
					queue.setPriority(peer, high)
					if tc.before != nil {
						queue.setPriority(moved, *tc.before)
					}
					for i := range uint16(500) {
						pushMsg(queue, moved, i, 1, 1000)
						popN(t, queue, 1)
					}
					tc.change(t, queue)
					queue.setPriority(moved, high)
					pushMsg(queue, moved, 501, 1, 100)
					for i := range uint16(20) {
						pushMsg(queue, peer, i, 1, 100)
					}
					var fromMoved int
					for range 10 {
						chunk := queue.peek()
						if chunk.streamIdentifier == moved {
							fromMoved++
						}
						require.NoError(t, queue.pop(chunk))
					}
					assert.NotZero(t, fromMoved, "the stream was kept waiting by its old level's tag")
				})
			}
		})
	}
}

// The other way: a stream reset after sending a lot at its level, back at
// the default one, shares that at once with the streams there.
func TestPendingQueueForgetLevel(t *testing.T) {
	for name, interleaved := range modes() {
		t.Run(name, func(t *testing.T) {
			queue := newModeQueue(t, interleaved)
			queue.setPriority(1, streamPriority{level: 0, weight: 1})
			queue.setPriority(3, streamPriority{level: 0, weight: 1}) // still by priority after
			for i := range uint16(500) {
				pushMsg(queue, 1, i, 1, 1000)
				popN(t, queue, 1)
			}
			queue.forgetPriority(1)
			for i := range uint16(20) {
				pushMsg(queue, 1, 500+i, 1, 1000)
				pushMsg(queue, 2, i, 1, 1000)
			}
			n1 := 0
			for _, s := range drain(t, queue, interleaved)[:20] {
				if s == 1 {
					n1++
				}
			}
			assert.InDelta(t, 10, n1, 1, "stream 1's share of the first 20 messages")
		})
	}
}

// A weight set anew holds for the message at the head of the queue too.
func TestPendingQueueReweighHead(t *testing.T) {
	queue := newPendingQueue(nil)
	queue.setPriority(1, streamPriority{level: 1, weight: 1})
	queue.setPriority(2, streamPriority{level: 1, weight: 2})
	pushMsg(queue, 1, 0, 1, 1000)
	pushMsg(queue, 2, 0, 1, 1000)
	require.Equal(t, uint16(2), queue.peek().streamIdentifier)
	queue.setPriority(1, streamPriority{level: 1, weight: 10})
	assert.Equal(t, []uint16{1, 2}, drain(t, queue, false))
}

// A weight of 0 counts as 1.
func TestPendingQueueWeightZero(t *testing.T) {
	for name, interleaved := range modes() {
		t.Run(name, func(t *testing.T) {
			queue := newModeQueue(t, interleaved)
			queue.setPriority(1, streamPriority{level: 1, weight: 0})
			for i := range uint16(20) {
				pushMsg(queue, 1, i, 1, 1000)
				pushMsg(queue, 2, i, 1, 1000)
			}
			n1 := 0
			for _, s := range drain(t, queue, interleaved)[:20] {
				if s == 1 {
					n1++
				}
			}
			assert.InDelta(t, 10, n1, 1, "stream 1's share of the first 20 messages")
		})
	}
}

// Priorities given while I-DATA is on hold when the queue goes back to
// whole messages.
func TestPendingQueuePriorityBackToMessages(t *testing.T) {
	queue := newModeQueue(t, true)
	queue.setPriority(0, streamPriority{level: 0, weight: 1})
	require.NoError(t, queue.setInterleaving(false))
	pushMsg(queue, 5, 0, 1, 100)
	pushMsg(queue, 0, 0, 12, 1200)
	assert.Equal(t, []uint16{0, 5}, drain(t, queue, false))
}

// With streams scheduled, only the chunk that goes next can be popped.
func TestPendingQueuePopWrongChunk(t *testing.T) {
	queue := newPendingQueue(nil)
	queue.setPriority(1, streamPriority{level: 0, weight: 1})
	pushMsg(queue, 1, 0, 2, 100)
	first := queue.peek()
	other := &chunkPayloadData{streamIdentifier: 1, beginningFragment: true}
	require.ErrorIs(t, queue.pop(other), ErrUnexpectedChunkPoppedOrdered)
	require.NoError(t, queue.pop(first))
	require.ErrorIs(t, queue.pop(first), ErrUnexpectedChunkPoppedOrdered, "in the middle of a message")
	require.NoError(t, queue.pop(queue.peek()))
	require.Zero(t, queue.size())
}

// The weights configured for the I-DATA scheduler hold for the streams
// without a priority, and again for one that was reset.
func TestWeightedFairQueueingConfiguredWeight(t *testing.T) {
	policy := newWeightedFairQueueingPendingQueuePolicy(map[uint16]uint16{1: 8, 2: 4})
	policy.setPriority(1, streamPriority{level: 1, weight: 2})
	assert.Equal(t, uint16(2), policy.weight(1))
	assert.Equal(t, uint16(4), policy.weight(2))
	assert.Equal(t, uint16(1), policy.weight(3))
	policy.forgetPriority(1)
	assert.Equal(t, uint16(8), policy.weight(1))
}

// Reset starts the virtual times anew and keeps the priorities.
func TestWeightedFairQueueingResetWithPriorities(t *testing.T) {
	policy := newWeightedFairQueueingPendingQueuePolicy(nil)
	policy.setPriority(0, streamPriority{level: 0, weight: 1})
	for _, id := range []uint16{0, 5} {
		chunk := &chunkPayloadData{streamIdentifier: id, userData: make([]byte, 1000)}
		policy.Push(chunk)
		require.NoError(t, policy.Pop(policy.Peek()))
		require.NotZero(t, policy.timeOf(id))
	}
	policy.Reset()
	assert.Zero(t, policy.timeOf(0))
	assert.Zero(t, policy.timeOf(5))
	assert.Equal(t, uint8(0), policy.level(0))
}

// A scheduler that does not send by priority is not limited to a burst
// for one either.
func TestPendingQueueNotPrioritizedByOtherSchedulers(t *testing.T) {
	queue := newPendingQueue(func() InterleavingStreamScheduler { return newRoundRobinPendingQueuePolicy() })
	queue.setPriority(0, streamPriority{level: 0, weight: 1})
	assert.True(t, queue.prioritized())
	require.NoError(t, queue.setInterleaving(true))
	assert.False(t, queue.prioritized())
}
