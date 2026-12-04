// SPDX-FileCopyrightText: 2023 The Pion community <https://pion.ly>
// SPDX-License-Identifier: MIT

package sctp

import (
	"errors"
)

// pendingBaseQueue

type pendingBaseQueue struct {
	queue []*chunkPayloadData
}

func newPendingBaseQueue() *pendingBaseQueue {
	return &pendingBaseQueue{queue: []*chunkPayloadData{}}
}

func (q *pendingBaseQueue) push(c *chunkPayloadData) {
	q.queue = append(q.queue, c)
}

func (q *pendingBaseQueue) pop() *chunkPayloadData {
	if len(q.queue) == 0 {
		return nil
	}
	c := q.queue[0]
	q.queue[0] = nil
	q.queue = q.queue[1:]

	return c
}

func (q *pendingBaseQueue) get(i int) *chunkPayloadData {
	if q == nil || len(q.queue) == 0 || i < 0 || i >= len(q.queue) {
		return nil
	}

	return q.queue[i]
}

func (q *pendingBaseQueue) size() int {
	if q == nil {
		return 0
	}

	return len(q.queue)
}

// pendingQueue

// streamPriority is how a stream's ordered messages are scheduled against
// the other streams' (Association.SetStreamPriority): a lower level goes
// strictly first; streams of one level share by weight (weighted fair
// queueing over message bytes).
type streamPriority struct {
	level  uint8
	weight uint16
}

// defaultStreamPriority is a stream's priority once some stream has one and
// it has none.
var defaultStreamPriority = streamPriority{level: 1, weight: 1} //nolint:gochecknoglobals

type pendingQueue struct {
	unorderedQueue      *pendingBaseQueue
	orderedQueue        *pendingBaseQueue // nil once streams are scheduled
	nBytes              int
	selected            bool
	unorderedIsSelected bool

	// Stream scheduling, once a priority was set: the ordered chunks are
	// kept per stream, and the message to send next is picked among the
	// streams' first ones. A message's chunks still go one after another
	// (selected, selStream): without I-DATA (RFC 8260) its fragments must
	// take consecutive TSNs, which are given as they are popped.
	streams   map[uint16]*pendingBaseQueue
	nOrdered  int
	selStream uint16
	prio      map[uint16]streamPriority
	finish    map[uint16]float64 // the last finish tag of each stream
	head      map[uint16]float64 // the finish tag of each stream's first message, given as it got there
	vtime     map[uint8]float64  // per level: the finish tag of the message last picked
}

// Pending queue errors.
var (
	ErrUnexpectedChuckPoppedUnordered = errors.New("unexpected chunk popped (unordered)")
	ErrUnexpectedChuckPoppedOrdered   = errors.New("unexpected chunk popped (ordered)")
	ErrUnexpectedQState               = errors.New("unexpected q state (should've been selected)")
)

func newPendingQueue() *pendingQueue {
	return &pendingQueue{
		unorderedQueue: newPendingBaseQueue(),
		orderedQueue:   newPendingBaseQueue(),
	}
}

// setPriority schedules the ordered messages of stream id by p from now on;
// the chunks queued so far keep their order within each stream.
func (q *pendingQueue) setPriority(id uint16, prio streamPriority) {
	if prio.weight == 0 {
		prio.weight = 1
	}
	if q.streams == nil {
		q.streams = map[uint16]*pendingBaseQueue{}
		q.prio = map[uint16]streamPriority{}
		q.finish = map[uint16]float64{}
		q.head = map[uint16]float64{}
		q.vtime = map[uint8]float64{}
		if q.selected && !q.unorderedIsSelected {
			if c := q.orderedQueue.get(0); c != nil {
				q.selStream = c.streamIdentifier
			}
		}
		for _, c := range q.orderedQueue.queue {
			q.streamQueue(c.streamIdentifier).push(c)
			q.nOrdered++
		}
		q.orderedQueue = nil
	}
	q.prio[id] = prio
}

// forgetPriority drops what is kept for stream id, which was reset: its id
// may be given to a new stream.
func (q *pendingQueue) forgetPriority(id uint16) {
	if q.streams == nil {
		return
	}
	delete(q.prio, id)
	delete(q.finish, id)
	delete(q.head, id)
}

func (q *pendingQueue) streamQueue(id uint16) *pendingBaseQueue {
	sq, ok := q.streams[id]
	if !ok {
		sq = newPendingBaseQueue()
		q.streams[id] = sq
	}

	return sq
}

func (q *pendingQueue) priority(id uint16) streamPriority {
	if p, ok := q.prio[id]; ok {
		return p
	}

	return defaultStreamPriority
}

// messageLen is the size of the message that starts sq.
func messageLen(sq *pendingBaseQueue) int {
	n := 0
	for _, c := range sq.queue {
		n += len(c.userData)
		if c.endingFragment {
			break
		}
	}

	return n
}

// finishTag is the finish tag of the message that starts stream id's
// queue: given once, as the message gets there (self-clocked fair
// queueing), from the level's virtual time or the stream's last tag,
// whichever is later.
func (q *pendingQueue) finishTag(id uint16, sq *pendingBaseQueue) float64 {
	if tag, ok := q.head[id]; ok {
		return tag
	}
	p := q.priority(id)
	start := q.finish[id]
	if v := q.vtime[p.level]; v > start {
		start = v
	}
	tag := start + float64(messageLen(sq))/float64(p.weight)
	q.head[id] = tag

	return tag
}

// next is the stream whose message goes next: of the lowest level with a
// message queued, the one with the lowest finish tag (the lowest id on a
// tie).
func (q *pendingQueue) next() (uint16, bool) {
	var (
		best      uint16
		bestLevel uint8
		bestTag   float64
		found     bool
	)
	for id, sq := range q.streams {
		if sq.size() == 0 {
			continue
		}
		level := q.priority(id).level
		tag := q.finishTag(id, sq)
		if !found || level < bestLevel ||
			(level == bestLevel && (tag < bestTag || (tag == bestTag && id < best))) {
			best, bestLevel, bestTag, found = id, level, tag, true
		}
	}

	return best, found
}

func (q *pendingQueue) push(c *chunkPayloadData) {
	switch {
	case c.unordered:
		q.unorderedQueue.push(c)
	case q.streams == nil:
		q.orderedQueue.push(c)
	default:
		q.streamQueue(c.streamIdentifier).push(c)
		q.nOrdered++
	}
	q.nBytes += len(c.userData)
}

func (q *pendingQueue) peek() *chunkPayloadData {
	if q.selected {
		switch {
		case q.unorderedIsSelected:
			return q.unorderedQueue.get(0)
		case q.streams == nil:
			return q.orderedQueue.get(0)
		default:
			return q.streams[q.selStream].get(0)
		}
	}

	if c := q.unorderedQueue.get(0); c != nil {
		return c
	}
	if q.streams == nil {
		return q.orderedQueue.get(0)
	}
	if id, ok := q.next(); ok {
		return q.streams[id].get(0)
	}

	return nil
}

func (q *pendingQueue) popOrdered(id uint16) *chunkPayloadData {
	if q.streams == nil {
		return q.orderedQueue.pop()
	}
	sq := q.streams[id]
	if sq == nil {
		return nil
	}
	c := sq.pop()
	if c != nil {
		q.nOrdered--
	}
	if sq.size() == 0 {
		delete(q.streams, id)
	}

	return c
}

func (q *pendingQueue) pop(chunkPayload *chunkPayloadData) error { //nolint:cyclop
	if q.selected { //nolint:nestif
		var popped *chunkPayloadData
		if q.unorderedIsSelected {
			popped = q.unorderedQueue.pop()
			if popped != chunkPayload {
				return ErrUnexpectedChuckPoppedUnordered
			}
		} else {
			if q.streams != nil && q.streams[q.selStream].get(0) != chunkPayload {
				return ErrUnexpectedChuckPoppedOrdered
			}
			popped = q.popOrdered(q.selStream)
			if popped != chunkPayload {
				return ErrUnexpectedChuckPoppedOrdered
			}
		}
		if popped.endingFragment {
			q.selected = false
		}
	} else {
		if !chunkPayload.beginningFragment {
			return ErrUnexpectedQState
		}
		if chunkPayload.unordered {
			popped := q.unorderedQueue.pop()
			if popped != chunkPayload {
				return ErrUnexpectedChuckPoppedUnordered
			}
			if !popped.endingFragment {
				q.selected = true
				q.unorderedIsSelected = true
			}
		} else {
			id := chunkPayload.streamIdentifier
			if q.streams != nil {
				sq := q.streams[id]
				if sq.get(0) != chunkPayload {
					return ErrUnexpectedChuckPoppedOrdered
				}
				// The message is picked: its finish tag becomes the
				// stream's and its level's virtual time.
				tag := q.finishTag(id, sq)
				q.finish[id] = tag
				q.vtime[q.priority(id).level] = tag
				delete(q.head, id)
			}
			popped := q.popOrdered(id)
			if popped != chunkPayload {
				return ErrUnexpectedChuckPoppedOrdered
			}
			if !popped.endingFragment {
				q.selected = true
				q.unorderedIsSelected = false
				q.selStream = id
			}
		}
	}
	q.nBytes -= len(chunkPayload.userData)

	return nil
}

func (q *pendingQueue) getNumBytes() int {
	return q.nBytes
}

func (q *pendingQueue) size() int {
	if q.streams == nil {
		return q.unorderedQueue.size() + q.orderedQueue.size()
	}

	return q.unorderedQueue.size() + q.nOrdered
}
