// SPDX-FileCopyrightText: 2026 The Pion community <https://pion.ly>
// SPDX-License-Identifier: MIT

package sctp

import (
	"errors"
	"math"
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

	if len(q.queue) == 0 {
		q.queue = nil
	} else {
		q.queue = q.queue[1:]
	}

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

type pendingQueuePolicy interface {
	push(*chunkPayloadData)
	peek() *chunkPayloadData
	pop(*chunkPayloadData) error
}

// streamPriority is how a stream's messages are scheduled against the
// other streams' (Association.SetStreamPriority): a lower level goes
// strictly first; streams of one level share by weight (weighted fair
// queueing over message bytes, or chunk bytes with I-DATA).
type streamPriority struct {
	level  uint8
	weight uint16
}

// defaultStreamPriority is the priority of a stream that was given none,
// once some other stream was given one: it goes after the streams of
// level 0.
var defaultStreamPriority = streamPriority{level: 1, weight: 1} //nolint:gochecknoglobals

// priorityPolicy is a pending queue policy that can send streams by
// priority.
type priorityPolicy interface {
	setPriority(id uint16, prio streamPriority)
	forgetPriority(id uint16)
}

type messagePendingQueuePolicy struct {
	unorderedQueue      *pendingBaseQueue
	orderedQueue        *pendingBaseQueue // nil once streams are scheduled
	selected            bool
	unorderedIsSelected bool

	// Stream scheduling, once a priority was set: the ordered chunks are
	// kept per stream, and the message to send next is picked among the
	// streams' first ones. A message's chunks still go one after another
	// (selected, selStream): without I-DATA its fragments must take
	// consecutive TSNs, which are given as they are popped.
	streams   map[uint16]*pendingBaseQueue
	selStream uint16
	prio      map[uint16]streamPriority

	streamFinish map[uint16]float64 // per stream: the finish tag of its message last picked
	headFinish   map[uint16]float64 // per stream: the finish tag of its first message, once it has one
	levelTime    map[uint8]float64  // per level, its virtual time: the finish tag of the message last picked
}

// setPriority schedules the ordered messages of stream id by prio from now
// on, those queued too; they keep their order within the stream.
func (q *messagePendingQueuePolicy) setPriority(id uint16, prio streamPriority) {
	if q.streams == nil {
		q.streams = map[uint16]*pendingBaseQueue{}
		q.prio = map[uint16]streamPriority{}
		q.streamFinish = map[uint16]float64{}
		q.headFinish = map[uint16]float64{}
		q.levelTime = map[uint8]float64{}
		if q.selected && !q.unorderedIsSelected {
			if c := q.orderedQueue.get(0); c != nil {
				q.selStream = c.streamIdentifier
			}
		}
		for _, c := range q.orderedQueue.queue {
			q.streamQueue(c.streamIdentifier).push(c)
		}
		q.orderedQueue = nil
	}
	old := q.priority(id)
	q.prio[id] = prio
	if prio != old {
		delete(q.headFinish, id) // given by the old priority
	}
	if prio.level != old.level {
		// In the old level's virtual time: kept, a stream that sent a lot
		// there would wait until the new level has sent as much.
		delete(q.streamFinish, id)
	}
}

// forgetPriority drops what is kept for stream id, which was reset: its id
// may be given to a new stream.
func (q *messagePendingQueuePolicy) forgetPriority(id uint16) {
	if q.streams == nil {
		return
	}
	delete(q.prio, id)
	delete(q.streamFinish, id)
	delete(q.headFinish, id)
}

func (q *messagePendingQueuePolicy) streamQueue(id uint16) *pendingBaseQueue {
	sq, ok := q.streams[id]
	if !ok {
		sq = newPendingBaseQueue()
		q.streams[id] = sq
	}

	return sq
}

func (q *messagePendingQueuePolicy) priority(id uint16) streamPriority {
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

// headTag is the finish tag of the message that starts stream id's queue
// (self-clocked fair queueing). The message is given it the first time it
// is looked at there, by peek too, from the level's virtual time or the
// stream's last tag, whichever is later, and keeps it until it is picked
// or the stream's priority changes.
func (q *messagePendingQueuePolicy) headTag(id uint16, sq *pendingBaseQueue) float64 {
	if tag, ok := q.headFinish[id]; ok {
		return tag
	}
	p := q.priority(id)
	start := math.Max(q.streamFinish[id], q.levelTime[p.level])
	tag := start + float64(messageLen(sq))/float64(p.weight)
	q.headFinish[id] = tag

	return tag
}

// next is the stream whose message goes next: of the lowest level with a
// message queued, the one with the lowest finish tag (the lowest id on a
// tie).
func (q *messagePendingQueuePolicy) next() (uint16, bool) {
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
		tag := q.headTag(id, sq)
		if !found || wfqBefore(level, tag, id, bestLevel, bestTag, best) {
			best, bestLevel, bestTag, found = id, level, tag, true
		}
	}

	return best, found
}

// popStream takes the first chunk of stream id's queue.
func (q *messagePendingQueuePolicy) popStream(id uint16) *chunkPayloadData {
	sq := q.streams[id]
	c := sq.pop()
	if sq.size() == 0 {
		delete(q.streams, id)
	}

	return c
}

func newMessagePendingQueuePolicy() *messagePendingQueuePolicy {
	return &messagePendingQueuePolicy{
		unorderedQueue: newPendingBaseQueue(),
		orderedQueue:   newPendingBaseQueue(),
	}
}

func (q *messagePendingQueuePolicy) push(chunk *chunkPayloadData) {
	switch {
	case chunk.unordered:
		q.unorderedQueue.push(chunk)
	case q.streams == nil:
		q.orderedQueue.push(chunk)
	default:
		q.streamQueue(chunk.streamIdentifier).push(chunk)
	}
}

func (q *messagePendingQueuePolicy) peek() *chunkPayloadData {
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

func (q *messagePendingQueuePolicy) pop(chunkPayload *chunkPayloadData) error {
	if q.selected {
		return q.popSelected(chunkPayload)
	}
	if !chunkPayload.beginningFragment {
		return ErrUnexpectedQState
	}

	return q.popNewSelection(chunkPayload)
}

func (q *messagePendingQueuePolicy) popSelected(chunkPayload *chunkPayloadData) error {
	var (
		popped *chunkPayloadData
		err    error
	)

	switch {
	case q.unorderedIsSelected:
		popped = q.unorderedQueue.pop()
		err = ErrUnexpectedChunkPoppedUnordered
	case q.streams == nil:
		popped = q.orderedQueue.pop()
		err = ErrUnexpectedChunkPoppedOrdered
	default:
		if q.streams[q.selStream].get(0) != chunkPayload {
			return ErrUnexpectedChunkPoppedOrdered
		}
		popped = q.popStream(q.selStream)
	}
	if popped != chunkPayload {
		return err
	}
	if popped.endingFragment {
		q.selected = false
	}

	return nil
}

func (q *messagePendingQueuePolicy) popNewSelection(chunkPayload *chunkPayloadData) error {
	var (
		popped     *chunkPayloadData
		err        error
		isSelected bool
	)

	switch {
	case chunkPayload.unordered:
		popped = q.unorderedQueue.pop()
		err = ErrUnexpectedChunkPoppedUnordered
		isSelected = true
	case q.streams == nil:
		popped = q.orderedQueue.pop()
		err = ErrUnexpectedChunkPoppedOrdered
	default:
		id := chunkPayload.streamIdentifier
		sq := q.streams[id]
		if sq.get(0) != chunkPayload {
			return ErrUnexpectedChunkPoppedOrdered
		}
		// The message is picked: its finish tag becomes the stream's and
		// its level's virtual time.
		tag := q.headTag(id, sq)
		q.streamFinish[id] = tag
		q.levelTime[q.priority(id).level] = tag
		delete(q.headFinish, id)
		popped = q.popStream(id)
		q.selStream = id
	}
	if popped != chunkPayload {
		return err
	}
	if !popped.endingFragment {
		q.selected = true
		q.unorderedIsSelected = isSelected
	}

	return nil
}

type interleavingStreamSchedulerPolicy struct {
	scheduler InterleavingStreamScheduler
}

func (q *interleavingStreamSchedulerPolicy) push(chunk *chunkPayloadData) {
	q.scheduler.Push(chunk)
}

func (q *interleavingStreamSchedulerPolicy) peek() *chunkPayloadData {
	chunk := q.scheduler.Peek()
	if chunk == nil {
		return nil
	}

	return chunk.chunkPayloadData()
}

func (q *interleavingStreamSchedulerPolicy) pop(chunk *chunkPayloadData) error {
	return q.scheduler.Pop(chunk)
}

type roundRobinPendingQueuePolicy struct {
	streamQueues   map[uint16]*pendingBaseQueue
	streamOrder    []uint16
	streamSelected bool
	selectedStream uint16
}

func (q *roundRobinPendingQueuePolicy) Reset() {
	q.streamQueues = map[uint16]*pendingBaseQueue{}
	q.streamOrder = nil
	q.streamSelected = false
	q.selectedStream = 0
}

func newRoundRobinPendingQueuePolicy() *roundRobinPendingQueuePolicy {
	q := &roundRobinPendingQueuePolicy{}
	q.Reset()

	return q
}

func (q *roundRobinPendingQueuePolicy) Push(chunk StreamSchedulerChunk) {
	streamQueue := q.streamQueues[chunk.StreamIdentifier()]
	wasEmpty := streamQueue == nil || streamQueue.size() == 0
	if streamQueue == nil {
		streamQueue = newPendingBaseQueue()
		q.streamQueues[chunk.StreamIdentifier()] = streamQueue
	}
	streamQueue.push(chunk.chunkPayloadData())
	if wasEmpty {
		q.streamOrder = append(q.streamOrder, chunk.StreamIdentifier())
	}
}

func (q *roundRobinPendingQueuePolicy) Peek() StreamSchedulerChunk {
	if q.streamSelected {
		return q.streamQueues[q.selectedStream].get(0)
	}
	if len(q.streamOrder) == 0 {
		return nil
	}
	q.streamSelected = true
	q.selectedStream = q.streamOrder[0]

	return q.streamQueues[q.selectedStream].get(0)
}

func (q *roundRobinPendingQueuePolicy) Pop(chunkPayload StreamSchedulerChunk) error {
	if !q.streamSelected {
		return ErrUnexpectedQState
	}

	streamQueue := q.streamQueues[q.selectedStream]
	if streamQueue == nil {
		return ErrUnexpectedQState
	}

	popped := streamQueue.pop()
	if popped != chunkPayload.chunkPayloadData() {
		return ErrUnexpectedChunkPoppedStream
	}

	if len(q.streamOrder) > 0 {
		q.streamOrder = q.streamOrder[1:]
	}
	if streamQueue.size() > 0 {
		q.streamOrder = append(q.streamOrder, q.selectedStream)
	} else {
		delete(q.streamQueues, q.selectedStream)
	}
	q.streamSelected = false
	q.selectedStream = 0

	return nil
}

type weightedFairQueueingPendingQueuePolicy struct {
	streamQueues   map[uint16]*pendingBaseQueue
	streamFinish   map[uint16]float64
	chunkFinish    map[*chunkPayloadData]float64
	weights        map[uint16]uint16 // as configured
	virtualTime    float64
	streamSelected bool
	selectedStream uint16

	// prio, nil until setPriority: a stream of a lower level goes strictly
	// first, and each level keeps its own virtual time (levelTime). Until
	// then all streams are at one level, whose time is virtualTime.
	prio      map[uint16]streamPriority
	levelTime map[uint8]float64
}

// setPriority sets stream id's level and weight from now on; chunks queued
// keep the finish tags they got, unless its level changes. The weight goes
// before the one configured.
func (q *weightedFairQueueingPendingQueuePolicy) setPriority(id uint16, prio streamPriority) {
	if q.prio == nil {
		// Streams without a priority go after level 0 from now on.
		q.prio = map[uint16]streamPriority{}
		q.levelTime = map[uint8]float64{defaultStreamPriority.level: q.virtualTime}
	}
	old := q.level(id)
	q.prio[id] = prio
	if prio.level != old {
		q.retag(id)
	}
}

// retag gives stream id, whose level changed, its finish tags anew. The
// ones it has are in the old level's virtual time: kept, a stream that sent
// a lot there would wait until the new level has sent as much.
func (q *weightedFairQueueingPendingQueuePolicy) retag(id uint16) {
	delete(q.streamFinish, id)
	if streamQueue := q.streamQueues[id]; streamQueue != nil {
		for _, c := range streamQueue.queue {
			q.tag(c)
		}
	}
}

// forgetPriority drops the priority of stream id, a stream that was reset:
// it is back at the default level and its configured weight.
func (q *weightedFairQueueingPendingQueuePolicy) forgetPriority(id uint16) {
	if q.prio == nil {
		return
	}
	old := q.level(id)
	delete(q.prio, id)
	if q.level(id) != old {
		q.retag(id)
	}
}

// weight is stream id's weight: its priority's, else the one configured,
// else 1.
func (q *weightedFairQueueingPendingQueuePolicy) weight(id uint16) uint16 {
	if p, ok := q.prio[id]; ok {
		return p.weight
	}
	if w := q.weights[id]; w != 0 {
		return w
	}

	return 1
}

// level is stream id's level: 0 until some priority is set, then the
// default's for streams without one.
func (q *weightedFairQueueingPendingQueuePolicy) level(id uint16) uint8 {
	if q.prio == nil {
		return 0
	}
	if p, ok := q.prio[id]; ok {
		return p.level
	}

	return defaultStreamPriority.level
}

// timeOf is the virtual time of stream id's level.
func (q *weightedFairQueueingPendingQueuePolicy) timeOf(id uint16) float64 {
	if q.prio == nil {
		return q.virtualTime
	}

	return q.levelTime[q.level(id)]
}

func (q *weightedFairQueueingPendingQueuePolicy) Reset() {
	q.streamQueues = map[uint16]*pendingBaseQueue{}
	q.streamFinish = map[uint16]float64{}
	q.chunkFinish = map[*chunkPayloadData]float64{}
	q.virtualTime = 0
	q.streamSelected = false
	q.selectedStream = 0
	if q.prio != nil {
		q.levelTime = map[uint8]float64{}
	}
}

func newWeightedFairQueueingPendingQueuePolicy(weights map[uint16]uint16) *weightedFairQueueingPendingQueuePolicy {
	copiedWeights := map[uint16]uint16{}
	for streamID, weight := range weights {
		if weight != 0 {
			copiedWeights[streamID] = weight
		}
	}

	q := &weightedFairQueueingPendingQueuePolicy{
		weights: copiedWeights,
	}
	q.Reset()

	return q
}

func (q *weightedFairQueueingPendingQueuePolicy) Push(chunk StreamSchedulerChunk) {
	streamID := chunk.StreamIdentifier()
	streamQueue := q.streamQueues[streamID]
	if streamQueue == nil {
		streamQueue = newPendingBaseQueue()
		q.streamQueues[streamID] = streamQueue
	}

	q.tag(chunk.chunkPayloadData())
	streamQueue.push(chunk.chunkPayloadData())
}

// tag gives a chunk its finish tag, the last of its stream so far.
func (q *weightedFairQueueingPendingQueuePolicy) tag(chunk *chunkPayloadData) {
	streamID := chunk.streamIdentifier
	start := math.Max(q.timeOf(streamID), q.streamFinish[streamID])
	finish := start + (float64(len(chunk.userData)) / float64(q.weight(streamID)))
	q.streamFinish[streamID] = finish
	q.chunkFinish[chunk] = finish
}

func (q *weightedFairQueueingPendingQueuePolicy) Peek() StreamSchedulerChunk {
	if q.streamSelected {
		return q.streamQueues[q.selectedStream].get(0)
	}

	var (
		selectedChunk  *chunkPayloadData
		selectedStream uint16
		selectedLevel  uint8
		selectedFinish = math.Inf(1)
	)

	for streamID, streamQueue := range q.streamQueues {
		chunk := streamQueue.get(0)
		if chunk == nil {
			continue
		}
		finish := q.chunkFinish[chunk]
		level := q.level(streamID)
		if selectedChunk == nil || wfqBefore(level, finish, streamID, selectedLevel, selectedFinish, selectedStream) {
			selectedChunk = chunk
			selectedStream = streamID
			selectedLevel = level
			selectedFinish = finish
		}
	}
	if selectedChunk == nil {
		return nil
	}

	q.streamSelected = true
	q.selectedStream = selectedStream

	return selectedChunk
}

// wfqBefore: a chunk or message of stream id, level and finish tag goes
// before the one picked so far: a lower level, then an earlier finish, then
// a lower id.
func wfqBefore(level uint8, finish float64, id uint16, pickedLevel uint8, pickedFinish float64, picked uint16) bool {
	if level != pickedLevel {
		return level < pickedLevel
	}
	if finish != pickedFinish {
		return finish < pickedFinish
	}

	return id < picked
}

func (q *weightedFairQueueingPendingQueuePolicy) Pop(chunkPayload StreamSchedulerChunk) error {
	if !q.streamSelected {
		return ErrUnexpectedQState
	}

	streamQueue := q.streamQueues[q.selectedStream]
	if streamQueue == nil {
		return ErrUnexpectedQState
	}

	popped := streamQueue.pop()
	if popped != chunkPayload.chunkPayloadData() {
		return ErrUnexpectedChunkPoppedStream
	}

	finish := q.chunkFinish[chunkPayload.chunkPayloadData()]
	if q.prio != nil {
		level := q.level(q.selectedStream)
		q.levelTime[level] = math.Max(q.levelTime[level], finish)
	}
	q.virtualTime = math.Max(q.virtualTime, finish)
	delete(q.chunkFinish, chunkPayload.chunkPayloadData())
	if streamQueue.size() == 0 {
		delete(q.streamQueues, q.selectedStream)
	}

	q.streamSelected = false
	q.selectedStream = 0

	return nil
}

type pendingQueue struct {
	nBytes             int
	nChunks            int
	interleaving       bool
	newStreamScheduler InterleavingStreamSchedulerFactory
	policy             pendingQueuePolicy
	// prio is the priorities set (Association.SetStreamPriority), kept to
	// set them again on the policy interleaving brings.
	prio map[uint16]streamPriority
}

// setPriority sends stream id by prio from now on, when the policy can
// (the message policy; with I-DATA the built-in weighted fair queueing).
func (q *pendingQueue) setPriority(id uint16, prio streamPriority) {
	if prio.weight == 0 {
		prio.weight = 1
	}
	if q.prio == nil {
		q.prio = map[uint16]streamPriority{}
	}
	q.prio[id] = prio
	if p, ok := q.priorityPolicy(); ok {
		p.setPriority(id, prio)
	}
}

// forgetPriority drops stream id's priority: it was reset.
func (q *pendingQueue) forgetPriority(id uint16) {
	if q == nil {
		return
	}
	if _, ok := q.prio[id]; !ok {
		return
	}
	delete(q.prio, id)
	if p, ok := q.priorityPolicy(); ok {
		p.forgetPriority(id)
	}
}

// prioritized: some stream was given a priority, and the policy sends by it.
func (q *pendingQueue) prioritized() bool {
	_, ok := q.priorityPolicy()

	return ok && len(q.prio) > 0
}

func (q *pendingQueue) priorityPolicy() (priorityPolicy, bool) {
	if s, ok := q.policy.(*interleavingStreamSchedulerPolicy); ok {
		p, ok := s.scheduler.(priorityPolicy)

		return p, ok
	}
	p, ok := q.policy.(priorityPolicy)

	return p, ok
}

// Pending queue errors.
var (
	ErrUnexpectedChunkPoppedUnordered = errors.New("unexpected chunk popped (unordered)")
	ErrUnexpectedChunkPoppedOrdered   = errors.New("unexpected chunk popped (ordered)")
	ErrUnexpectedChunkPoppedStream    = errors.New("unexpected chunk popped (stream)")
	ErrUnexpectedQState               = errors.New("unexpected q state (should've been selected)")
	ErrPendingQueueModeChangeNonEmpty = errors.New(
		"cannot change pending queue interleaving mode while queue is not empty",
	)

	// Deprecated: use ErrUnexpectedChunkPoppedUnordered.
	ErrUnexpectedChuckPoppedUnordered = ErrUnexpectedChunkPoppedUnordered
	// Deprecated: use ErrUnexpectedChunkPoppedOrdered.
	ErrUnexpectedChuckPoppedOrdered = ErrUnexpectedChunkPoppedOrdered
)

func newPendingQueue(newStreamScheduler InterleavingStreamSchedulerFactory) *pendingQueue {
	return &pendingQueue{
		newStreamScheduler: newStreamScheduler,
		policy:             newMessagePendingQueuePolicy(),
	}
}

func (q *pendingQueue) setInterleaving(enabled bool) error {
	if q.interleaving == enabled {
		return nil
	}
	if q.nChunks != 0 {
		return ErrPendingQueueModeChangeNonEmpty
	}

	q.interleaving = enabled
	if enabled {
		if q.newStreamScheduler == nil {
			return errNilStreamScheduler
		}
		streamScheduler := q.newStreamScheduler()
		if streamScheduler == nil {
			return errNilStreamScheduler
		}
		streamScheduler.Reset()
		q.policy = &interleavingStreamSchedulerPolicy{scheduler: streamScheduler}
	} else {
		if schedulerPolicy, ok := q.policy.(*interleavingStreamSchedulerPolicy); ok {
			schedulerPolicy.scheduler.Reset()
		}
		q.policy = newMessagePendingQueuePolicy()
	}
	if p, ok := q.priorityPolicy(); ok {
		for id, prio := range q.prio {
			p.setPriority(id, prio)
		}
	}

	return nil
}

func (q *pendingQueue) push(chunk *chunkPayloadData) {
	q.policy.push(chunk)
	q.nBytes += len(chunk.userData)
	q.nChunks++
}

func (q *pendingQueue) peek() *chunkPayloadData {
	return q.policy.peek()
}

func (q *pendingQueue) pop(chunkPayload *chunkPayloadData) error {
	if err := q.policy.pop(chunkPayload); err != nil {
		return err
	}

	// guard against negative values (should never happen, but just in case).
	q.nBytes -= len(chunkPayload.userData)
	if q.nBytes < 0 {
		q.nBytes = 0
	}
	q.nChunks--

	return nil
}

func (q *pendingQueue) getNumBytes() int {
	return q.nBytes
}

func (q *pendingQueue) size() int {
	return q.nChunks
}
