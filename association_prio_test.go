// SPDX-FileCopyrightText: 2026 The Pion community <https://pion.ly>
// SPDX-License-Identifier: MIT

//go:build !js

package sctp

import (
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// replyFirst checks that a reply on stream 0 goes before the download's
// chunks queued on stream 5, and empties the association's queue.
func replyFirst(t *testing.T, assoc *Association) {
	t.Helper()
	pushMsg(assoc.pendingQueue, 5, 0, 12, 100)
	pushMsg(assoc.pendingQueue, 0, 0, 12, 1200)
	assert.Equal(t, uint16(0), drain(t, assoc.pendingQueue, assoc.useInterleaving)[0], "the reply did not go first")
}

// newPrioTestAssociation is an association on no connection, whose timer
// loop ends with the test.
func newPrioTestAssociation(t *testing.T) *Association {
	t.Helper()
	assoc := createTestAssociation(t, Config{})
	t.Cleanup(func() {
		assoc.closeWriteLoopOnce.Do(func() { close(assoc.closeWriteLoopCh) })
		assoc.closeAllTimers()
	})

	return assoc
}

// Priorities set before the handshake is done hold after it, with I-DATA
// negotiated or not.
func TestSetStreamPriorityBeforeEstablished(t *testing.T) {
	for _, interleaved := range []bool{false, true} {
		assoc := newPrioTestAssociation(t)
		assoc.handshakeCompletedCh = make(chan error, 1)
		assoc.localInterleaving, assoc.peerInterleaving = interleaved, interleaved
		assoc.peerIForwardTSN = interleaved
		assoc.setState(cookieEchoed)
		assoc.SetStreamPriority(0, 0, 1)

		assoc.handleCookieAck()

		require.Equal(t, established, assoc.getState())
		require.Equal(t, interleaved, assoc.useInterleaving)
		replyFirst(t, assoc)
	}
}

// A stream the peer reset takes its priority with it: the id may be given
// to a new stream.
func TestSetStreamPriorityForgottenOnReset(t *testing.T) {
	assoc := newPrioTestAssociation(t)
	assoc.payloadQueue.init(0)
	require.NotNil(t, assoc.createStream(0, false))
	assoc.SetStreamPriority(0, 0, 1)
	assoc.SetStreamPriority(5, 0, 1)

	request := &paramOutgoingResetRequest{reconfigRequestSequenceNumber: 1, streamIdentifiers: []uint16{0}}
	assoc.lock.Lock()
	assoc.resetStreamsIfAny(request)
	assoc.lock.Unlock()
	require.NotContains(t, assoc.streams, uint16(0))

	// Stream 0 is at the default level now, after 5.
	pushMsg(assoc.pendingQueue, 0, 0, 1, 100)
	pushMsg(assoc.pendingQueue, 5, 0, 12, 1200)
	assert.Equal(t, []uint16{5, 0}, drain(t, assoc.pendingQueue, false))
}

// With priorities, what goes at once is limited: the first message queued
// after it waits for no more than that.
func TestSetStreamPriorityBurst(t *testing.T) {
	const size = 1000
	for _, prioritized := range []bool{false, true} {
		assoc := newPrioTestAssociation(t)
		assoc.lock.Lock()
		assoc.setCWND(1 << 20)
		assoc.setRWND(1 << 20)
		assoc.lock.Unlock()
		if prioritized {
			assoc.SetStreamPriority(0, 0, 1)
		}
		assoc.lock.Lock()
		pushMsg(assoc.pendingQueue, 5, 0, 100, size)
		chunks, _ := assoc.popPendingDataChunksToSend(nil, nil)
		assoc.lock.Unlock()
		if !prioritized {
			assert.Len(t, chunks, 100)

			continue
		}
		// Up to the chunk that reaches the limit, and the write loop is
		// woken for the rest.
		assert.GreaterOrEqual(t, len(chunks)*size, scheduledBurst)
		assert.Less(t, len(chunks)*size, scheduledBurst+size)
		assert.Len(t, assoc.awakeWriteLoopCh, 1)
	}
}

// The peer restarts: the streams still open keep their priorities, those
// closed do not.
func TestSetStreamPriorityPeerRestart(t *testing.T) {
	for _, interleaved := range []bool{false, true} {
		persistent, peer, err := association(t, pipeDump, WithEnableInterleaving(interleaved))
		require.NoError(t, err)
		t.Cleanup(func() { _ = persistent.Close() })

		for _, id := range []uint16{0, 7} {
			_, err = persistent.OpenStream(id, PayloadTypeWebRTCBinary)
			require.NoError(t, err)
			persistent.SetStreamPriority(id, 0, 1)
		}
		persistent.lock.Lock()
		closing := persistent.streams[7]
		persistent.lock.Unlock()
		closing.lock.Lock()
		closing.state = StreamStateClosing
		closing.lock.Unlock()

		local, ok := peer.netConn.LocalAddr().(*net.UDPAddr)
		require.True(t, ok)
		remote, ok := peer.netConn.RemoteAddr().(*net.UDPAddr)
		require.True(t, ok)
		require.NoError(t, peer.Close())
		conn, err := net.DialUDP("udp4", local, remote)
		require.NoError(t, err)
		require.NoError(t, conn.SetReadDeadline(time.Now().Add(5*time.Second)))
		restarted, err := ClientWithOptions(WithNetConn(conn), WithEnableInterleaving(interleaved))
		require.NoError(t, err)
		t.Cleanup(func() { _ = restarted.Close() })

		persistent.lock.Lock()
		assert.Equal(t, uint64(1), persistent.restartGeneration)
		assert.Equal(t, map[uint16]streamPriority{0: {level: 0, weight: 1}}, persistent.pendingQueue.prio)
		replyFirst(t, persistent)
		persistent.lock.Unlock()
	}
}
