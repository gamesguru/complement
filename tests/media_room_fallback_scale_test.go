//go:build !venator_blacklist

// Venator: does not yet implement federation

package tests

// PRIVATE / EXPERIMENTAL: scale and slow-origin cases for room-aware remote
// media fallback (see media_room_fallback_test.go for the contract).
//
// These are separate from the contract suite because the contract suite only
// uses a tiny room, a healthy request rate, and an origin which refuses
// connections at once. Real servers see old media deep in busy rooms, origins
// which hang rather than refuse, and a client opening a room which fires many
// media requests together. They are slow, so they need their own switch:
//
//	COMPLEMENT_ROOM_MEDIA_FALLBACK=1 COMPLEMENT_ROOM_MEDIA_FALLBACK_SCALE=1
//
// What is asserted:
//   - a reference buried under many newer events is still found;
//   - an origin which hangs does not stop a cached room peer being used;
//   - many simultaneous fallback requests in one room all succeed.
//
// Each test bounds the time a request may take, because a fallback which
// answers only after the client has given up is a failure.

import (
	"bytes"
	"fmt"
	"net/http"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/matrix-org/gomatrixserverlib/spec"

	"github.com/matrix-org/complement"
	"github.com/matrix-org/complement/b"
	"github.com/matrix-org/complement/client"
	"github.com/matrix-org/complement/helpers"
	"github.com/matrix-org/complement/internal/data"
)

const roomMediaFallbackScaleEnv = "COMPLEMENT_ROOM_MEDIA_FALLBACK_SCALE"

const (
	// Events sent after the media reference, so that it is not the newest.
	roomMediaFallbackFillerEvents = 2000
	// Distinct media downloaded at once, as a client opening a room would.
	roomMediaFallbackBurstSize = 10
	// A fallback slower than this is no use to a client.
	roomMediaFallbackDeadline = 30 * time.Second
)

func requireRoomMediaFallbackScale(t *testing.T) {
	t.Helper()
	requireRoomMediaFallback(t)
	if os.Getenv(roomMediaFallbackScaleEnv) != "1" {
		t.Skipf("set %s=1 to run: these tests send thousands of events", roomMediaFallbackScaleEnv)
	}
}

// sendRoomMediaFallbackFiller sends count text events and waits until the
// requester's server has them, so the reference is genuinely deep in the
// requester's local history.
func sendRoomMediaFallbackFiller(t *testing.T, sender, requester *client.CSAPI, roomID string, count int) {
	t.Helper()
	var last string
	for i := 0; i < count; i++ {
		last = sender.Unsafe_SendEventUnsynced(t, roomID, b.Event{
			Type:    "m.room.message",
			Content: map[string]interface{}{"msgtype": "m.text", "body": fmt.Sprintf("filler %d", i)},
		})
	}
	requester.MustSyncUntil(t, client.SyncReq{}, client.SyncTimelineHasEventID(roomID, last))
}

// The media reference is followed by many newer events. A lookup which only
// inspects recent history, or which cannot scan that much in time, fails.
func TestRoomMediaFallbackFindsDeepReference(t *testing.T) {
	requireRoomMediaFallbackScale(t)

	f := newRoomMediaFallbackFixture(t, 1)
	primeRoomMediaFallbackPeer(t, f.peers[0], f.mxc)
	sendRoomMediaFallbackFiller(t, f.origin, f.requester, f.roomID, roomMediaFallbackFillerEvents)

	f.deployment.StopServer(t, "hs1")
	verifyRoomMediaFallbackPeerCached(t, f.peers[0], f.mxc)

	start := time.Now()
	body, status := requestRoomMediaFallback(t, f.requester, f.mxc, true)
	elapsed := time.Since(start)
	if status < 200 || status >= 300 {
		t.Fatalf("requester got HTTP %d after %s for media under %d newer events, want the cached copy from a room peer", status, elapsed, roomMediaFallbackFillerEvents)
	}
	if !bytes.Equal(body, data.MatrixPng) {
		t.Fatalf("requester got %d bytes, want the %d bytes uploaded on the origin", len(body), len(data.MatrixPng))
	}
	if elapsed > roomMediaFallbackDeadline {
		t.Fatalf("fallback took %s, longer than the %s a client will wait", elapsed, roomMediaFallbackDeadline)
	}
}

// The origin accepts the connection and then never answers. A refused
// connection fails at once, so this is a different failure from the one the
// contract suite uses: the requester spends its whole origin timeout first,
// and must still have time to reach a cached peer afterwards.
func TestRoomMediaFallbackWhenOriginHangs(t *testing.T) {
	requireRoomMediaFallbackScale(t)

	deployment := complement.Deploy(t, 2)
	t.Cleanup(func() { deployment.Destroy(t) })

	requester := deployment.Register(t, "hs1", helpers.RegistrationOpts{LocalpartSuffix: "requester"})
	peer := deployment.Register(t, "hs2", helpers.RegistrationOpts{LocalpartSuffix: "peer"})

	origin := newRoomMediaFallbackFakeOrigin(t, deployment, func(spec.ServerName) (int, string, []byte) {
		return http.StatusOK, "image/png", data.MatrixPng
	})
	const mediaID = "fallback-hanging-origin"
	mxc := fmt.Sprintf("mxc://%s/%s", origin.ServerName(), mediaID)

	roomID := requester.MustCreateRoom(t, map[string]interface{}{"preset": "public_chat"})
	peer.MustJoinRoom(t, roomID, roomMediaFallbackVia(t, deployment, "hs1"))
	requester.MustSyncUntil(t, client.SyncReq{}, client.SyncJoinedTo(peer.UserID, roomID))
	eventID := requester.SendEventSynced(t, roomID, b.Event{
		Type:    "m.room.message",
		Content: map[string]interface{}{"msgtype": "m.image", "body": "fallback.png", "url": mxc},
	})
	peer.MustSyncUntil(t, client.SyncReq{}, client.SyncTimelineHasEventID(roomID, eventID))

	primeRoomMediaFallbackPeer(t, peer, mxc)

	// From now on the origin holds each request far longer than any server
	// timeout, so the requester must give up on it and fall back.
	origin.setRespond(func(spec.ServerName) (int, string, []byte) {
		time.Sleep(2 * time.Minute)
		return http.StatusOK, "image/png", data.MatrixPng
	})

	start := time.Now()
	body, status := requestRoomMediaFallback(t, requester, mxc, true)
	elapsed := time.Since(start)
	if status < 200 || status >= 300 {
		t.Fatalf("requester got HTTP %d after %s with a hanging origin, want the cached copy from the room peer", status, elapsed)
	}
	if !bytes.Equal(body, data.MatrixPng) {
		t.Fatalf("requester got %d bytes, want the %d bytes the peer cached", len(body), len(data.MatrixPng))
	}
	if elapsed > roomMediaFallbackDeadline {
		t.Fatalf("fallback took %s, longer than the %s a client will wait", elapsed, roomMediaFallbackDeadline)
	}
}

// A client opening a room asks for many media at once. Every request needs the
// reference lookup in the same room, so this fails if those lookups starve one
// another or exceed their time limit together.
func TestRoomMediaFallbackManySimultaneousRequests(t *testing.T) {
	requireRoomMediaFallbackScale(t)

	f := newRoomMediaFallbackFixture(t, 1)

	mxcs := []string{f.mxc}
	for i := 1; i < roomMediaFallbackBurstSize; i++ {
		mxc := f.origin.UploadContent(t, data.MatrixPng, fmt.Sprintf("burst-%d.png", i), "image/png")
		f.origin.SendEventSynced(t, f.roomID, b.Event{
			Type:    "m.room.message",
			Content: map[string]interface{}{"msgtype": "m.image", "body": "burst.png", "url": mxc},
		})
		mxcs = append(mxcs, mxc)
	}
	for _, mxc := range mxcs {
		primeRoomMediaFallbackPeer(t, f.peers[0], mxc)
	}
	sendRoomMediaFallbackFiller(t, f.origin, f.requester, f.roomID, roomMediaFallbackFillerEvents)

	f.deployment.StopServer(t, "hs1")

	type result struct {
		mxc    string
		status int
		body   []byte
	}
	results := make([]result, len(mxcs))
	var wg sync.WaitGroup
	start := time.Now()
	for i, mxc := range mxcs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			body, status := requestRoomMediaFallback(t, f.requester, mxc, true)
			results[i] = result{mxc: mxc, status: status, body: body}
		}()
	}
	wg.Wait()
	elapsed := time.Since(start)

	for _, r := range results {
		if r.status < 200 || r.status >= 300 {
			t.Errorf("simultaneous request for %s got HTTP %d, want the cached copy from a room peer", r.mxc, r.status)
			continue
		}
		if !bytes.Equal(r.body, data.MatrixPng) {
			t.Errorf("simultaneous request for %s got %d bytes, want %d", r.mxc, len(r.body), len(data.MatrixPng))
		}
	}
	if elapsed > roomMediaFallbackDeadline {
		t.Errorf("%d simultaneous fallbacks took %s, longer than the %s a client will wait", len(mxcs), elapsed, roomMediaFallbackDeadline)
	}
}
