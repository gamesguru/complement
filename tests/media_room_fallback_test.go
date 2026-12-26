//go:build !venator_blacklist

// Venator: does not yet implement federation

package tests

// PRIVATE / EXPERIMENTAL: these tests describe an extension which is not in the
// Matrix specification. Run them only against a homeserver which opts in to
// room-aware remote media fallback:
//
//	COMPLEMENT_ROOM_MEDIA_FALLBACK=1
//
// The behaviour under test
// ------------------------
// Today every homeserver fetches a remote mxc:// URI from the server named in
// that URI. If the origin is unreachable or refuses the request, the media is
// gone even when another server in the same room already holds a cached copy.
//
// The extension lets a server, after the origin fails, retry a small bounded
// list of servers which were in the room where the media was referenced. A
// candidate which has the bytes cached can serve them; a candidate which does
// not have them fails like the origin. A request only succeeds if some
// candidate actually holds a copy, so these tests prime a candidate's cache
// before taking the origin away.
//
// Contract asserted here:
//   - candidates are servers which were in the room containing the media
//     reference, not merely servers known to the homeserver;
//   - the reference must be to the exact mxc:// URI requested, in a room the
//     requester can see;
//   - more than one candidate may be tried (each peer is primed in turn, so a
//     fixed-order single-candidate implementation fails one subtest);
//   - the origin is tried before any room peer, even when a peer has a cached
//     copy (the origin and peer serve different bytes here);
//   - a peer which never cached the media does not make the request succeed;
//   - allow_remote=false still suppresses all remote fetching, fallback
//     included;
//   - a fallback response preserves the content type;
//   - the requester does not act as an open proxy.
//
// NOT asserted by this suite (some need a fake origin which records requests
// and can answer selectively; others need a semantic decision):
//   - which origin failure classes permit fallback (403, 404, 5xx, timeout);
//   - a peer returning 5xx or timing out before a later peer succeeds;
//   - the candidate cap (many uncached peers, cached peer beyond the limit);
//   - that allow_remote=false sends no request to the origin;
//   - candidate-side authorization (a candidate refusing a server that was
//     not in the room);
//   - historical vs current membership (peer left after, or joined after, the
//     reference), redacted/edited references, thumbnails, and the federation
//     media endpoint. These semantics are undecided and must be specified
//     before they can be tested.
//
// Implementation note: the authenticated federation media endpoint
// (/_matrix/federation/v1/media/download/{mediaId}) has no origin parameter,
// so it cannot address a peer's cached copy of a foreign mxc:// URI: the
// mediaID is interpreted in the namespace of the server being asked. A
// candidate therefore has to serve cached remote media over an API which
// carries the origin (the legacy client media path with allow_remote=true, or
// a new endpoint). These tests only assert the end-to-end result, so either
// mechanism is acceptable.

import (
	"bytes"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/textproto"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"

	"github.com/gorilla/mux"
	"github.com/matrix-org/gomatrixserverlib/spec"

	"github.com/matrix-org/complement"
	"github.com/matrix-org/complement/b"
	"github.com/matrix-org/complement/client"
	"github.com/matrix-org/complement/federation"
	"github.com/matrix-org/complement/helpers"
	"github.com/matrix-org/complement/internal/data"
)

const roomMediaFallbackEnv = "COMPLEMENT_ROOM_MEDIA_FALLBACK"

func requireRoomMediaFallback(t *testing.T) {
	t.Helper()
	if os.Getenv(roomMediaFallbackEnv) != "1" {
		t.Skipf("set %s=1 to run: room-aware remote media fallback is an extension, not spec behaviour", roomMediaFallbackEnv)
	}
}

// A candidate in the room caches the media before the origin disappears. The
// requester has never seen the bytes, so a successful download can only have
// come from the candidate.
func TestRoomMediaFallbackFromCachedRoomPeer(t *testing.T) {
	requireRoomMediaFallback(t)

	f := newRoomMediaFallbackFixture(t, 1)
	primeRoomMediaFallbackPeer(t, f.peers[0], f.mxc)

	f.deployment.StopServer(t, "hs1")
	verifyRoomMediaFallbackPeerCached(t, f.peers[0], f.mxc)

	body, status, contentType := requestRoomMediaFallbackFull(t, f.requester, f.mxc, true)
	if status < 200 || status >= 300 {
		t.Fatalf("requester got HTTP %d after the origin was stopped, want the cached copy from a room peer", status)
	}
	if !bytes.Equal(body, data.MatrixPng) {
		t.Fatalf("requester got %d bytes from the fallback peer, want the %d bytes uploaded on the origin", len(body), len(data.MatrixPng))
	}
	if contentType != "image/png" {
		t.Fatalf("fallback response Content-Type = %q, want image/png", contentType)
	}
}

// The origin is healthy and a room peer also has a cached copy. The origin and
// peer deliberately serve different bytes, so the response proves which one
// answered. Fallback must not run before the origin.
func TestRoomMediaFallbackPrefersOriginOverCachedPeer(t *testing.T) {
	requireRoomMediaFallback(t)

	deployment := complement.Deploy(t, 2)
	t.Cleanup(func() { deployment.Destroy(t) })

	requester := deployment.Register(t, "hs1", helpers.RegistrationOpts{LocalpartSuffix: "requester"})
	peer := deployment.Register(t, "hs2", helpers.RegistrationOpts{LocalpartSuffix: "peer"})

	peerPayload := data.MatrixPng
	originPayload := data.LargePng
	if bytes.Equal(peerPayload, originPayload) {
		t.Fatal("test payloads must differ")
	}

	const mediaID = "fallback-origin-media"
	origin := newRoomMediaFallbackFakeOrigin(t, deployment, func(spec.ServerName) (int, string, []byte) {
		return http.StatusOK, "image/png", peerPayload
	})
	mxc := fmt.Sprintf("mxc://%s/%s", origin.ServerName(), mediaID)

	roomID := requester.MustCreateRoom(t, map[string]interface{}{"preset": "public_chat"})
	peer.MustJoinRoom(t, roomID, roomMediaFallbackVia(t, deployment, "hs1"))
	requester.MustSyncUntil(t, client.SyncReq{}, client.SyncJoinedTo(peer.UserID, roomID))
	requester.SendEventSynced(t, roomID, b.Event{
		Type: "m.room.message",
		Content: map[string]interface{}{
			"msgtype": "m.image",
			"body":    "fallback.png",
			"url":     mxc,
		},
	})

	// Prime the peer from the healthy origin, which serves it peerPayload.
	body, _ := peer.DownloadContentAuthenticated(t, mxc)
	if !bytes.Equal(body, peerPayload) {
		t.Fatalf("peer primed %d bytes, want the %d-byte peer payload", len(body), len(peerPayload))
	}

	// Prove the peer really persisted the copy: with the origin failing, the
	// peer must still serve its cached bytes. This prevents a peer-first
	// implementation from passing by re-fetching from the origin.
	origin.setRespond(func(spec.ServerName) (int, string, []byte) {
		return http.StatusInternalServerError, "application/json", []byte(`{"errcode":"M_UNKNOWN","error":"origin unavailable"}`)
	})
	res := peer.Do(t, "GET", []string{"_matrix", "client", "v1", "media", "download", string(origin.ServerName()), mediaID})
	cached, err := io.ReadAll(res.Body)
	res.Body.Close()
	if err != nil {
		t.Fatalf("failed to read peer cache check response: %s", err)
	}
	if res.StatusCode != http.StatusOK || !bytes.Equal(cached, peerPayload) {
		t.Fatalf("peer did not serve its cached copy while the origin was failing: HTTP %d, %d bytes", res.StatusCode, len(cached))
	}

	// From here on a healthy origin serves the different originPayload. The
	// requester has never fetched this media, so peer-first would return
	// peerPayload; origin-first returns originPayload.
	origin.setRespond(func(spec.ServerName) (int, string, []byte) {
		return http.StatusOK, "image/png", originPayload
	})
	origin.resetRequests()

	body, status, contentType := requestRoomMediaFallbackFull(t, requester, mxc, true)
	if status < 200 || status >= 300 {
		t.Fatalf("requester got HTTP %d from a healthy origin", status)
	}
	if !bytes.Equal(body, originPayload) {
		t.Fatalf("requester got %d bytes, want the origin's %d-byte payload (peer-first returned the peer's copy)", len(body), len(originPayload))
	}
	if contentType != "image/png" {
		t.Fatalf("response Content-Type = %q, want image/png", contentType)
	}
	if origin.totalRequests() == 0 {
		t.Fatalf("requester never queried the healthy origin; fallback ran first")
	}
}

// No peer has the media, so the request must fail exactly as it would if there
// were no fallback at all. It must not be invented from room history.
func TestRoomMediaFallbackFailsWithoutCachedPeer(t *testing.T) {
	requireRoomMediaFallback(t)

	f := newRoomMediaFallbackFixture(t, 1)

	f.deployment.StopServer(t, "hs1")

	body, status := requestRoomMediaFallback(t, f.requester, f.mxc, true)
	if status >= 200 && status < 300 {
		t.Fatalf("requester got HTTP %d even though no room peer had cached the media (body: %d bytes)", status, len(body))
	}
}

// Exactly one of two room peers holds a copy. Each peer takes a turn as the
// holder, so an implementation which tries a single candidate in any fixed
// order fails one subtest. No ordering of candidates is asserted.
func TestRoomMediaFallbackTriesMultipleRoomPeers(t *testing.T) {
	requireRoomMediaFallback(t)

	for holder := 0; holder < 2; holder++ {
		t.Run(fmt.Sprintf("peer%dHoldsCopy", holder), func(t *testing.T) {
			f := newRoomMediaFallbackFixture(t, 2)
			primeRoomMediaFallbackPeer(t, f.peers[holder], f.mxc)

			f.deployment.StopServer(t, "hs1")
			verifyRoomMediaFallbackPeerCached(t, f.peers[holder], f.mxc)

			body, status := requestRoomMediaFallback(t, f.requester, f.mxc, true)
			if status < 200 || status >= 300 {
				t.Fatalf("requester got HTTP %d after the origin was stopped, want the copy held by peer %d", status, holder)
			}
			if !bytes.Equal(body, data.MatrixPng) {
				t.Fatalf("requester got %d bytes, want the %d bytes uploaded on the origin", len(body), len(data.MatrixPng))
			}
		})
	}
}

// A server which has the bytes but was not in the room containing the media
// reference is not a candidate. The two servers share an unrelated room so the
// requester does know the peer exists; only room scoping should exclude it.
func TestRoomMediaFallbackIgnoresPeerOutsideRoom(t *testing.T) {
	requireRoomMediaFallback(t)

	deployment := complement.Deploy(t, 3)
	t.Cleanup(func() { deployment.Destroy(t) })

	alice := deployment.Register(t, "hs1", helpers.RegistrationOpts{LocalpartSuffix: "origin"})
	bob := deployment.Register(t, "hs2", helpers.RegistrationOpts{LocalpartSuffix: "cached-peer"})
	charlie := deployment.Register(t, "hs3", helpers.RegistrationOpts{LocalpartSuffix: "requester"})

	mediaRoomID := alice.MustCreateRoom(t, map[string]interface{}{"preset": "public_chat"})
	charlie.MustJoinRoom(t, mediaRoomID, roomMediaFallbackVia(t, deployment, "hs1"))
	charlie.MustSyncUntil(t, client.SyncReq{}, client.SyncJoinedTo(charlie.UserID, mediaRoomID))

	mxc := alice.UploadContent(t, data.MatrixPng, "fallback.png", "image/png")
	eventID := alice.SendEventSynced(t, mediaRoomID, b.Event{
		Type: "m.room.message",
		Content: map[string]interface{}{
			"msgtype": "m.image",
			"body":    "fallback.png",
			"url":     mxc,
		},
	})
	charlie.MustSyncUntil(t, client.SyncReq{}, client.SyncTimelineHasEventID(mediaRoomID, eventID))

	// Give hs3 a reason to know hs2 without putting hs2 in mediaRoom.
	sideRoomID := bob.MustCreateRoom(t, map[string]interface{}{"preset": "public_chat"})
	charlie.MustJoinRoom(t, sideRoomID, roomMediaFallbackVia(t, deployment, "hs2"))
	charlie.MustSyncUntil(t, client.SyncReq{}, client.SyncJoinedTo(bob.UserID, sideRoomID))

	// hs2 caches the bytes directly. It is allowed to do this even though it is
	// not in the room; the point is that room scoping, not knowledge, excludes it.
	primeRoomMediaFallbackPeer(t, bob, mxc)

	deployment.StopServer(t, "hs1")

	body, status := requestRoomMediaFallback(t, charlie, mxc, true)
	if status >= 200 && status < 300 {
		t.Fatalf("requester got HTTP %d from a peer outside the media's room (body: %d bytes); fallback must be room-scoped", status, len(body))
	}
}

// allow_remote=false must suppress the fallback just as it suppresses a direct
// origin fetch, even when a cached room peer is available.
func TestRoomMediaFallbackHonoursAllowRemote(t *testing.T) {
	requireRoomMediaFallback(t)

	f := newRoomMediaFallbackFixture(t, 1)
	primeRoomMediaFallbackPeer(t, f.peers[0], f.mxc)

	f.deployment.StopServer(t, "hs1")

	body, status := requestRoomMediaFallback(t, f.requester, f.mxc, false)
	if status >= 200 && status < 300 {
		t.Fatalf("requester got HTTP %d with allow_remote=false (body: %d bytes); fallback must obey the client's no-remote request", status, len(body))
	}
}

// An mxc:// URI which the requester has never seen referenced in a room must
// not be recoverable from unrelated shared rooms. This is the anti-open-proxy
// check: shared room history is not permission to fetch arbitrary media.
func TestRoomMediaFallbackRequiresRoomReference(t *testing.T) {
	requireRoomMediaFallback(t)

	deployment := complement.Deploy(t, 3)
	t.Cleanup(func() { deployment.Destroy(t) })

	alice := deployment.Register(t, "hs1", helpers.RegistrationOpts{LocalpartSuffix: "origin"})
	bob := deployment.Register(t, "hs2", helpers.RegistrationOpts{LocalpartSuffix: "cached-peer"})
	charlie := deployment.Register(t, "hs3", helpers.RegistrationOpts{LocalpartSuffix: "requester"})

	// hs3 knows both hs1 and hs2 through unrelated rooms...
	roomWithOrigin := alice.MustCreateRoom(t, map[string]interface{}{"preset": "public_chat"})
	charlie.MustJoinRoom(t, roomWithOrigin, roomMediaFallbackVia(t, deployment, "hs1"))
	charlie.MustSyncUntil(t, client.SyncReq{}, client.SyncJoinedTo(charlie.UserID, roomWithOrigin))

	roomWithPeer := bob.MustCreateRoom(t, map[string]interface{}{"preset": "public_chat"})
	charlie.MustJoinRoom(t, roomWithPeer, roomMediaFallbackVia(t, deployment, "hs2"))
	charlie.MustSyncUntil(t, client.SyncReq{}, client.SyncJoinedTo(bob.UserID, roomWithPeer))

	// ...but the media is never sent into any of them.
	mxc := alice.UploadContent(t, data.MatrixPng, "never-referenced.png", "image/png")
	primeRoomMediaFallbackPeer(t, bob, mxc)

	deployment.StopServer(t, "hs1")

	body, status := requestRoomMediaFallback(t, charlie, mxc, true)
	if status >= 200 && status < 300 {
		t.Fatalf("requester got HTTP %d for an mxc URI never referenced in a visible room (body: %d bytes); fallback must not act as an open media proxy", status, len(body))
	}
}

// The media is referenced only in a private room the requester is not in,
// although its server is joined to other rooms with both the origin and the
// cached peer. Knowing the servers is not permission to use that reference.
func TestRoomMediaFallbackIgnoresReferenceInInvisibleRoom(t *testing.T) {
	requireRoomMediaFallback(t)

	deployment := complement.Deploy(t, 3)
	t.Cleanup(func() { deployment.Destroy(t) })

	alice := deployment.Register(t, "hs1", helpers.RegistrationOpts{LocalpartSuffix: "origin"})
	bob := deployment.Register(t, "hs2", helpers.RegistrationOpts{LocalpartSuffix: "cached-peer"})
	charlie := deployment.Register(t, "hs3", helpers.RegistrationOpts{LocalpartSuffix: "requester"})

	privateRoomID := alice.MustCreateRoom(t, map[string]interface{}{"preset": "private_chat", "invite": []string{bob.UserID}})
	bob.MustJoinRoom(t, privateRoomID, roomMediaFallbackVia(t, deployment, "hs1"))
	bob.MustSyncUntil(t, client.SyncReq{}, client.SyncJoinedTo(bob.UserID, privateRoomID))

	mxc := alice.UploadContent(t, data.MatrixPng, "private.png", "image/png")
	eventID := alice.SendEventSynced(t, privateRoomID, b.Event{
		Type:    "m.room.message",
		Content: map[string]interface{}{"msgtype": "m.image", "body": "private.png", "url": mxc},
	})
	bob.MustSyncUntil(t, client.SyncReq{}, client.SyncTimelineHasEventID(privateRoomID, eventID))

	roomWithOrigin := alice.MustCreateRoom(t, map[string]interface{}{"preset": "public_chat"})
	charlie.MustJoinRoom(t, roomWithOrigin, roomMediaFallbackVia(t, deployment, "hs1"))
	charlie.MustSyncUntil(t, client.SyncReq{}, client.SyncJoinedTo(charlie.UserID, roomWithOrigin))
	roomWithPeer := bob.MustCreateRoom(t, map[string]interface{}{"preset": "public_chat"})
	charlie.MustJoinRoom(t, roomWithPeer, roomMediaFallbackVia(t, deployment, "hs2"))
	charlie.MustSyncUntil(t, client.SyncReq{}, client.SyncJoinedTo(bob.UserID, roomWithPeer))

	primeRoomMediaFallbackPeer(t, bob, mxc)
	deployment.StopServer(t, "hs1")
	verifyRoomMediaFallbackPeerCached(t, bob, mxc)

	body, status := requestRoomMediaFallback(t, charlie, mxc, true)
	if status >= 200 && status < 300 {
		t.Fatalf("requester got HTTP %d for media referenced only in a room it cannot see (body: %d bytes)", status, len(body))
	}
}

// A shared room references media A. The requester asks for media B, which was
// never referenced anywhere. Authorising by "this room has some media" rather
// than by the exact URI would let B through.
func TestRoomMediaFallbackRequiresExactMediaReference(t *testing.T) {
	requireRoomMediaFallback(t)

	f := newRoomMediaFallbackFixture(t, 1)

	other := f.origin.UploadContent(t, data.MatrixPng, "unreferenced.png", "image/png")
	if other == f.mxc {
		t.Fatalf("expected a distinct mxc URI for the unreferenced upload")
	}
	primeRoomMediaFallbackPeer(t, f.peers[0], other)

	f.deployment.StopServer(t, "hs1")
	verifyRoomMediaFallbackPeerCached(t, f.peers[0], other)

	body, status := requestRoomMediaFallback(t, f.requester, other, true)
	if status >= 200 && status < 300 {
		t.Fatalf("requester got HTTP %d for an unreferenced mxc URI in a room which references other media (body: %d bytes)", status, len(body))
	}
}

// roomMediaFallbackFixture is a room with an origin (hs1), a requester (hs2)
// and one or more candidate peers (hs3, hs4, ...), all joined, with an image
// event referring to media uploaded on the origin.
type roomMediaFallbackFixture struct {
	deployment complement.Deployment
	origin     *client.CSAPI
	requester  *client.CSAPI
	peers      []*client.CSAPI
	roomID     string
	mxc        string
}

func newRoomMediaFallbackFixture(t *testing.T, numPeers int) *roomMediaFallbackFixture {
	t.Helper()

	deployment := complement.Deploy(t, 2+numPeers)
	t.Cleanup(func() { deployment.Destroy(t) })

	origin := deployment.Register(t, "hs1", helpers.RegistrationOpts{LocalpartSuffix: "origin"})
	requester := deployment.Register(t, "hs2", helpers.RegistrationOpts{LocalpartSuffix: "requester"})
	peers := make([]*client.CSAPI, numPeers)
	for i := range peers {
		peers[i] = deployment.Register(t, fmt.Sprintf("hs%d", i+3), helpers.RegistrationOpts{
			LocalpartSuffix: fmt.Sprintf("peer%d", i),
		})
	}

	roomID := origin.MustCreateRoom(t, map[string]interface{}{"preset": "public_chat"})
	for _, peer := range peers {
		peer.MustJoinRoom(t, roomID, roomMediaFallbackVia(t, deployment, "hs1"))
	}
	requester.MustJoinRoom(t, roomID, roomMediaFallbackVia(t, deployment, "hs1"))

	// The requester's server must know every peer is joined before the origin
	// goes away, otherwise the candidate set is empty for reasons unrelated to
	// the behaviour under test.
	requester.MustSyncUntil(t, client.SyncReq{}, client.SyncJoinedTo(requester.UserID, roomID))
	for _, peer := range peers {
		requester.MustSyncUntil(t, client.SyncReq{}, client.SyncJoinedTo(peer.UserID, roomID))
	}

	mxc := origin.UploadContent(t, data.MatrixPng, "fallback.png", "image/png")
	eventID := origin.SendEventSynced(t, roomID, b.Event{
		Type: "m.room.message",
		Content: map[string]interface{}{
			"msgtype": "m.image",
			"body":    "fallback.png",
			"url":     mxc,
		},
	})
	// The media reference must be visible to the requester locally, not just
	// in the room's remote history, so that a server which indexes references
	// from its own event store can find it.
	requester.MustSyncUntil(t, client.SyncReq{}, client.SyncTimelineHasEventID(roomID, eventID))

	return &roomMediaFallbackFixture{
		deployment: deployment,
		origin:     origin,
		requester:  requester,
		peers:      peers,
		roomID:     roomID,
		mxc:        mxc,
	}
}

// primeRoomMediaFallbackPeer makes peer fetch and cache the media while the
// origin is still reachable.
func primeRoomMediaFallbackPeer(t *testing.T, peer *client.CSAPI, mxc string) {
	t.Helper()
	body, _ := peer.DownloadContentAuthenticated(t, mxc)
	if !bytes.Equal(body, data.MatrixPng) {
		t.Fatalf("peer could not prime its cache: got %d bytes, want %d", len(body), len(data.MatrixPng))
	}
}

// verifyRoomMediaFallbackPeerCached confirms, after the origin is gone, that
// the peer really persisted the bytes, so a later failure is not a priming
// artefact.
func verifyRoomMediaFallbackPeerCached(t *testing.T, peer *client.CSAPI, mxc string) {
	t.Helper()
	body, _ := peer.DownloadContentAuthenticated(t, mxc)
	if !bytes.Equal(body, data.MatrixPng) {
		t.Fatalf("peer did not retain its cache after the origin stopped: got %d bytes, want %d", len(body), len(data.MatrixPng))
	}
}

// requestRoomMediaFallback asks the requester's server for the media over the
// authenticated client media endpoint. allowRemote maps to the allow_remote
// query parameter. Returns the response body and HTTP status.
func requestRoomMediaFallback(t *testing.T, requester *client.CSAPI, mxc string, allowRemote bool) ([]byte, int) {
	t.Helper()
	body, status, _ := requestRoomMediaFallbackFull(t, requester, mxc, allowRemote)
	return body, status
}

// requestRoomMediaFallbackFull is requestRoomMediaFallback plus Content-Type.
func requestRoomMediaFallbackFull(t *testing.T, requester *client.CSAPI, mxc string, allowRemote bool) ([]byte, int, string) {
	t.Helper()

	origin, mediaID := client.SplitMxc(mxc)
	query := url.Values{}
	query.Set("timeout_ms", "5000")
	if !allowRemote {
		query.Set("allow_remote", "false")
	}

	res := requester.Do(
		t, "GET",
		[]string{"_matrix", "client", "v1", "media", "download", origin, mediaID},
		client.WithQueries(query),
	)
	defer res.Body.Close()

	body, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatalf("failed to read media download response: %s", err)
	}
	return body, res.StatusCode, res.Header.Get("Content-Type")
}

// fakeRoomMediaOrigin is a fake federation server which serves one media ID
// and records how it was asked. It is not joined to a room: it only acts as
// the server named in an mxc:// URI.
type fakeRoomMediaOrigin struct {
	*federation.Server

	mu       sync.Mutex
	requests int

	respond func(requesting spec.ServerName) (status int, contentType string, body []byte)
}

func newRoomMediaFallbackFakeOrigin(
	t *testing.T,
	deployment complement.Deployment,
	respond func(spec.ServerName) (int, string, []byte),
) *fakeRoomMediaOrigin {
	t.Helper()

	s := &fakeRoomMediaOrigin{respond: respond}
	s.Server = federation.NewServer(t, deployment,
		federation.HandleKeyRequests(),
		federation.HandlePartialStateMakeSendJoinRequests(),
		federation.HandleEventRequests(),
		federation.HandleTransactionRequests(nil, nil),
	)
	// Unknown paths are probes from the homeserver, not failures of the
	// behaviour under test.
	s.UnexpectedRequestsAreErrors = false

	serve := func(w http.ResponseWriter, origin spec.ServerName, multipartResponse bool) {
		s.mu.Lock()
		s.requests++
		respond := s.respond
		s.mu.Unlock()

		status, contentType, body := respond(origin)
		disposition := `inline; filename="fallback.png"`

		if status < 200 || status >= 300 {
			if contentType != "" {
				w.Header().Set("Content-Type", contentType)
			}
			w.WriteHeader(status)
			return
		}

		if multipartResponse {
			// Dendrite's authenticated federation media client expects a
			// multipart/mixed response: a JSON part then the media part.
			mw := multipart.NewWriter(w)
			w.Header().Set("Content-Type", "multipart/mixed; boundary="+mw.Boundary())
			w.WriteHeader(status)
			jsonPart, err := mw.CreatePart(textproto.MIMEHeader{"Content-Type": {"application/json"}})
			if err == nil {
				_, _ = jsonPart.Write([]byte("{}"))
				mediaPart, err := mw.CreatePart(textproto.MIMEHeader{
					"Content-Type":        {contentType},
					"Content-Disposition": {disposition},
				})
				if err == nil {
					_, _ = mediaPart.Write(body)
				}
			}
			_ = mw.Close()
			return
		}

		if contentType != "" {
			w.Header().Set("Content-Type", contentType)
		}
		w.Header().Set("Content-Disposition", disposition)
		w.WriteHeader(status)
		_, _ = w.Write(body)
	}

	s.Mux().HandleFunc("/_matrix/federation/v1/media/download/{mediaID}", func(w http.ResponseWriter, r *http.Request) {
		serve(w, federationRequestOrigin(r), true)
	})
	for _, prefix := range []string{
		"/_matrix/media/r0/download/",
		"/_matrix/media/v1/download/",
		"/_matrix/media/v3/download/",
		"/_matrix/client/v1/media/download/",
		"/_matrix/client/v3/media/download/",
	} {
		s.Mux().HandleFunc(prefix+"{origin}/{mediaID}", func(w http.ResponseWriter, r *http.Request) {
			serve(w, spec.ServerName(mux.Vars(r)["origin"]), false)
		})
	}

	cancel := s.Listen()
	t.Cleanup(cancel)
	return s
}

func (s *fakeRoomMediaOrigin) totalRequests() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.requests
}

func (s *fakeRoomMediaOrigin) resetRequests() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.requests = 0
}

// setRespond changes what the origin serves for subsequent requests.
func (s *fakeRoomMediaOrigin) setRespond(respond func(spec.ServerName) (int, string, []byte)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.respond = respond
}

// federationRequestOrigin extracts the origin from the X-Matrix Authorization
// header of a signed federation request.
func federationRequestOrigin(req *http.Request) spec.ServerName {
	const marker = `origin="`
	auth := req.Header.Get("Authorization")
	start := strings.Index(auth, marker)
	if start < 0 {
		return ""
	}
	start += len(marker)
	end := strings.IndexByte(auth[start:], '"')
	if end < 0 {
		return ""
	}
	return spec.ServerName(auth[start : start+end])
}

// roomMediaFallbackVia names the server hosting a room, which a joiner needs
// because a homeserver cannot join a remote room by ID alone.
func roomMediaFallbackVia(t *testing.T, deployment complement.Deployment, hs string) []spec.ServerName {
	t.Helper()
	return []spec.ServerName{deployment.GetFullyQualifiedHomeserverName(t, hs)}
}
