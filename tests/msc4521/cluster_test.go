//go:build !dendrite_blacklist && !venator_blacklist

package msc4521

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/Wombat-Foundation/gomatrixcrypto/reconcile"
	"github.com/matrix-org/gomatrixserverlib/spec"
	"github.com/tidwall/gjson"

	"github.com/matrix-org/complement"
	"github.com/matrix-org/complement/b"
	"github.com/matrix-org/complement/client"
	"github.com/matrix-org/complement/federation"
	"github.com/matrix-org/complement/federation/linkproxy"
	"github.com/matrix-org/complement/helpers"
	"github.com/matrix-org/complement/must"
)

// cluster is n homeservers in one room, all federation between them routed
// through a link proxy, with a prober for reading digests.
type cluster struct {
	n          int
	deployment complement.Deployment
	prober     *federation.Server
	proxy      *linkproxy.Proxy
	users      []*client.CSAPI
	roomID     string
	// known is every event ID the test itself created or saw at setup, so the
	// expected digest never depends on how far federation has got.
	known []string
}

func newCluster(t *testing.T, n int) *cluster {
	t.Helper()
	deployment := complement.Deploy(t, n)
	t.Cleanup(func() { deployment.Destroy(t) })
	// The prober asks for digests as a room member: a homeserver rightly refuses
	// them to a server that is not in the room.
	prober := federation.NewServer(t, deployment,
		federation.HandleKeyRequests(),
		federation.HandleMissingEventsRequests(),
		federation.HandleMakeSendJoinRequests(),
		federation.HandleTransactionRequests(nil, nil),
	)
	declineReconciliation(prober)
	declineEventRelationships(prober)
	t.Cleanup(prober.Listen())
	names := make([]string, n)
	for i := range names {
		names[i] = hsName(i)
	}
	proxy := linkproxy.New(t, deployment, names...)
	t.Cleanup(proxy.Close)

	c := &cluster{n: n, deployment: deployment, prober: prober, proxy: proxy, users: make([]*client.CSAPI, n)}
	for i := range c.users {
		c.users[i] = deployment.Register(t, hsName(i), helpers.RegistrationOpts{})
	}
	c.roomID = c.users[0].MustCreateRoom(t, map[string]interface{}{"preset": "public_chat"})
	hs1 := deployment.GetFullyQualifiedHomeserverName(t, "hs1")
	for i := 1; i < n; i++ {
		c.users[i].MustJoinRoom(t, c.roomID, []spec.ServerName{hs1})
	}
	prober.MustJoinRoom(t, deployment, hs1, c.roomID, prober.UserID("prober"))
	// hs1's roomserver stores the prober's join before its sync API serves it,
	// so reading /messages here can miss that event. The digest reads the
	// roomserver set directly, which would then be one event larger than the
	// baseline forever. Wait until hs1's /sync shows the prober in the room.
	c.users[0].MustSyncUntil(t, client.SyncReq{},
		client.SyncJoinedTo(prober.UserID("prober"), c.roomID))
	// Every join went through hs1, so its timeline is the complete baseline.
	// Wait until all homeservers (and the prober's access) agree on it.
	c.known = roomEventIDs(t, c.users[0], c.roomID)
	want, count := c.expectedDigest(t)
	c.waitDigestWithin(t, 20*time.Second, c.all(), want, count, "the cluster to agree on its starting state")
	// Every join and send above was homeserver-to-homeserver. If none crossed
	// the proxy it is not in the path, and every later assertion about links
	// would pass or fail for the wrong reason.
	if len(proxy.Log()) == 0 {
		t.Fatal("the link proxy saw no homeserver-to-homeserver request during setup: the homeservers are not routed through it (they may not re-read /etc/hosts after startup)")
	}
	return c
}

func (c *cluster) say(t *testing.T, i int, body string) string {
	t.Helper()
	id := c.users[i].SendEventSynced(t, c.roomID, b.Event{
		Type: "m.room.message", Content: map[string]interface{}{"msgtype": "m.text", "body": body},
	})
	c.known = append(c.known, id)
	return id
}

// tryDigest reads a homeserver's digest without failing on a non-200, which is
// normal while a join or a partition is still propagating.
func (c *cluster) tryDigest(t *testing.T, i int) (string, int64, int) {
	t.Helper()
	body, status := getRoomDigestFrom(t, c.prober, c.deployment, hsName(i), c.roomID, "")
	requireSupported(t, status)
	if status != 200 {
		return "", 0, status
	}
	d := gjson.ParseBytes(body)
	return d.Get("digest").Str, d.Get("known_event_count").Int(), status
}

// expectedDigest is the digest and count of every event the test knows is in
// the room.
func (c *cluster) expectedDigest(t *testing.T) (string, int64) {
	t.Helper()
	k := reconcile.NewResidentKernel()
	seen := map[string]bool{}
	for _, id := range c.known {
		if seen[id] {
			continue
		}
		seen[id] = true
		h, err := reconcile.FromMatrixEventID(id, reconcile.V4Plus)
		must.NotError(t, "hash event", err)
		must.NotError(t, "insert event", k.Insert(h))
	}
	return k.Accumulator().EncodeDigest(), int64(k.Accumulator().Count)
}

// waitDigest waits briefly for the joins and sends that set up a cluster.
// A longer wait hides a missing federation update or stale digest.
func (c *cluster) waitDigest(t *testing.T, servers []int, digest string, count int64, what string) {
	t.Helper()
	c.waitDigestWithin(t, 3*time.Second, servers, digest, count, what)
}

// waitDigestWithin is waitDigest with an explicit deadline, for setup waits that
// depend on the homeservers' own catch-up cadence rather than on the behaviour
// under test.
func (c *cluster) waitDigestWithin(t *testing.T, within time.Duration, servers []int, digest string, count int64, what string) {
	t.Helper()
	deadline := time.Now().Add(within)
	for {
		ok, last := true, ""
		for _, i := range servers {
			d, n, status := c.tryDigest(t, i)
			if status != 200 || d != digest || n != count {
				ok = false
				last = fmt.Sprintf("%s: status %d, count %d (want %d), digest match %t", hsName(i), status, n, count, d == digest)
			}
		}
		if ok {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s; last mismatch: %s", what, last)
		}
		time.Sleep(250 * time.Millisecond)
	}
}

// logSince reports every proxied request after log offset `from`, so a
// failure shows which paths crossed which links and with what status.
func (c *cluster) logSince(t *testing.T, from int) {
	t.Helper()
	log := c.proxy.Log()
	t.Logf("proxy: %d requests in all, %d since offset %d", len(log), len(log)-from, from)
	start := from
	if tail := len(log) - 15; start < tail {
		start = tail
	}
	for _, e := range log[start:] {
		t.Logf("proxy: %s -> %s %s %s => %d (%s)", e.Src, e.Dst, e.Method, e.Path, e.Status, e.Mode)
	}
}

func (c *cluster) all() []int {
	s := make([]int, c.n)
	for i := range s {
		s[i] = i
	}
	return s
}

// countSince counts successful (200) proxied requests after log offset `from`
// whose path contains pathSubstr.
func (c *cluster) countSince(from int, pathSubstr string) int {
	n := 0
	for _, e := range c.proxy.Log()[from:] {
		if e.Status == 200 && strings.Contains(e.Path, pathSubstr) {
			n++
		}
	}
	return n
}

// Pause one homeserver while its peer originates events. After resuming, it
// must reconcile the gap and reach the expected set promptly.
func testPausedHomeserverCatchesUp(t *testing.T) {
	c := newCluster(t, 2)
	c.say(t, 0, "before partition")
	d0, n0 := c.expectedDigest(t)
	c.waitDigest(t, c.all(), d0, n0, "pre-partition agreement")

	// Ordinary delivery into the paused server stays off, so only
	// reconciliation can close the gap.
	c.proxy.BlockPathInto(hsName(1), "/send/")
	c.deployment.PauseServer(t, hsName(1))
	for i := 0; i < 2; i++ {
		c.say(t, 0, fmt.Sprintf("during partition %d", i))
	}
	want, wantCount := c.expectedDigest(t)
	must.Equal(t, wantCount, n0+2, "the partition produced exactly 2 new events")

	resumedAt := len(c.proxy.Log())
	c.deployment.UnpauseServer(t, hsName(1))
	start := time.Now()
	for {
		recon := c.countSince(resumedAt, "room_diff") + c.countSince(resumedAt, "room_digest")
		d, n, status := c.tryDigest(t, 1)
		if status == 200 && d == want && n == wantCount {
			if recon == 0 {
				c.logSince(t, resumedAt)
				t.Fatal("the resumed homeserver caught up without reconciliation")
			}
			return
		}
		if recon == 0 && time.Since(start) >= noActivityGrace {
			t.Fatalf("the resumed homeserver made no reconciliation request within %s", noActivityGrace)
		}
		if time.Since(start) >= 5*time.Second {
			t.Fatalf("the resumed homeserver did not catch up within 5s of reconciliation: status %d, count %d (want %d), digest match %t", status, n, wantCount, d == want)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// testPartitionHealUsesReconciliation cuts every link into and out of
// one homeserver, lets the rest originate events, heals the links, and checks
// from the proxy log WHICH mechanism closed the gap: reconciliation requests
// were made and succeeded, and no ordinary history fetch was needed.
func testPartitionHealUsesReconciliation(t *testing.T) {
	c := newCluster(t, 4)
	c.say(t, 0, "before partition")
	d0, n0 := c.expectedDigest(t)
	c.waitDigest(t, c.all(), d0, n0, "pre-partition agreement")

	// Ordinary delivery into the partitioned server stays off after the heal,
	// so only reconciliation can close the gap.
	c.proxy.BlockPathInto(hsName(3), "/send/")
	c.proxy.SetInto(hsName(3), linkproxy.Block)
	c.proxy.SetAll(hsName(3), linkproxy.Block)
	for i := 0; i < 3; i++ {
		c.say(t, i, fmt.Sprintf("during partition %d", i))
	}
	want, wantCount := c.expectedDigest(t)
	c.waitDigest(t, []int{0, 1, 2}, want, wantCount, "the connected homeservers to agree")

	healedAt := len(c.proxy.Log())
	c.proxy.SetInto(hsName(3), linkproxy.Allow)
	c.proxy.SetAll(hsName(3), linkproxy.Allow)
	// Fail at the first sign the gap is not being closed by reconciliation,
	// instead of waiting out a timer: an ordinary history fetch is a failure the
	// moment it succeeds, and silence for noActivityGrace after the heal means
	// nothing is reconciling.
	start := time.Now()
	for {
		for _, fallback := range []string{"/state_ids/", "/get_missing_events/", "/backfill/"} {
			if n := c.countSince(healedAt, fallback); n != 0 {
				t.Fatalf("%d successful %s request(s) after healing: the gap was not closed by reconciliation alone", n, fallback)
			}
		}
		recon := c.countSince(healedAt, "room_diff") + c.countSince(healedAt, "room_digest")
		if d, n, status := c.tryDigest(t, 3); status == 200 && d == want && n == wantCount {
			if recon == 0 {
				c.logSince(t, healedAt)
				t.Fatal("the healed homeserver caught up without any reconciliation request crossing a link")
			}
			return
		}
		if recon == 0 && time.Since(start) >= noActivityGrace {
			c.logSince(t, healedAt)
			t.Fatalf("no reconciliation request crossed a link within %s of healing: the homeserver does not reconcile", noActivityGrace)
		}
		if time.Since(start) >= 10*time.Second {
			c.logSince(t, healedAt)
			t.Fatalf("the healed homeserver did not catch up within 10s of reconciling (%d requests seen)", recon)
		}
		time.Sleep(250 * time.Millisecond)
	}
}
