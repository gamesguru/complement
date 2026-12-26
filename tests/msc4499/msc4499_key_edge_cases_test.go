package tests

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/matrix-org/gomatrix"
	"github.com/matrix-org/gomatrixserverlib"
	"github.com/matrix-org/gomatrixserverlib/spec"
	"github.com/tidwall/gjson"

	"github.com/matrix-org/complement"
	"github.com/matrix-org/complement/b"
	"github.com/matrix-org/complement/client"
	"github.com/matrix-org/complement/federation"
	"github.com/matrix-org/complement/helpers"
	"github.com/matrix-org/complement/must"
	"github.com/matrix-org/complement/runtime"
)

// edgeKey is a signing key and its ID.
type edgeKey struct {
	id   gomatrixserverlib.KeyID
	priv ed25519.PrivateKey
}

// hasURLSafeSpellings returns whether standard base64 has at least two characters
// which the URL-safe alphabet spells differently, so that the URL-safe and
// mixed-alphabet spellings are both distinct.
func hasURLSafeSpellings(s string) bool {
	return strings.Count(s, "+")+strings.Count(s, "/") >= 2
}

// newEdgeKey returns a key for which every one of `base64Spellings` is distinct.
func newEdgeKey(t *testing.T, id string) edgeKey {
	t.Helper()
	for {
		pub, priv, err := ed25519.GenerateKey(rand.Reader)
		must.NotError(t, "failed to generate key", err)
		if hasURLSafeSpellings(base64.RawStdEncoding.EncodeToString(pub)) {
			return edgeKey{id: gomatrixserverlib.KeyID(id), priv: priv}
		}
	}
}

func (k edgeKey) pub() string {
	return base64.RawStdEncoding.EncodeToString(k.priv.Public().(ed25519.PublicKey))
}

// keyDocument is a key response which gives full control over how each key is
// spelled. MockKeyServer always re-encodes keys as unpadded standard base64.
type keyDocument struct {
	validUntil int64
	verify     map[gomatrixserverlib.KeyID]string
	old        map[gomatrixserverlib.KeyID]map[string]any
	signers    []edgeKey
}

func (d keyDocument) sign(t *testing.T, origin spec.ServerName) []byte {
	t.Helper()
	verify := map[string]any{}
	for id, key := range d.verify {
		verify[string(id)] = map[string]any{"key": key}
	}
	old := map[string]any{}
	for id, key := range d.old {
		old[string(id)] = key
	}
	doc, err := json.Marshal(map[string]any{
		"server_name":     origin,
		"valid_until_ts":  d.validUntil,
		"verify_keys":     verify,
		"old_verify_keys": old,
	})
	must.NotError(t, "failed to marshal key document", err)
	return signDocument(t, origin, doc, d.signers...)
}

func signDocument(t *testing.T, signer spec.ServerName, doc []byte, keys ...edgeKey) []byte {
	t.Helper()
	for _, key := range keys {
		var err error
		doc, err = gomatrixserverlib.SignJSON(string(signer), key.id, key.priv, doc)
		must.NotError(t, "failed to sign document", err)
	}
	return doc
}

// simpleKeyDocument lists and is signed by the given active keys.
func simpleKeyDocument(validUntil time.Time, keys ...edgeKey) keyDocument {
	doc := keyDocument{
		validUntil: validUntil.UnixMilli(),
		verify:     map[gomatrixserverlib.KeyID]string{},
		signers:    keys,
	}
	for _, key := range keys {
		doc.verify[key.id] = key.pub()
	}
	return doc
}

// edgeOrigin is a remote server whose direct key endpoint serves exactly the
// bytes it is given, or a 404 if it has none.
type edgeOrigin struct {
	*federation.Server
	mu       sync.Mutex
	document []byte
	requests int
}

func newEdgeOrigin(t *testing.T, deployment complement.Deployment, opts ...func(*federation.Server)) *edgeOrigin {
	t.Helper()
	origin := &edgeOrigin{Server: federation.NewServer(t, deployment, opts...)}
	origin.UnexpectedRequestsAreErrors = false
	t.Cleanup(origin.Listen())
	origin.Mux().HandleFunc("/_matrix/key/v2/server", func(w http.ResponseWriter, _ *http.Request) {
		origin.mu.Lock()
		defer origin.mu.Unlock()
		origin.requests++
		if origin.document == nil {
			// Not a 5xx, which a homeserver may retry for several seconds.
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"errcode":"M_NOT_FOUND","error":"no keys"}`))
			return
		}
		_, _ = w.Write(origin.document)
	}).Methods(http.MethodGet)
	return origin
}

func (o *edgeOrigin) serve(document []byte) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.document = document
}

func (o *edgeOrigin) requestCount() int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.requests
}

// authenticates reports whether hs1 accepts a federation request from this
// origin signed with the given key. Anything other than success or a 401/403
// fails the test, so that a broken fixture can't look like a rejection.
func (o *edgeOrigin) authenticates(t *testing.T, deployment complement.Deployment, key edgeKey) bool {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	fedClient := federationClientWithSigningKey(deployment, o.ServerName(), key.id, key.priv)
	_, err := fedClient.SendTransaction(ctx, gomatrixserverlib.Transaction{
		TransactionID: gomatrixserverlib.TransactionID(fmt.Sprintf("msc4499-edge-%d", time.Now().UnixNano())),
		Origin:        o.ServerName(),
		Destination:   "hs1",
		PDUs:          []json.RawMessage{},
	})
	if err == nil {
		return true
	}
	var httpErr gomatrix.HTTPError
	if !errors.As(err, &httpErr) || (httpErr.Code != http.StatusUnauthorized && httpErr.Code != http.StatusForbidden) {
		t.Fatalf("federation request signed by %s failed for an unexpected reason: %v", key.id, err)
	}
	return false
}

// base64Spelling is one way of writing down the same bytes.
type base64Spelling struct {
	name    string
	respell func(t *testing.T, unpadded string) string
}

var base64Spellings = []base64Spelling{
	{name: "unpadded", respell: func(_ *testing.T, s string) string { return s }},
	{name: "padded", respell: func(_ *testing.T, s string) string {
		return s + strings.Repeat("=", (4-len(s)%4)%4)
	}},
	{name: "non_zero_trailing_bits", respell: func(t *testing.T, s string) string {
		t.Helper()
		// The low bits of the final character are not part of the value: two of
		// them for a 32 byte key, four for a 64 byte signature. Setting the
		// lowest is enough, as an encoder always leaves it as zero.
		const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"
		last := strings.IndexByte(alphabet, s[len(s)-1])
		respelled := s[:len(s)-1] + string(alphabet[last|1])
		want, err := base64.RawStdEncoding.DecodeString(s)
		must.NotError(t, "failed to decode the original spelling", err)
		got, err := base64.RawStdEncoding.DecodeString(respelled)
		must.NotError(t, "failed to decode the non-canonical spelling", err)
		if respelled == s || !bytes.Equal(got, want) {
			t.Fatalf("%q is not a non-canonical spelling of %q", respelled, s)
		}
		return respelled
	}},
	{name: "url_safe", respell: func(_ *testing.T, s string) string {
		return strings.NewReplacer("+", "-", "/", "_").Replace(s)
	}},
	{name: "mixed_alphabets", respell: func(t *testing.T, s string) string {
		t.Helper()
		// Respell only the first of the characters which differ.
		i := strings.IndexAny(s, "+/")
		if i < 0 || !strings.ContainsAny(s[i+1:], "+/") {
			t.Fatalf("%q has no mixed-alphabet spelling", s)
		}
		return s[:i] + strings.NewReplacer("+", "-", "/", "_").Replace(s[i:i+1]) + s[i+1:]
	}},
}

// testMSC4499KeyBase64Spellings checks that key bodies and signatures are
// compared as decoded bytes: padding, alphabet and non-zero trailing bits don't
// matter.
func testMSC4499KeyBase64Spellings(t *testing.T) {
	deployment := complement.Deploy(t, 1)
	defer deployment.Destroy(t)

	check := func(t *testing.T, origin *edgeOrigin, key edgeKey) {
		t.Helper()
		got := origin.authenticates(t, deployment, key)
		if origin.requestCount() == 0 {
			t.Fatalf("hs1 never fetched the key document, so this proves nothing")
		}
		if !got {
			t.Fatalf("hs1 did not accept the key document")
		}
	}

	for _, spelling := range base64Spellings {
		t.Run("KeyBody/"+spelling.name, func(t *testing.T) {
			origin := newEdgeOrigin(t, deployment)
			key := newEdgeKey(t, "ed25519:spelling")
			doc := simpleKeyDocument(time.Now().Add(24*time.Hour), key)
			doc.verify[key.id] = spelling.respell(t, key.pub())
			origin.serve(doc.sign(t, origin.ServerName()))
			check(t, origin, key)
		})

		t.Run("KeyResponseSignature/"+spelling.name, func(t *testing.T) {
			origin := newEdgeOrigin(t, deployment)
			key := newEdgeKey(t, "ed25519:spelling")
			doc := simpleKeyDocument(time.Now().Add(24*time.Hour), key)
			var signed []byte
			var signature string
			// Ed25519 is deterministic, so change the document until the
			// signature has distinct URL-safe spellings.
			for !hasURLSafeSpellings(signature) {
				doc.validUntil++
				signed = doc.sign(t, origin.ServerName())
				signature = signatureOf(t, signed, origin.ServerName(), key.id)
			}
			origin.serve(bytes.Replace(signed, []byte(signature), []byte(spelling.respell(t, signature)), 1))
			check(t, origin, key)
		})
	}

	// Two spellings of one body are not two bodies for the same key ID.
	t.Run("SameBodySpelledDifferentlyInBothMaps", func(t *testing.T) {
		origin := newEdgeOrigin(t, deployment)
		key := newEdgeKey(t, "ed25519:spelling")
		doc := simpleKeyDocument(time.Now().Add(24*time.Hour), key)
		doc.old = map[gomatrixserverlib.KeyID]map[string]any{
			key.id: {"key": key.pub() + "=", "expired_ts": time.Now().Add(time.Hour).UnixMilli()},
		}
		origin.serve(doc.sign(t, origin.ServerName()))
		check(t, origin, key)
	})

	t.Run("EventSignature", func(t *testing.T) {
		origin, room, alice := newEdgeRoom(t, deployment, nil)
		for _, spelling := range base64Spellings {
			t.Run(spelling.name, func(t *testing.T) {
				key := edgeKey{id: origin.KeyID, priv: origin.Priv}
				var event gomatrixserverlib.PDU
				var signature string
				for i := 0; !hasURLSafeSpellings(signature); i++ {
					event = room.message(t, key, time.Now(), fmt.Sprintf("%s %d", spelling.name, i))
					signature = signatureOf(t, event.JSON(), origin.ServerName(), key.id)
				}
				respelled := bytes.Replace(event.JSON(), []byte(signature), []byte(spelling.respell(t, signature)), 1)
				room.mustAccept(t, alice, event, respelled)
			})
		}
	})
}

func signatureOf(t *testing.T, doc []byte, signer spec.ServerName, keyID gomatrixserverlib.KeyID) string {
	t.Helper()
	signature := gjson.GetBytes(doc, "signatures."+client.GjsonEscape(string(signer))+"."+client.GjsonEscape(string(keyID))).Str
	if signature == "" {
		t.Fatalf("document has no signature by %s %s: %s", signer, keyID, doc)
	}
	return signature
}

// edgeRoom is a room on an edgeOrigin which hs1 has joined.
type edgeRoom struct {
	*federation.ServerRoom
	origin     *edgeOrigin
	deployment complement.Deployment
	sender     string
}

// newEdgeRoom makes a room and joins hs1 to it. The origin's key document lists
// its default key, plus whatever `amend` adds.
func newEdgeRoom(
	t *testing.T, deployment complement.Deployment, amend func(doc *keyDocument),
) (*edgeOrigin, *edgeRoom, *client.CSAPI) {
	t.Helper()
	origin := newEdgeOrigin(t, deployment,
		federation.HandleMakeSendJoinRequests(),
		federation.HandleEventRequests(),
		federation.HandleTransactionRequests(nil, nil),
	)
	doc := simpleKeyDocument(time.Now().Add(24*time.Hour), edgeKey{id: origin.KeyID, priv: origin.Priv})
	if amend != nil {
		amend(&doc)
	}
	origin.serve(doc.sign(t, origin.ServerName()))

	alice := deployment.Register(t, "hs1", helpers.RegistrationOpts{})
	version := alice.GetDefaultRoomVersion(t)
	sender := origin.UserID("charlie")
	serverRoom := origin.MustMakeRoom(t, version, federation.InitialRoomEvents(version, sender))
	alice.MustJoinRoom(t, origin.MakeAliasMapping("edge", serverRoom.RoomID), []spec.ServerName{origin.ServerName()})
	return origin, &edgeRoom{ServerRoom: serverRoom, origin: origin, deployment: deployment, sender: sender}, alice
}

func (r *edgeRoom) message(t *testing.T, key edgeKey, at time.Time, body string) gomatrixserverlib.PDU {
	t.Helper()
	return buildEventWithSigningKey(t, r.ServerRoom, r.origin.ServerName(), key.id, key.priv, at, federation.Event{
		Sender:  r.sender,
		Type:    "m.room.message",
		Content: map[string]interface{}{"msgtype": "m.text", "body": body},
	})
}

// send delivers one event to hs1, in a request signed with the origin's default
// key, and returns the error hs1 reported for it.
func (r *edgeRoom) send(t *testing.T, event gomatrixserverlib.PDU, raw []byte) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	fedClient := federationClientWithSigningKey(r.deployment, r.origin.ServerName(), r.origin.KeyID, r.origin.Priv)
	resp, err := fedClient.SendTransaction(ctx, gomatrixserverlib.Transaction{
		TransactionID: gomatrixserverlib.TransactionID(fmt.Sprintf("msc4499-edge-%d", time.Now().UnixNano())),
		Origin:        r.origin.ServerName(),
		Destination:   "hs1",
		PDUs:          []json.RawMessage{raw},
	})
	must.NotError(t, "failed to send transaction", err)
	return resp.PDUs[event.EventID()].Error
}

func (r *edgeRoom) visible(t *testing.T, alice *client.CSAPI, eventID string) bool {
	t.Helper()
	res := alice.Do(t, "GET", []string{"_matrix", "client", "v3", "rooms", r.RoomID, "event", eventID})
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK && res.StatusCode != http.StatusNotFound {
		t.Fatalf("GET event %s returned HTTP %d", eventID, res.StatusCode)
	}
	return res.StatusCode == http.StatusOK
}

// mustAccept checks that the event reaches the client. The lack of an error for
// a PDU doesn't show that it was accepted.
func (r *edgeRoom) mustAccept(t *testing.T, alice *client.CSAPI, event gomatrixserverlib.PDU, raw []byte) {
	t.Helper()
	pduError := r.send(t, event, raw)
	r.AddEvent(event)
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(100 * time.Millisecond) {
		if r.visible(t, alice, event.EventID()) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("hs1 did not accept event %s (PDU error: %q)", event.EventID(), pduError)
		}
	}
}

// mustReject checks that the event doesn't reach the client, once a later event
// has. The rejected event isn't added to the room, so nothing refers to it.
func (r *edgeRoom) mustReject(t *testing.T, alice *client.CSAPI, event gomatrixserverlib.PDU, raw []byte) {
	t.Helper()
	r.send(t, event, raw)
	sentinel := r.message(t, edgeKey{id: r.origin.KeyID, priv: r.origin.Priv}, time.Now(), "sentinel")
	r.mustAccept(t, alice, sentinel, sentinel.JSON())
	if r.visible(t, alice, event.EventID()) {
		t.Fatalf("hs1 accepted event %s, which must not verify", event.EventID())
	}
}

// testMSC4499KeyExactTimestampBoundaries checks that an event dated exactly at
// its key's valid_until_ts or expired_ts verifies, and that one dated a
// millisecond later does not.
func testMSC4499KeyExactTimestampBoundaries(t *testing.T) {
	deployment := complement.Deploy(t, 1)
	defer deployment.Destroy(t)

	now := time.Now().Truncate(time.Millisecond)
	// Far below the seven day limit, so that clamping can't move it.
	validUntil := now.Add(2 * time.Hour)
	expired := now.Add(-time.Hour)
	active := newEdgeKey(t, "ed25519:boundary_active")
	retired := newEdgeKey(t, "ed25519:boundary_retired")

	_, room, alice := newEdgeRoom(t, deployment, func(doc *keyDocument) {
		doc.validUntil = validUntil.UnixMilli()
		doc.verify[active.id] = active.pub()
		doc.signers = append(doc.signers, active)
		doc.old = map[gomatrixserverlib.KeyID]map[string]any{
			retired.id: {"key": retired.pub(), "expired_ts": expired.UnixMilli()},
		}
	})

	for _, tc := range []struct {
		name  string
		key   edgeKey
		bound time.Time
	}{
		{name: "valid_until_ts", key: active, bound: validUntil},
		{name: "expired_ts", key: retired, bound: expired},
	} {
		if tc.name == "valid_until_ts" && (room.Version == "1" || room.Version == "2" || room.Version == "3" || room.Version == "4") {
			continue // Not a cutoff in these versions.
		}
		t.Run(tc.name+"/equal", func(t *testing.T) {
			event := room.message(t, tc.key, tc.bound, "at the boundary")
			room.mustAccept(t, alice, event, event.JSON())
		})
		t.Run(tc.name+"/one_ms_later", func(t *testing.T) {
			event := room.message(t, tc.key, tc.bound.Add(time.Millisecond), "past the boundary")
			room.mustReject(t, alice, event, event.JSON())
		})
	}
}

// edgeNotary is a notary which returns exactly the payloads it is given, so that
// it can return ones a real homeserver would refuse to.
type edgeNotary struct {
	*federation.Server
	key      edgeKey
	mu       sync.Mutex
	payloads map[spec.ServerName][][]byte
	queries  map[spec.ServerName]int
}

func (n *edgeNotary) serve(origin spec.ServerName, payloads ...[]byte) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.payloads[origin] = payloads
}

func (n *edgeNotary) queryCount(origin spec.ServerName) int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.queries[origin]
}

// countersign adds the notary's own signature to a payload.
func (n *edgeNotary) countersign(t *testing.T, payload []byte) []byte {
	t.Helper()
	return signDocument(t, n.ServerName(), payload, n.key)
}

// deployWithEdgeNotary deploys hs1 with an edgeNotary as its only notary. The
// notary's name includes a port which isn't known until it is listening, so hs1
// has to be configured and restarted afterwards.
func deployWithEdgeNotary(t *testing.T) (complement.Deployment, *edgeNotary) {
	t.Helper()
	// The configuration file edited below is specific to Synapse's image.
	if runtime.Homeserver != runtime.Synapse && runtime.Homeserver != "sithnapse" {
		t.Skipf("don't know how to configure a notary for %q", runtime.Homeserver)
	}
	// A deployment of its own, as changing the configuration of a shared one
	// would affect other tests.
	deployment := complement.DeployBlueprint(t, b.MustValidate(b.Blueprint{
		Name:        "msc4499_edge_notary",
		Homeservers: []b.Homeserver{{Name: "hs1"}},
	}))
	t.Cleanup(func() { deployment.Destroy(t) })

	notary := &edgeNotary{
		Server:   federation.NewServer(t, deployment),
		key:      newEdgeKey(t, "ed25519:notary"),
		payloads: map[spec.ServerName][][]byte{},
		queries:  map[spec.ServerName]int{},
	}
	notary.UnexpectedRequestsAreErrors = false
	t.Cleanup(notary.Listen())
	notary.Mux().HandleFunc("/_matrix/key/v2/query", func(w http.ResponseWriter, req *http.Request) {
		var body struct {
			ServerKeys map[spec.ServerName]json.RawMessage `json:"server_keys"`
		}
		if err := json.NewDecoder(req.Body).Decode(&body); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		notary.mu.Lock()
		defer notary.mu.Unlock()
		var payloads [][]byte
		for origin := range body.ServerKeys {
			notary.queries[origin]++
			payloads = append(payloads, notary.payloads[origin]...)
		}
		// Not json.Marshal, which would tidy up malformed payloads.
		_, _ = fmt.Fprintf(w, `{"server_keys":[%s]}`, bytes.Join(payloads, []byte(",")))
	}).Methods(http.MethodPost)

	// This is loaded after every other configuration file, and is only generated
	// when the container first starts.
	const configPath = "/conf/workers/shared.yaml"
	const noNotaries = "trusted_key_servers: []\n"
	config := string(readFileFromContainer(t, deployment, "hs1", configPath))
	if strings.Count(config, noNotaries) != 1 {
		t.Fatalf("expected exactly one %q in %s", noNotaries, configPath)
	}
	config = strings.Replace(config, noNotaries, fmt.Sprintf(
		"trusted_key_servers:\n  - server_name: %q\n    verify_keys:\n      %q: %q\n",
		notary.ServerName(), notary.key.id, notary.key.pub(),
	), 1)
	writeFileToContainer(t, deployment, "hs1", configPath, []byte(config))
	must.NotError(t, "failed to restart hs1 with a notary", deployment.Restart(t))
	return deployment, notary
}

// testMSC4499KeyLivePayloadSelection checks which payload authenticates requests
// when a notary has a different one from the origin's own. The origin's wins
// until it expires, even though the notary's is valid for longer; after that it
// must not be used, and the notary's takes over.
func testMSC4499KeyLivePayloadSelection(t *testing.T) {
	deployment, notary := deployWithEdgeNotary(t)
	origin := newEdgeOrigin(t, deployment)

	direct := newEdgeKey(t, "ed25519:live")
	viaNotary := newEdgeKey(t, "ed25519:live") // Same ID, different body.
	// A key ID which hs1 can't know yet, to make it ask the notary while the
	// direct payload is still live.
	prompt := newEdgeKey(t, "ed25519:prompt")

	expires := time.Now().Add(15 * time.Second)
	origin.serve(simpleKeyDocument(expires, direct).sign(t, origin.ServerName()))
	if !origin.authenticates(t, deployment, direct) {
		t.Fatalf("hs1 rejected the key in the origin's own payload")
	}

	// From here on hs1 can only learn anything new from the notary.
	origin.serve(nil)
	notary.serve(origin.ServerName(), notary.countersign(t,
		simpleKeyDocument(time.Now().Add(24*time.Hour), viaNotary, prompt).sign(t, origin.ServerName())))
	before := notary.queryCount(origin.ServerName())
	promptAccepted := origin.authenticates(t, deployment, prompt)
	if notary.queryCount(origin.ServerName()) == before {
		t.Fatalf("hs1 did not ask its notary about an unknown key ID, so this proves nothing")
	}
	notaryAcceptedEarly := origin.authenticates(t, deployment, viaNotary)
	directAccepted := origin.authenticates(t, deployment, direct)
	if !time.Now().Before(expires) {
		t.Fatalf("hs1 took too long: the direct payload expired before it could be compared with the notary's")
	}
	if promptAccepted || notaryAcceptedEarly {
		t.Errorf("a key only in the notary's payload authenticated a request while the origin's own was live (unknown key ID: %t, colliding key ID: %t)", promptAccepted, notaryAcceptedEarly)
	}
	if !directAccepted {
		t.Errorf("the origin's own live payload stopped authenticating requests once the notary's was known")
	}

	time.Sleep(time.Until(expires) + time.Second)
	if !origin.authenticates(t, deployment, viaNotary) {
		t.Errorf("the notary's unexpired payload did not take over from the origin's expired one")
	}
	if origin.authenticates(t, deployment, direct) {
		t.Errorf("a key from the origin's expired payload authenticated a request")
	}
}

// testMSC4499KeyMalformedPayloadInNotaryResponse checks that a malformed payload
// in a notary's response is not used, and doesn't stop a valid one in the same
// response from being used, whichever comes first.
func testMSC4499KeyMalformedPayloadInNotaryResponse(t *testing.T) {
	deployment, notary := deployWithEdgeNotary(t)

	for _, tc := range []struct {
		name string
		// malform returns a payload for the origin listing the given key, which
		// would authenticate requests if the payload were wrongly admitted.
		malform func(t *testing.T, origin spec.ServerName, doc keyDocument) []byte
	}{
		{name: "invalid_origin_signature", malform: func(t *testing.T, origin spec.ServerName, doc keyDocument) []byte {
			signed := doc.sign(t, origin)
			signature := signatureOf(t, signed, origin, doc.signers[0].id)
			forged := base64.RawStdEncoding.EncodeToString(make([]byte, ed25519.SignatureSize))
			return notary.countersign(t, bytes.Replace(signed, []byte(signature), []byte(forged), 1))
		}},
		{name: "duplicate_member", malform: func(t *testing.T, origin spec.ServerName, doc keyDocument) []byte {
			// Every signature is still valid for a parser which keeps only one.
			signed := notary.countersign(t, doc.sign(t, origin))
			return append([]byte(fmt.Sprintf(`{"server_name":%q,`, origin)), signed[1:]...)
		}},
		{name: "missing_verify_keys", malform: func(t *testing.T, origin spec.ServerName, doc keyDocument) []byte {
			raw, err := json.Marshal(map[string]any{"server_name": origin, "valid_until_ts": doc.validUntil})
			must.NotError(t, "failed to marshal payload", err)
			return notary.countersign(t, signDocument(t, origin, raw, doc.signers...))
		}},
		{name: "missing_server_name", malform: func(t *testing.T, origin spec.ServerName, doc keyDocument) []byte {
			raw, err := json.Marshal(map[string]any{
				"valid_until_ts": doc.validUntil,
				"verify_keys":    map[string]any{string(doc.signers[0].id): map[string]any{"key": doc.signers[0].pub()}},
			})
			must.NotError(t, "failed to marshal payload", err)
			return notary.countersign(t, signDocument(t, origin, raw, doc.signers...))
		}},
		{name: "unsigned_active_key", malform: func(t *testing.T, origin spec.ServerName, doc keyDocument) []byte {
			// Every active key has to sign the payload, not just one of them.
			unsigned := newEdgeKey(t, "ed25519:unsigned")
			doc.verify[unsigned.id] = unsigned.pub()
			return notary.countersign(t, doc.sign(t, origin))
		}},
		{name: "wrong_key_length", malform: func(t *testing.T, origin spec.ServerName, doc keyDocument) []byte {
			doc.verify["ed25519:short"] = base64.RawStdEncoding.EncodeToString([]byte("short"))
			return notary.countersign(t, doc.sign(t, origin))
		}},
	} {
		for _, malformedFirst := range []bool{true, false} {
			name := tc.name + "/last"
			if malformedFirst {
				name = tc.name + "/first"
			}
			t.Run(name, func(t *testing.T) {
				// Serves no keys itself, so hs1 depends on the notary.
				origin := newEdgeOrigin(t, deployment)
				good := newEdgeKey(t, "ed25519:good")
				bad := newEdgeKey(t, "ed25519:bad")
				valid := notary.countersign(t, simpleKeyDocument(time.Now().Add(24*time.Hour), good).sign(t, origin.ServerName()))
				// Valid for longer, so that it would be the live one if admitted.
				malformed := tc.malform(t, origin.ServerName(), simpleKeyDocument(time.Now().Add(48*time.Hour), bad))
				if malformedFirst {
					notary.serve(origin.ServerName(), malformed, valid)
				} else {
					notary.serve(origin.ServerName(), valid, malformed)
				}

				goodAccepted := origin.authenticates(t, deployment, good)
				if notary.queryCount(origin.ServerName()) == 0 {
					t.Fatalf("hs1 never asked its notary, so this proves nothing")
				}
				if !goodAccepted {
					t.Errorf("the key in the valid payload was not usable")
				}
				if origin.authenticates(t, deployment, bad) {
					t.Errorf("the key in the malformed payload authenticated a request")
				}
			})
		}
	}
}
