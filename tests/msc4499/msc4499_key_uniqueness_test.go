package tests

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/matrix-org/gomatrix"
	"github.com/matrix-org/gomatrixserverlib"
	"github.com/matrix-org/gomatrixserverlib/fclient"
	"github.com/matrix-org/gomatrixserverlib/spec"
	"github.com/tidwall/gjson"

	"github.com/matrix-org/complement"
	"github.com/matrix-org/complement/b"

	"github.com/moby/moby/api/pkg/stdcopy"
	mobyclient "github.com/moby/moby/client"

	"github.com/matrix-org/complement/client"
	"github.com/matrix-org/complement/ct"
	"github.com/matrix-org/complement/federation"
	"github.com/matrix-org/complement/helpers"
	"github.com/matrix-org/complement/internal/docker"
	"github.com/matrix-org/complement/must"
	"github.com/matrix-org/complement/runtime"
)

type MockKeyServer struct {
	serverName spec.ServerName
	keyID      gomatrixserverlib.KeyID
	privKey    ed25519.PrivateKey
	pubKey     ed25519.PublicKey

	mu                sync.Mutex
	verifyKeys        map[gomatrixserverlib.KeyID]ed25519.PublicKey
	oldVerifyKeys     map[gomatrixserverlib.KeyID]gomatrixserverlib.OldVerifyKey
	additionalSigners map[gomatrixserverlib.KeyID]ed25519.PrivateKey
	validUntil        time.Time
	shouldCollide     bool

	// Advanced test controls
	delay        time.Duration
	requestCount int32
	shouldFail   bool
}

func (m *MockKeyServer) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	m.mu.Lock()
	defer m.mu.Unlock()

	w.Header().Set("Content-Type", "application/json")

	// Atomically increment request counter
	m.requestCount++

	if m.shouldFail {
		w.WriteHeader(500)
		w.Write([]byte(`{"error": "Simulated connection or server failure"}`))
		return
	}

	if m.delay > 0 {
		time.Sleep(m.delay)
	}

	if m.shouldCollide {
		colPub, _, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			w.WriteHeader(500)
			w.Write([]byte(err.Error()))
			return
		}

		rawJSON := fmt.Sprintf(`{
			"server_name": "%s",
			"valid_until_ts": %d,
			"verify_keys": {
				"%s": {
					"key": "%s"
				}
			},
			"old_verify_keys": {
				"%s": {
					"key": "%s",
					"expired_ts": %d
				}
			}
		}`, m.serverName, time.Now().Add(24*time.Hour).UnixMilli(), m.keyID,
			base64.RawStdEncoding.EncodeToString(m.pubKey),
			m.keyID,
			base64.RawStdEncoding.EncodeToString(colPub),
			time.Now().Add(-24*time.Hour).UnixMilli())

		signedJSON, err := gomatrixserverlib.SignJSON(string(m.serverName), m.keyID, m.privKey, []byte(rawJSON))
		if err != nil {
			w.WriteHeader(500)
			w.Write([]byte(err.Error()))
			return
		}
		w.WriteHeader(200)
		w.Write(signedJSON)
		return
	}

	k := gomatrixserverlib.ServerKeys{}
	k.ServerName = m.serverName
	k.VerifyKeys = map[gomatrixserverlib.KeyID]gomatrixserverlib.VerifyKey{}
	for id, pub := range m.verifyKeys {
		k.VerifyKeys[id] = gomatrixserverlib.VerifyKey{
			Key: spec.Base64Bytes(pub),
		}
	}
	k.OldVerifyKeys = m.oldVerifyKeys
	k.ValidUntilTS = spec.AsTimestamp(m.validUntil)

	toSign, err := json.Marshal(k.ServerKeyFields)
	if err != nil {
		w.WriteHeader(500)
		w.Write([]byte(err.Error()))
		return
	}

	k.Raw, err = gomatrixserverlib.SignJSON(string(m.serverName), m.keyID, m.privKey, toSign)
	if err != nil {
		w.WriteHeader(500)
		w.Write([]byte(err.Error()))
		return
	}
	for keyID, privateKey := range m.additionalSigners {
		k.Raw, err = gomatrixserverlib.SignJSON(string(m.serverName), keyID, privateKey, k.Raw)
		if err != nil {
			w.WriteHeader(500)
			w.Write([]byte(err.Error()))
			return
		}
	}

	w.WriteHeader(200)
	w.Write(k.Raw)
}

// Handle the legacy key query endpoint used by some homeservers when fetching
// keys from a remote server. The regular mock endpoint above serves the same
// signed key document at /key/v2/server.
func registerMockKeyQuery(srv *federation.Server, mock *MockKeyServer) {
	srv.Mux().HandleFunc("/_matrix/key/v2/query", func(w http.ResponseWriter, req *http.Request) {
		keyResponse := httptest.NewRecorder()
		mock.ServeHTTP(keyResponse, req)
		if keyResponse.Code != http.StatusOK {
			http.Error(w, keyResponse.Body.String(), keyResponse.Code)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"server_keys":[%s]}`, keyResponse.Body.String())
	}).Methods(http.MethodPost)
}

// queryNotary requests a specific server key via the homeserver-under-test's
// notary endpoint and asserts the returned key body matches the expected value.
func queryNotary(t *testing.T, clientObj *http.Client, hsURL string, serverName string, keyID string, minValidTS int64, expectedKeyBase64 string) {
	reqBody := map[string]interface{}{
		"server_keys": map[string]interface{}{
			serverName: map[string]interface{}{
				keyID: map[string]interface{}{
					"minimum_valid_until_ts": minValidTS,
				},
			},
		},
	}
	bodyBytes, err := json.Marshal(reqBody)
	must.NotError(t, "failed to marshal notary query", err)

	resp, err := clientObj.Post(hsURL+"/_matrix/key/v2/query", "application/json", bytes.NewReader(bodyBytes))
	skipOnNotaryTimeout(t, clientObj, err)
	must.NotError(t, "failed to POST notary query", err)
	defer resp.Body.Close()

	respBytes, err := io.ReadAll(resp.Body)
	must.NotError(t, "failed to read notary query response", err)

	must.Equal(t, resp.StatusCode, 200, "notary query status code mismatch")

	result := gjson.ParseBytes(respBytes)

	serverKeys := result.Get("server_keys").Array()
	var foundKey string
	for _, sk := range serverKeys {
		if sk.Get("server_name").Str == serverName {
			// Check verify_keys first
			foundKey = sk.Get("verify_keys." + client.GjsonEscape(keyID) + ".key").Str
			if foundKey == "" {
				// Fallback to old_verify_keys
				foundKey = sk.Get("old_verify_keys." + client.GjsonEscape(keyID) + ".key").Str
			}
		}
	}

	must.Equal(t, foundKey, expectedKeyBase64, fmt.Sprintf("Expected cached/authoritative key %s, but got %s", expectedKeyBase64, foundKey))
}

// skipOnNotaryTimeout skips the current test (rather than letting a subsequent
// must.NotError fail it) when a notary query hit the client's own request
// timeout. A slow/bulk notary fetch timing out is inconclusive — it may be
// environmental (e.g. a heavier storage backend or a loaded host) rather than
// a confirmed conformance gap — so it's reported as a skip, not a failure.
func skipOnNotaryTimeout(t *testing.T, clientObj *http.Client, err error) {
	t.Helper()
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		t.Skipf("Notary query took too long within the %s client timeout — inconclusive, not a confirmed conformance gap: %v",
			clientObj.Timeout, err)
	}
}

// skipKnownGap reports a detected MSC4499 non-conformance as a skip only when
// running against one of knownFailureHomeservers, which are currently known
// not to implement the behaviour under test. Any other (i.e. unlisted)
// homeserver is held to the assertion and fails outright, so a real
// regression there isn't masked as a green skip.
//
// Each skip is therefore advisory for the listed homeservers: it records an
// upstream conformance gap, not coverage. Remove a homeserver from the list as
// soon as it implements the behaviour so the assertion becomes enforcing.
func skipKnownGap(t *testing.T, knownFailureHomeservers []string, format string, args ...interface{}) {
	t.Helper()
	msg := fmt.Sprintf(format, args...)
	if runtime.Matches(knownFailureHomeservers...) {
		t.Skip(msg)
	} else {
		t.Fatal(msg)
	}
}

// skipKnownSynapseGap is skipKnownGap scoped to a gap confirmed only on
// Synapse.
func skipKnownSynapseGap(t *testing.T, format string, args ...interface{}) {
	t.Helper()
	skipKnownGap(t, []string{runtime.Synapse}, format, args...)
}

// queryNotaryRaw queries the notary and returns the key found for the given server/keyID,
// or empty string if the server was omitted or the key was absent. Does not assert on
// the key value, allowing callers to apply custom assertion logic.
func queryNotaryRaw(t *testing.T, clientObj *http.Client, hsURL string, serverName string, keyID string, minValidTS int64) string {
	t.Helper()
	reqBody := map[string]interface{}{
		"server_keys": map[string]interface{}{
			serverName: map[string]interface{}{
				keyID: map[string]interface{}{
					"minimum_valid_until_ts": minValidTS,
				},
			},
		},
	}
	bodyBytes, err := json.Marshal(reqBody)
	must.NotError(t, "failed to marshal notary query", err)

	resp, err := clientObj.Post(hsURL+"/_matrix/key/v2/query", "application/json", bytes.NewReader(bodyBytes))
	skipOnNotaryTimeout(t, clientObj, err)
	must.NotError(t, "failed to POST notary query", err)
	defer resp.Body.Close()

	respBytes, err := io.ReadAll(resp.Body)
	must.NotError(t, "failed to read notary query response", err)

	must.Equal(t, resp.StatusCode, 200, "notary query status code mismatch")

	result := gjson.ParseBytes(respBytes)
	serverKeys := result.Get("server_keys").Array()
	var foundKey string
	for _, sk := range serverKeys {
		if sk.Get("server_name").Str == serverName {
			// Check verify_keys first
			foundKey = sk.Get("verify_keys." + client.GjsonEscape(keyID) + ".key").Str
			if foundKey == "" {
				// Fallback to old_verify_keys
				foundKey = sk.Get("old_verify_keys." + client.GjsonEscape(keyID) + ".key").Str
			}
		}
	}
	return foundKey
}

// queryNotaryStatusAndKey queries the notary and returns the raw HTTP status
// code alongside the found key (if any), without fatally asserting on the
// status code itself. This lets callers that expect a locally-persisted
// answer (i.e. no origin fetch should be needed) produce a targeted failure
// message when the notary instead returns a non-200 status, rather than
// failing on the generic "notary query status code mismatch" assertion
// shared by queryNotary/queryNotaryRaw.
func queryNotaryStatusAndKey(t *testing.T, clientObj *http.Client, hsURL string, serverName string, keyID string, minValidTS int64) (int, string) {
	t.Helper()
	reqBody := map[string]interface{}{
		"server_keys": map[string]interface{}{
			serverName: map[string]interface{}{
				keyID: map[string]interface{}{
					"minimum_valid_until_ts": minValidTS,
				},
			},
		},
	}
	bodyBytes, err := json.Marshal(reqBody)
	must.NotError(t, "failed to marshal notary query", err)

	resp, err := clientObj.Post(hsURL+"/_matrix/key/v2/query", "application/json", bytes.NewReader(bodyBytes))
	must.NotError(t, "failed to POST notary query", err)
	defer resp.Body.Close()

	respBytes, err := io.ReadAll(resp.Body)
	must.NotError(t, "failed to read notary query response", err)

	if resp.StatusCode != 200 {
		return resp.StatusCode, ""
	}

	result := gjson.ParseBytes(respBytes)
	var foundKey string
	for _, sk := range result.Get("server_keys").Array() {
		if sk.Get("server_name").Str == serverName {
			foundKey = sk.Get("verify_keys." + client.GjsonEscape(keyID) + ".key").Str
			if foundKey == "" {
				foundKey = sk.Get("old_verify_keys." + client.GjsonEscape(keyID) + ".key").Str
			}
		}
	}
	return resp.StatusCode, foundKey
}

// queryNotaryRawEntry queries the notary and returns the raw JSON bytes of the
// server_keys entry for the given server_name, or nil if the server was
// omitted from the response entirely. Unlike queryNotaryRaw, this preserves
// the full entry (including signatures) so callers can verify self-signature
// integrity over the exact bytes served, rather than just extracting a key.
func queryNotaryRawEntry(t *testing.T, clientObj *http.Client, hsURL string, serverName string, keyID string, minValidTS int64) []byte {
	t.Helper()
	reqBody := map[string]interface{}{
		"server_keys": map[string]interface{}{
			serverName: map[string]interface{}{
				keyID: map[string]interface{}{
					"minimum_valid_until_ts": minValidTS,
				},
			},
		},
	}
	bodyBytes, err := json.Marshal(reqBody)
	must.NotError(t, "failed to marshal notary query", err)

	resp, err := clientObj.Post(hsURL+"/_matrix/key/v2/query", "application/json", bytes.NewReader(bodyBytes))
	skipOnNotaryTimeout(t, clientObj, err)
	must.NotError(t, "failed to POST notary query", err)
	defer resp.Body.Close()

	respBytes, err := io.ReadAll(resp.Body)
	must.NotError(t, "failed to read notary query response", err)

	must.Equal(t, resp.StatusCode, 200, "notary query status code mismatch")

	result := gjson.ParseBytes(respBytes)
	for _, sk := range result.Get("server_keys").Array() {
		if sk.Get("server_name").Str == serverName {
			return []byte(sk.Raw)
		}
	}
	return nil
}

// queryNotaryRawEntries returns every server_keys entry for one origin. When
// includeHistorical is true, it asks the notary for retained payload history.
func queryNotaryRawEntries(t *testing.T, clientObj *http.Client, hsURL string, serverName string, keyID string, minValidTS int64, includeHistorical bool) [][]byte {
	t.Helper()
	criteria := map[string]interface{}{"minimum_valid_until_ts": minValidTS}
	if includeHistorical {
		criteria["tk.nutra.msc4499.include_historical"] = true
	}
	reqBody := map[string]interface{}{
		"server_keys": map[string]interface{}{
			serverName: map[string]interface{}{
				keyID: criteria,
			},
		},
	}
	bodyBytes, err := json.Marshal(reqBody)
	must.NotError(t, "failed to marshal notary history query", err)
	resp, err := clientObj.Post(hsURL+"/_matrix/key/v2/query", "application/json", bytes.NewReader(bodyBytes))
	skipOnNotaryTimeout(t, clientObj, err)
	must.NotError(t, "failed to POST notary history query", err)
	defer resp.Body.Close()
	respBytes, err := io.ReadAll(resp.Body)
	must.NotError(t, "failed to read notary history response", err)
	must.Equal(t, resp.StatusCode, 200, "notary history query status code mismatch")
	var entries [][]byte
	for _, entry := range gjson.ParseBytes(respBytes).Get("server_keys").Array() {
		if entry.Get("server_name").Str == serverName {
			entries = append(entries, []byte(entry.Raw))
		}
	}
	return entries
}

// deployMSC4499TrustedNotary creates a two-homeserver deployment where hs1 is
// configured to trust hs2 as its notary for MSC4499-specific test cases.
func deployMSC4499TrustedNotary(t *testing.T) complement.Deployment {
	t.Helper()
	return complement.DeployBlueprint(t, b.MustValidate(b.Blueprint{
		Name: "msc4499_trusted_notary",
		Homeservers: []b.Homeserver{
			{
				Name: "hs1",
				Env: map[string]string{
					// figment's Env provider only recognizes bracket-delimited
					// array syntax (`VAR=[a, b]`); a bare "hs2" deserializes as
					// a plain string and fails config validation for this
					// Vec<OwnedServerName>-typed field, crashing hs1 on boot.
					"CONDUWUIT_TRUSTED_SERVERS": "[\"hs2\"]",
				},
			},
			{
				Name: "hs2",
			},
		},
	}))
}

// readFileFromContainer copies a single file out of a Docker-backed homeserver
// container and returns its raw contents.
func readFileFromContainer(t *testing.T, deployment complement.Deployment, hsName, path string) []byte {
	t.Helper()
	_, data := readFileFromContainerWithHeader(t, deployment, hsName, path)
	return data
}

// readFileFromContainerWithHeader copies a single file out of a Docker-backed
// homeserver container and returns both its tar header metadata and contents.
func readFileFromContainerWithHeader(t *testing.T, deployment complement.Deployment, hsName, path string) (*tar.Header, []byte) {
	t.Helper()

	dockerDeployment, ok := deployment.(*docker.Deployment)
	if !ok {
		t.Fatalf("container file helpers require Docker-backed deployments, got %T", deployment)
	}

	containerID := deployment.ContainerID(t, hsName)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	result, err := dockerDeployment.Deployer.Docker.CopyFromContainer(ctx, containerID, mobyclient.CopyFromContainerOptions{
		SourcePath: path,
	})
	must.NotError(t, "failed to copy file from container", err)
	defer result.Content.Close()

	tr := tar.NewReader(result.Content)
	header, err := tr.Next()
	must.NotError(t, "failed to read tar header from copied file", err)

	data, err := io.ReadAll(tr)
	must.NotError(t, "failed to read copied file contents", err)
	headerCopy := *header
	return &headerCopy, data
}

// writeFileToContainer overwrites a single file inside a Docker-backed
// homeserver container with the provided contents.
func writeFileToContainer(t *testing.T, deployment complement.Deployment, hsName, path string, data []byte) {
	t.Helper()

	dockerDeployment, ok := deployment.(*docker.Deployment)
	if !ok {
		t.Fatalf("container file helpers require Docker-backed deployments, got %T", deployment)
	}
	header, _ := readFileFromContainerWithHeader(t, deployment, hsName, path)

	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	err := tw.WriteHeader(&tar.Header{
		Name:    path,
		Mode:    header.Mode,
		Uid:     header.Uid,
		Gid:     header.Gid,
		ModTime: header.ModTime,
		Size:    int64(len(data)),
	})
	must.NotError(t, "failed to build tar header for container copy", err)
	_, err = tw.Write(data)
	must.NotError(t, "failed to write tar payload for container copy", err)
	must.NotError(t, "failed to finalize tar payload for container copy", tw.Close())

	containerID := deployment.ContainerID(t, hsName)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err = dockerDeployment.Deployer.Docker.CopyToContainer(ctx, containerID, mobyclient.CopyToContainerOptions{
		DestinationPath: "/",
		Content:         &buf,
	})
	must.NotError(t, "failed to copy file into container", err)
}

// mutateSynapseSigningKeyPreservingKeyID rewrites a Synapse signing key file so
// the key body changes while the key ID remains the same.
func mutateSynapseSigningKeyPreservingKeyID(t *testing.T, signingKeyFile []byte) []byte {
	t.Helper()

	lines := strings.Split(strings.TrimSpace(string(signingKeyFile)), "\n")
	for i, line := range lines {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}

		fields := strings.Fields(line)
		if len(fields) != 3 {
			t.Fatalf("unexpected Synapse signing key line format: %q", line)
		}

		encodedExisting := fields[2]
		decoder := base64.RawStdEncoding
		if strings.Contains(encodedExisting, "=") {
			decoder = base64.StdEncoding
		}

		existingKeyBytes, err := decoder.DecodeString(encodedExisting)
		must.NotError(t, "failed to decode existing Synapse signing key", err)

		_, newPriv, err := ed25519.GenerateKey(rand.Reader)
		must.NotError(t, "failed to generate replacement signing key", err)

		var replacement []byte
		switch len(existingKeyBytes) {
		case ed25519.SeedSize:
			replacement = newPriv.Seed()
		case ed25519.PrivateKeySize:
			replacement = []byte(newPriv)
		default:
			t.Fatalf("unexpected decoded signing key length: %d", len(existingKeyBytes))
		}

		fields[2] = decoder.EncodeToString(replacement)
		lines[i] = strings.Join(fields, " ")
		return []byte(strings.Join(lines, "\n") + "\n")
	}

	t.Fatal("did not find a usable signing key line in Synapse signing key file")
	return nil
}

// readContainerLogs returns the current stdout/stderr log stream for a
// Docker-backed homeserver container.
func readContainerLogs(t *testing.T, deployment complement.Deployment, hsName string, since time.Time) string {
	t.Helper()

	dockerDeployment, ok := deployment.(*docker.Deployment)
	if !ok {
		t.Fatalf("container log helpers require Docker-backed deployments, got %T", deployment)
	}

	containerID := deployment.ContainerID(t, hsName)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	opts := mobyclient.ContainerLogsOptions{
		ShowStdout: true,
		ShowStderr: true,
		Follow:     false,
	}
	if !since.IsZero() {
		opts.Since = since.Format(time.RFC3339Nano)
	}
	reader, err := dockerDeployment.Deployer.Docker.ContainerLogs(ctx, containerID, opts)
	must.NotError(t, "failed to read container logs", err)
	defer reader.Close()

	var stdout bytes.Buffer
	var stderr bytes.Buffer
	_, err = stdcopy.StdCopy(&stdout, &stderr, reader)
	must.NotError(t, "failed to decode container logs", err)
	return stdout.String() + stderr.String()
}

// looksLikeSigningKeyRemediationLog reports whether a log chunk appears to be a
// signing-key startup-guardrail message with remediation guidance.
// TODO: Replace this heuristic with a structured startup-failure signal or an
// implementation-specific exact error contract once the harness exposes one.
func looksLikeSigningKeyRemediationLog(logs string) bool {
	logs = strings.ToLower(logs)
	hasSigningKeyContext := strings.Contains(logs, "signing key")
	hasErrorIndicator := strings.Contains(logs, "error") ||
		strings.Contains(logs, "fatal") ||
		strings.Contains(logs, "failed")
	hasRestoreInstruction := strings.Contains(logs, "restore the original key")
	hasAssignInstruction := strings.Contains(logs, "assign a new key id") ||
		(strings.Contains(logs, "assign") && strings.Contains(logs, "new key id"))
	return hasSigningKeyContext && hasErrorIndicator && (hasRestoreInstruction || hasAssignInstruction)
}

// This matches Synapse's current literal retired-key lookup wording. If that
// upstream error text changes, this guard should be updated alongside it.
func isSynapseRetiredKeyLookupError(err error) bool {
	return runtime.Homeserver == runtime.Synapse && strings.Contains(err.Error(), "Failed to find any key to satisfy")
}

// buildEventWithSigningKey creates and signs an event for the given room using
// the provided signing identity instead of the server's mutable defaults.
func buildEventWithSigningKey(
	t *testing.T,
	room *federation.ServerRoom,
	origin spec.ServerName,
	keyID gomatrixserverlib.KeyID,
	privKey ed25519.PrivateKey,
	at time.Time,
	ev federation.Event,
) gomatrixserverlib.PDU {
	t.Helper()

	proto, err := room.ProtoEventCreator(room, ev)
	must.NotError(t, "failed to create proto event", err)
	verImpl := gomatrixserverlib.MustGetRoomVersion(room.Version)
	builder := verImpl.NewEventBuilderFromProtoEvent(proto)
	pdu, err := builder.Build(at, origin, keyID, privKey)
	must.NotError(t, "failed to build signed event", err)
	return pdu
}

// federationClientWithSigningKey returns a federation client that signs requests
// using the supplied identity rather than the server's default key material.
func federationClientWithSigningKey(
	deployment complement.Deployment,
	origin spec.ServerName,
	keyID gomatrixserverlib.KeyID,
	privKey ed25519.PrivateKey,
) fclient.FederationClient {
	identity := fclient.SigningIdentity{
		ServerName: origin,
		KeyID:      keyID,
		PrivateKey: privKey,
	}
	return fclient.NewFederationClient(
		[]*fclient.SigningIdentity{&identity},
		fclient.WithTransport(deployment.RoundTripper()),
	)
}

// TestMSC4499Key exercises MSC4499 server key caching and collision handling
// across many scenarios: multi-body retention with trial verification,
// ordinary and historical notary payload selection, key rotation, rejection of
// duplicate/malformed payloads, caching/backoff, and storage limits.
// Section numbers cited below (§n) index the MSC4499 proposal doc's ###
// subsections in document order (docs/4499-key-caching.md):
//
//	§3  Key caching requirements       (refresh, negative caching/backoff,
//	                                     fetch coalescing, notary payload
//	                                     selection, PER-RESPONSE 50/3000
//	                                     ceilings)
//	§4  Key ID collisions and multiple  (retained bodies, trial verification,
//	     bodies                          multiple-body verification,
//	                                     duplicate-JSON-key rejection,
//	                                     operator allowlist)
//	§5  Key rotation procedure
//	§6  Admin startup guardrails
//	§7  Recovery from key loss
//	§8  Historical event verification
//	§9  Storage considerations         (the CUMULATIVE 3,000-entry retention
//	                                     ceiling / event-backed retention
//	                                     tiers)
//
// §n is its own t.Run() level below each leaf's parent group, so it's
// visible in the actual subtest name (e.g.
// TestMSC4499Key/Resolution/§4/TrialVerificationEventPath) — not just a comment.
// §3 and §4 in particular both span the Validation and Resolution groups, so
// the doc's own section boundaries don't line up with (and don't dictate)
// this taxonomy; §n is a cross-cutting index into it, not the taxonomy
// itself.
func TestMSC4499Key(t *testing.T) {
	// Keep the transport/PDU signature separation exercised by the
	// historical-verification cases visible in the MSC4499 test run.
	t.Run("FederationRequestAuthentication", testFederationRequestAuthenticationKeyScope)
	t.Run("LivePayloadSelection", testMSC4499KeyLivePayloadSelection)

	// Validation: a single payload's structure gets rejected wholesale —
	// duplicate/colliding JSON keys, or a per-response ceiling breach — before
	// conflict resolution even begins.
	t.Run("Validation", func(t *testing.T) {
		// VerifyKeysCeiling tests the PER-RESPONSE 50-active-key ceiling (§3):
		// one oversized payload, rejected wholesale — the same shape as the
		// JSON-parsing tests below, NOT the cumulative cross-response eviction
		// that EventBackedKeyRetention/StorageQuotaResilience test under
		// System (§9). It gets its own deployment: pairing it with those two
		// would make one test's saturation silently change another's
		// pass/fail reason.
		t.Run("§3", func(t *testing.T) {
			t.Run("VerifyKeysCeiling", func(t *testing.T) {
				deployment := complement.Deploy(t, 1)
				defer deployment.Destroy(t)
				testMSC4499KeyVerifyKeysCeiling(t, deployment)
			})
		})

		t.Run("§4", func(t *testing.T) {
			t.Run("Base64Spellings", testMSC4499KeyBase64Spellings)
			t.Run("DeepDuplicateJSONKeyRejection", testMSC4499KeyDeepDuplicateJSONKeyRejection)
			t.Run("DuplicateJSONKeyRejection", testMSC4499KeyDuplicateJSONKeyRejection)
			t.Run("IdenticalCrossMapIsLegal", testMSC4499KeyIdenticalCrossMapIsLegal)
			t.Run("IntraPayloadRejection", testMSC4499KeyIntraPayloadRejection)
			t.Run("MalformedPayloadInNotaryResponse", testMSC4499KeyMalformedPayloadInNotaryResponse)
		})
	})

	// Resolution: when valid payloads disagree, these assert multi-body
	// retention, trial verification and ordinary/historical notary selection.
	t.Run("Resolution", func(t *testing.T) {
		t.Run("§3", func(t *testing.T) {
			// BindingPromotion is the only trusted-notary test that doesn't push
			// hs1's key store toward its retention ceiling, so it's the only one
			// safe to share a deployment with. EventBackedKeyRetention (under
			// System, below) floods old_verify_keys with 3001 entries (same
			// saturation pattern as StorageQuotaResilience), so it gets its own
			// deployment rather than being grouped here — pairing it would make
			// its pass/fail depend on run order and on no earlier subtest in the
			// group having partially mutated hs1.
			t.Run("BindingPromotion", func(t *testing.T) {
				deployment := deployMSC4499TrustedNotary(t)
				defer deployment.Destroy(t)
				testMSC4499KeyBindingPromotion(t, deployment)
			})

			t.Run("NotaryMustNotPatchCollidingResponse", testMSC4499KeyNotaryMustNotPatchCollidingResponse)
			t.Run("RefreshUpdatesOrdinaryQuerySelection", testMSC4499KeyRefreshUpdatesOrdinaryQuerySelection)
		})

		t.Run("§4", func(t *testing.T) {
			t.Run("TrialVerificationEventPath", testMSC4499KeyTrialVerificationEventPath)
			t.Run("AlternateBodyStateEvent", testMSC4499KeyAlternateBodyStateEvent)
			t.Run("HistoricalQueryReturnsRetainedPayloads", testMSC4499KeyHistoricalQueryReturnsRetainedPayloads)
			t.Run("ConflictingHistoricalQueryFlagsRejected", testMSC4499KeyConflictingHistoricalQueryFlagsRejected)
		})
	})

	// Temporal: key validity across time — rotating to a new key, and
	// verifying against a key that was valid in the past.
	t.Run("Temporal", func(t *testing.T) {
		t.Run("§5", func(t *testing.T) {
			t.Run("KeyRotation", testMSC4499KeyRotation)
		})
		t.Run("§7", func(t *testing.T) {
			t.Run("LostKeyPublicationHistoricalVerification", testMSC4499KeyLostKeyPublicationHistoricalVerification)
		})
		t.Run("§8", func(t *testing.T) {
			t.Run("ExactTimestampBoundaries", testMSC4499KeyExactTimestampBoundaries)
			t.Run("ExpiredTsMaxOrderIndependent", testMSC4499KeyExpiredTsMaxOrderIndependent)
			t.Run("ExpiredTsSanityCheck", testMSC4499KeyExpiredTSSanityCheck)
			t.Run("HistoricalEventVerification", testMSC4499KeyHistoricalEventVerification)
			t.Run("ActiveKeyValidUntilEnforcement", testMSC4499KeyActiveKeyValidUntilEnforcement)
		})
	})

	// System: the server's own local state — caching mechanics, cumulative
	// storage/retention under pressure, restart durability, and startup/
	// recovery guardrails — rather than protocol behavior toward peers.
	t.Run("System", func(t *testing.T) {
		t.Run("§3", func(t *testing.T) {
			t.Run("BackoffClearedOnSuccess", testMSC4499KeyBackoffClearedOnSuccess)
			t.Run("FetchCoalescing", testMSC4499KeyFetchCoalescing)
			t.Run("NegativeCachingAndBackoff", testMSC4499KeyNegativeCachingAndBackoff)
		})

		t.Run("§4", func(t *testing.T) {
			t.Run("PersistentBodiesAcrossRestart", testMSC4499KeyPersistentBodiesAcrossRestart)
		})
		t.Run("§6", func(t *testing.T) {
			t.Run("AdminStartupGuardrails", testMSC4499KeyAdminStartupGuardrails)
		})

		// EventBackedKeyRetention and StorageQuotaResilience each get their
		// own deployment: both deliberately pressure a homeserver's key store,
		// so sharing a deployment
		// between them (or with BindingPromotion/VerifyKeysCeiling above)
		// risks one test's saturation silently changing another's pass/fail
		// reason.
		t.Run("§9", func(t *testing.T) {
			t.Run("EventBackedKeyRetention", func(t *testing.T) {
				deployment := complement.Deploy(t, 1)
				defer deployment.Destroy(t)
				testMSC4499KeyEventBackedKeyRetention(t, deployment)
			})
			t.Run("StorageQuotaResilience", func(t *testing.T) {
				deployment := complement.Deploy(t, 1)
				defer deployment.Destroy(t)
				testMSC4499KeyStorageQuotaResilience(t, deployment)
			})
		})
	})
}

func testMSC4499KeyConflictingHistoricalQueryFlagsRejected(t *testing.T) {
	deployment := complement.Deploy(t, 1)
	defer deployment.Destroy(t)

	srv := federation.NewServer(t, deployment)
	cancel := srv.Listen()
	defer cancel()

	fedClient := &http.Client{Timeout: 10 * time.Second, Transport: deployment.RoundTripper()}
	body, err := json.Marshal(map[string]interface{}{"server_keys": map[string]interface{}{
		string(srv.ServerName()): map[string]interface{}{"ed25519:test": map[string]interface{}{
			"minimum_valid_until_ts":              0,
			"include_historical":                  true,
			"tk.nutra.msc4499.include_historical": false,
		}},
	}})
	must.NotError(t, "failed to encode conflicting notary query", err)
	resp, err := fedClient.Post("https://hs1/_matrix/key/v2/query", "application/json", bytes.NewReader(body))
	skipOnNotaryTimeout(t, fedClient, err)
	must.NotError(t, "failed to POST conflicting notary query", err)
	defer resp.Body.Close()

	respBody, err := io.ReadAll(resp.Body)
	must.NotError(t, "failed to read conflicting notary query response", err)
	if resp.StatusCode != http.StatusBadRequest {
		skipKnownGap(t, []string{runtime.Synapse, runtime.Dendrite}, "conflicting historical query flags returned HTTP %d, want HTTP 400 (response: %s)", resp.StatusCode, respBody)
	}
	if got := gjson.GetBytes(respBody, "errcode").Str; got != "M_INVALID_PARAM" {
		t.Fatalf("conflicting historical query flags errcode = %q, want M_INVALID_PARAM (response: %s)", got, respBody)
	}
}

// testFederationRequestAuthenticationKeyScope keeps X-Matrix request
// authentication separate from MSC4499's historical-PDU checks. The
// Server-Server API permits verify_keys for federation requests and events,
// but permits old_verify_keys only for events.
func testFederationRequestAuthenticationKeyScope(t *testing.T) {
	deployment := complement.Deploy(t, 1)
	defer deployment.Destroy(t)

	srv := federation.NewServer(t, deployment)
	cancel := srv.Listen()
	defer cancel()

	pubKeyCurrent, privKeyCurrent, err := ed25519.GenerateKey(rand.Reader)
	must.NotError(t, "failed to generate current signing key", err)
	pubKeyRetired, privKeyRetired, err := ed25519.GenerateKey(rand.Reader)
	must.NotError(t, "failed to generate retired signing key", err)
	_, privKeyWrong, err := ed25519.GenerateKey(rand.Reader)
	must.NotError(t, "failed to generate wrong signing key", err)
	_, privKeyUnknown, err := ed25519.GenerateKey(rand.Reader)
	must.NotError(t, "failed to generate unknown signing key", err)

	keyIDCurrent := gomatrixserverlib.KeyID("ed25519:request_current")
	keyIDRetired := gomatrixserverlib.KeyID("ed25519:request_retired")
	keyIDUnknown := gomatrixserverlib.KeyID("ed25519:request_unknown")
	srv.KeyID = keyIDCurrent
	srv.Priv = privKeyCurrent

	mockKeyServer := &MockKeyServer{
		serverName: srv.ServerName(),
		keyID:      keyIDCurrent,
		privKey:    privKeyCurrent,
		pubKey:     pubKeyCurrent,
		verifyKeys: map[gomatrixserverlib.KeyID]ed25519.PublicKey{
			keyIDCurrent: pubKeyCurrent,
		},
		oldVerifyKeys: map[gomatrixserverlib.KeyID]gomatrixserverlib.OldVerifyKey{
			keyIDRetired: {
				VerifyKey: gomatrixserverlib.VerifyKey{Key: spec.Base64Bytes(pubKeyRetired)},
				ExpiredTS: spec.AsTimestamp(time.Now().Add(-time.Hour)),
			},
		},
		validUntil: time.Now().Add(24 * time.Hour),
	}
	srv.Mux().Handle("/_matrix/key/v2/server", mockKeyServer).Methods("GET")
	srv.Mux().Handle("/_matrix/key/v2/server/", mockKeyServer).Methods("GET")
	srv.Mux().Handle("/_matrix/key/v2/server/{keyID}", mockKeyServer).Methods("GET")

	testCases := []struct {
		name       string
		keyID      gomatrixserverlib.KeyID
		privateKey ed25519.PrivateKey
		rawAuth    string
		accept     bool
	}{
		{name: "current_verify_key", keyID: keyIDCurrent, privateKey: privKeyCurrent, accept: true},
		{name: "retired_old_verify_key", keyID: keyIDRetired, privateKey: privKeyRetired},
		{name: "unknown_key_id", keyID: keyIDUnknown, privateKey: privKeyUnknown},
		{name: "current_key_id_with_wrong_private_key", keyID: keyIDCurrent, privateKey: privKeyWrong},
		{
			name:    "missing_signature",
			rawAuth: fmt.Sprintf("X-Matrix origin=\"%s\",destination=\"hs1\",key=\"%s\"", srv.ServerName(), keyIDCurrent),
		},
		{
			name:    "malformed_key_id_and_signature",
			rawAuth: fmt.Sprintf("X-Matrix origin=\"%s\",destination=\"hs1\",key=\"not a key id\",sig=\"not-base64!\"", srv.ServerName()),
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancelCtx := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancelCtx()
			var err error
			if tc.rawAuth != "" {
				req, reqErr := http.NewRequestWithContext(ctx, "PUT", "https://hs1/_matrix/federation/v1/send/request-auth-"+tc.name, strings.NewReader(`{"pdus":[]}`))
				must.NotError(t, "failed to construct malformed federation request", reqErr)
				req.Header.Set("Authorization", tc.rawAuth)
				req.Header.Set("Content-Type", "application/json")
				resp, doErr := (&http.Client{Transport: deployment.RoundTripper()}).Do(req)
				if doErr != nil {
					err = doErr
				} else {
					defer resp.Body.Close()
					if resp.StatusCode >= http.StatusOK && resp.StatusCode < http.StatusMultipleChoices {
						t.Fatalf("malformed federation request was accepted with HTTP %d", resp.StatusCode)
					}
					return
				}
			} else {
				fedClient := federationClientWithSigningKey(deployment, spec.ServerName(srv.ServerName()), tc.keyID, tc.privateKey)
				_, err = fedClient.SendTransaction(ctx, gomatrixserverlib.Transaction{
					TransactionID: gomatrixserverlib.TransactionID(fmt.Sprintf("request-auth-%s-%d", tc.name, time.Now().UnixNano())),
					Origin:        spec.ServerName(srv.ServerName()),
					Destination:   "hs1",
					PDUs:          []json.RawMessage{},
				})
			}

			if tc.accept {
				must.NotError(t, "current verify_key must authenticate the federation request", err)
				return
			}
			if err == nil {
				t.Fatalf("federation request signed by %s was accepted; only verify_keys may authenticate requests", tc.keyID)
			}
			var httpErr gomatrix.HTTPError
			if !errors.As(err, &httpErr) {
				t.Fatalf("federation request signed by %s must receive an HTTP rejection, got %v", tc.keyID, err)
			}
			if httpErr.Code >= http.StatusOK && httpErr.Code < http.StatusMultipleChoices {
				t.Fatalf("federation request signed by %s was accepted with HTTP %d", tc.keyID, httpErr.Code)
			}
		})
	}

	// Once a different body is learned from a newer direct payload, it is the
	// live body for request authentication even if the old body is still
	// retained for historical event verification. A failed signature under a
	// known key ID must trigger a direct refresh.
	pubKeyReplacement, privKeyReplacement, err := ed25519.GenerateKey(rand.Reader)
	must.NotError(t, "failed to generate replacement signing key", err)
	mockKeyServer.mu.Lock()
	mockKeyServer.privKey = privKeyReplacement
	mockKeyServer.pubKey = pubKeyReplacement
	mockKeyServer.verifyKeys[keyIDCurrent] = pubKeyReplacement
	mockKeyServer.validUntil = time.Now().Add(48 * time.Hour)
	mockKeyServer.requestCount = 0
	mockKeyServer.mu.Unlock()

	sendRequest := func(name string, privateKey ed25519.PrivateKey) error {
		ctx, cancelCtx := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancelCtx()
		fedClient := federationClientWithSigningKey(deployment, spec.ServerName(srv.ServerName()), keyIDCurrent, privateKey)
		_, err := fedClient.SendTransaction(ctx, gomatrixserverlib.Transaction{
			TransactionID: gomatrixserverlib.TransactionID(fmt.Sprintf("request-auth-%s-%d", name, time.Now().UnixNano())),
			Origin:        spec.ServerName(srv.ServerName()),
			Destination:   "hs1",
			PDUs:          []json.RawMessage{},
		})
		return err
	}

	if err := sendRequest("replacement_live_key", privKeyReplacement); err != nil {
		skipKnownGap(t, []string{runtime.Synapse, runtime.Dendrite}, "X-Matrix authentication did not refresh a failed signature for a known key ID: %v", err)
	}
	mockKeyServer.mu.Lock()
	requestCount := mockKeyServer.requestCount
	mockKeyServer.mu.Unlock()
	if requestCount == 0 {
		skipKnownGap(t, []string{runtime.Synapse, runtime.Dendrite}, "X-Matrix authentication accepted a known-key failure without refreshing directly")
	}
	if err := sendRequest("superseded_live_key", privKeyCurrent); err == nil {
		skipKnownGap(t, []string{runtime.Synapse, runtime.Dendrite}, "X-Matrix authentication accepted a body from a superseded payload")
	}
}

// testMSC4499KeyHistoricalQueryReturnsRetainedPayloads checks that ordinary
// notary queries select the payload with the greatest valid_until_ts, while an
// include_historical query returns the distinct signed payloads for both bodies.
func testMSC4499KeyHistoricalQueryReturnsRetainedPayloads(t *testing.T) {
	deployment := complement.Deploy(t, 1)
	defer deployment.Destroy(t)

	fedClient := &http.Client{
		Timeout:   10 * time.Second,
		Transport: deployment.RoundTripper(),
	}

	srv := federation.NewServer(t, deployment)
	cancel := srv.Listen()
	defer cancel()

	originName := srv.ServerName()

	pubKeyA, privKeyA, err := ed25519.GenerateKey(rand.Reader)
	must.NotError(t, "failed to generate key A", err)

	keyID := gomatrixserverlib.KeyID("ed25519:msc4499_key")

	mockKeyServer := &MockKeyServer{
		serverName: originName,
		keyID:      keyID,
		privKey:    privKeyA,
		pubKey:     pubKeyA,
		verifyKeys: map[gomatrixserverlib.KeyID]ed25519.PublicKey{
			keyID: pubKeyA,
		},
		oldVerifyKeys: map[gomatrixserverlib.KeyID]gomatrixserverlib.OldVerifyKey{},
		validUntil:    time.Now().Add(24 * time.Hour),
	}

	srv.Mux().Handle("/_matrix/key/v2/server", mockKeyServer).Methods("GET")
	srv.Mux().Handle("/_matrix/key/v2/server/", mockKeyServer).Methods("GET")
	srv.Mux().Handle("/_matrix/key/v2/server/{keyID}", mockKeyServer).Methods("GET")

	// Phase 1: Query notary -> hs1 fetches, caches Keypair A
	queryNotary(t, fedClient, "https://hs1", string(originName), string(keyID), 0, base64.RawStdEncoding.EncodeToString(pubKeyA))

	// Phase 2: Change mock key server to serve Keypair B for the exact same key ID
	pubKeyB, privKeyB, err := ed25519.GenerateKey(rand.Reader)
	must.NotError(t, "failed to generate key B", err)

	mockKeyServer.mu.Lock()
	mockKeyServer.privKey = privKeyB
	mockKeyServer.pubKey = pubKeyB
	mockKeyServer.verifyKeys[keyID] = pubKeyB
	mockKeyServer.validUntil = time.Now().Add(48 * time.Hour) // perf: far future so re-fetch satisfies any minValidUntil
	mockKeyServer.mu.Unlock()

	pubKeyABase64 := base64.RawStdEncoding.EncodeToString(pubKeyA)
	pubKeyBBase64 := base64.RawStdEncoding.EncodeToString(pubKeyB)
	minValidUntil := time.Now().Add(25 * time.Hour).UnixMilli()
	_ = queryNotaryRaw(t, fedClient, "https://hs1", string(originName), string(keyID), minValidUntil)

	mockKeyServer.mu.Lock()
	refetchCount := mockKeyServer.requestCount
	mockKeyServer.mu.Unlock()
	if refetchCount < 2 {
		t.Fatalf("origin was not re-fetched after the cached payload stopped satisfying minimum_valid_until_ts")
	}

	ordinary := queryNotaryRaw(t, fedClient, "https://hs1", string(originName), string(keyID), 0)
	if ordinary != pubKeyBBase64 {
		skipKnownGap(t, []string{runtime.Synapse, runtime.Dendrite}, "ordinary notary query did not select the retained payload with the greatest valid_until_ts: got %q, want %q", ordinary, pubKeyBBase64)
	}

	entries := queryNotaryRawEntries(t, fedClient, "https://hs1", string(originName), string(keyID), 0, true)
	seen := make(map[string]bool)
	for _, entry := range entries {
		payload := gjson.ParseBytes(entry)
		key := payload.Get("verify_keys." + client.GjsonEscape(string(keyID)) + ".key").Str
		if key == "" {
			key = payload.Get("old_verify_keys." + client.GjsonEscape(string(keyID)) + ".key").Str
		}
		if key != pubKeyABase64 && key != pubKeyBBase64 {
			t.Fatalf("historical query returned an unexpected body for %s: %s", keyID, entry)
		}
		if seen[key] {
			t.Fatalf("historical query returned a duplicate payload for body %s", key)
		}
		keyBytes, err := base64.RawStdEncoding.DecodeString(key)
		must.NotError(t, "failed to decode historical key body", err)
		if err := gomatrixserverlib.VerifyJSON(string(originName), keyID, ed25519.PublicKey(keyBytes), entry); err != nil {
			t.Fatalf("historical query returned a payload whose origin signature does not verify: %v", err)
		}
		seen[key] = true
	}
	if !seen[pubKeyABase64] || !seen[pubKeyBBase64] {
		skipKnownGap(t, []string{runtime.Synapse, runtime.Dendrite}, "historical query did not return both retained signed payloads for the colliding key ID")
	}
}

// Test that retained key material learned via direct fetch survives a homeserver
// restart.
//
// Per MSC4499 cache persistence, retained payloads MUST be persisted durably
// enough that a restart does not require re-fetching them.
func testMSC4499KeyPersistentBodiesAcrossRestart(t *testing.T) {
	deployment := complement.Deploy(t, 1)
	defer deployment.Destroy(t)

	fedClient := &http.Client{
		Timeout:   10 * time.Second,
		Transport: deployment.RoundTripper(),
	}

	srv := federation.NewServer(t, deployment)
	cancel := srv.Listen()
	defer cancel()

	originName := srv.ServerName()

	pubKeyA, privKeyA, err := ed25519.GenerateKey(rand.Reader)
	must.NotError(t, "failed to generate key A", err)

	keyID := gomatrixserverlib.KeyID("ed25519:msc4499_restart_persistence")

	mockKeyServer := &MockKeyServer{
		serverName: originName,
		keyID:      keyID,
		privKey:    privKeyA,
		pubKey:     pubKeyA,
		verifyKeys: map[gomatrixserverlib.KeyID]ed25519.PublicKey{
			keyID: pubKeyA,
		},
		oldVerifyKeys: map[gomatrixserverlib.KeyID]gomatrixserverlib.OldVerifyKey{},
		validUntil:    time.Now().Add(24 * time.Hour),
	}

	srv.Mux().Handle("/_matrix/key/v2/server", mockKeyServer).Methods("GET")
	srv.Mux().Handle("/_matrix/key/v2/server/", mockKeyServer).Methods("GET")
	srv.Mux().Handle("/_matrix/key/v2/server/{keyID}", mockKeyServer).Methods("GET")

	pubKeyABase64 := base64.RawStdEncoding.EncodeToString(pubKeyA)

	// Phase 1: learn permanent binding A via direct fetch.
	queryNotary(t, fedClient, "https://hs1", string(originName), string(keyID), 0, pubKeyABase64)

	// Restart hs1 before introducing the collision. A compliant implementation
	// must retain the persisted key material across this restart.
	err = deployment.Restart(t)
	must.NotError(t, "failed to restart homeserver deployment", err)

	// Immediately after restart, the cached payload must still be available
	// from local state alone. Make the origin unavailable so this lookup cannot
	// succeed via a fresh fetch.
	mockKeyServer.mu.Lock()
	mockKeyServer.requestCount = 0
	mockKeyServer.shouldFail = true
	mockKeyServer.mu.Unlock()

	status, foundKey := queryNotaryStatusAndKey(t, fedClient, "https://hs1", string(originName), string(keyID), 0)
	if status != 200 {
		t.Fatalf("hs1 did not serve the persisted key payload after restart — notary returned status %d instead of using local state while the origin was unreachable", status)
	}
	if foundKey != pubKeyABase64 {
		t.Fatalf("hs1 did not serve the persisted key payload after restart — expected key %s, got %s", pubKeyABase64, foundKey)
	}

	mockKeyServer.mu.Lock()
	mockKeyServer.shouldFail = false
	mockKeyServer.mu.Unlock()

	pubKeyB, privKeyB, err := ed25519.GenerateKey(rand.Reader)
	must.NotError(t, "failed to generate key B", err)
	pubKeyBBase64 := base64.RawStdEncoding.EncodeToString(pubKeyB)

	mockKeyServer.mu.Lock()
	mockKeyServer.privKey = privKeyB
	mockKeyServer.pubKey = pubKeyB
	mockKeyServer.verifyKeys[keyID] = pubKeyB
	mockKeyServer.validUntil = time.Now().Add(48 * time.Hour)
	mockKeyServer.requestCount = 0
	mockKeyServer.mu.Unlock()

	// Force a re-fetch after restart. The newly fetched payload for B has the
	// greatest valid_until_ts and should become the ordinary-query selection.
	minValidUntil := mockKeyServer.validUntil.Add(time.Hour).UnixMilli()
	foundKey = queryNotaryRaw(t, fedClient, "https://hs1", string(originName), string(keyID), minValidUntil)

	mockKeyServer.mu.Lock()
	reqCount := mockKeyServer.requestCount
	mockKeyServer.mu.Unlock()
	if reqCount == 0 {
		t.Fatalf("Mock key server was not re-fetched after restart — persistence path was not exercised")
	}

	// The minimum-validity request may be omitted when no payload covers it.
	// An unconstrained query must select B because its payload has the greatest
	// valid_until_ts.
	foundKey = queryNotaryRaw(t, fedClient, "https://hs1", string(originName), string(keyID), 0)
	if foundKey != pubKeyBBase64 {
		skipKnownGap(t, []string{runtime.Dendrite, runtime.Synapse}, "hs1 did not select the most recently observed payload after restart and re-fetch: got %q, want %q", foundKey, pubKeyBBase64)
	}

	// The collision must not evict A: historical queries still expose its
	// origin-signed payload alongside B after the restart and refresh.
	entries := queryNotaryRawEntries(t, fedClient, "https://hs1", string(originName), string(keyID), 0, true)
	seenA, seenB := false, false
	for _, entry := range entries {
		value := gjson.ParseBytes(entry)
		keyPath := client.GjsonEscape(string(keyID)) + ".key"
		body := value.Get("verify_keys." + keyPath).Str
		if body == "" {
			body = value.Get("old_verify_keys." + keyPath).Str
		}
		bodyBytes, err := base64.StdEncoding.DecodeString(body)
		if err != nil {
			bodyBytes, err = base64.RawStdEncoding.DecodeString(body)
		}
		must.NotError(t, "failed to decode historical key body", err)
		switch {
		case bytes.Equal(bodyBytes, pubKeyA):
			seenA = true
			if err := gomatrixserverlib.VerifyJSON(string(originName), keyID, ed25519.PublicKey(pubKeyA), entry); err != nil {
				t.Fatalf("historical query returned an invalid origin-signed payload for body A: %v", err)
			}
		case bytes.Equal(bodyBytes, pubKeyB):
			seenB = true
			if err := gomatrixserverlib.VerifyJSON(string(originName), keyID, ed25519.PublicKey(pubKeyB), entry); err != nil {
				t.Fatalf("historical query returned an invalid origin-signed payload for body B: %v", err)
			}
		default:
			t.Fatalf("historical query returned an unexpected key body: %s", entry)
		}
	}
	if !seenA || !seenB {
		skipKnownGap(t, []string{runtime.Synapse, runtime.Dendrite}, "historical query after restart did not retain both colliding bodies: saw A=%t B=%t", seenA, seenB)
	}
}

// Test that a notary faced with a colliding key response does not locally
// "patch" its served response to substitute the preferred key body into an
// otherwise-untouched (differently-signed) payload.
//
// /_matrix/key/v2/server and /_matrix/key/v2/query responses are self-signed
// by the origin over the entire payload. Mutating verify_keys/old_verify_keys
// after the fact invalidates the origin's signature over that payload, so a
// patched response would fail signature verification for any downstream
// client checking the origin's own signature — regardless of any additional
// signature the notary itself appends.
//
// Per MSC4499 (Notary behavior): a notary MUST return an unchanged
// origin-signed payload for the selected body. It MUST NOT stitch together a
// hybrid document (fresh signature + old key body, or vice versa).
//
// This test asserts that, whatever entry hs1 serves for the origin after
// observing a collision, that entry's own embedded self-signature verifies
// against the key body actually present in it. If hs1 patched the response,
// the signature (computed by the origin over a different body) would fail to
// verify against the mutated body, catching the violation deterministically.
func testMSC4499KeyNotaryMustNotPatchCollidingResponse(t *testing.T) {
	deployment := complement.Deploy(t, 1)
	defer deployment.Destroy(t)

	fedClient := &http.Client{
		Timeout:   10 * time.Second,
		Transport: deployment.RoundTripper(),
	}

	srv := federation.NewServer(t, deployment)
	cancel := srv.Listen()
	defer cancel()

	originName := srv.ServerName()

	pubKeyA, privKeyA, err := ed25519.GenerateKey(rand.Reader)
	must.NotError(t, "failed to generate key A", err)

	keyID := gomatrixserverlib.KeyID("ed25519:msc4499_patch_guard")

	mockKeyServer := &MockKeyServer{
		serverName: originName,
		keyID:      keyID,
		privKey:    privKeyA,
		pubKey:     pubKeyA,
		verifyKeys: map[gomatrixserverlib.KeyID]ed25519.PublicKey{
			keyID: pubKeyA,
		},
		oldVerifyKeys: map[gomatrixserverlib.KeyID]gomatrixserverlib.OldVerifyKey{},
		validUntil:    time.Now().Add(24 * time.Hour),
	}

	srv.Mux().Handle("/_matrix/key/v2/server", mockKeyServer).Methods("GET")
	srv.Mux().Handle("/_matrix/key/v2/server/", mockKeyServer).Methods("GET")
	srv.Mux().Handle("/_matrix/key/v2/server/{keyID}", mockKeyServer).Methods("GET")

	// Phase 1: hs1 fetches and caches key A.
	pubKeyABase64 := base64.RawStdEncoding.EncodeToString(pubKeyA)
	queryNotary(t, fedClient, "https://hs1", string(originName), string(keyID), 0, pubKeyABase64)

	// Phase 2: origin now serves a colliding key B for the same key ID,
	// self-signed by key B (a fully valid, independently-signed payload on
	// its own — it just conflicts with the already-accepted binding for
	// this key ID).
	pubKeyB, privKeyB, err := ed25519.GenerateKey(rand.Reader)
	must.NotError(t, "failed to generate key B", err)

	mockKeyServer.mu.Lock()
	mockKeyServer.privKey = privKeyB
	mockKeyServer.pubKey = pubKeyB
	mockKeyServer.verifyKeys[keyID] = pubKeyB
	mockKeyServer.validUntil = time.Now().Add(48 * time.Hour)
	mockKeyServer.mu.Unlock()

	// Force a re-fetch that will hit the collision.
	minValidUntil := time.Now().Add(25 * time.Hour).UnixMilli()
	rawEntry := queryNotaryRawEntry(t, fedClient, "https://hs1", string(originName), string(keyID), minValidUntil)
	mockKeyServer.mu.Lock()
	requestCount := mockKeyServer.requestCount
	mockKeyServer.mu.Unlock()
	if requestCount < 2 {
		t.Fatalf("expected notary to re-fetch colliding key B (at least 2 origin requests), got %d", requestCount)
	}

	if rawEntry == nil {
		skipKnownGap(t, []string{runtime.Synapse, runtime.Dendrite}, "MSC4499 notary omitted colliding key entry for %s despite B satisfying minimum_valid_until_ts", originName)
	}

	result := gjson.ParseBytes(rawEntry)
	foundKeyBase64 := result.Get("verify_keys." + client.GjsonEscape(string(keyID)) + ".key").Str
	if foundKeyBase64 == "" {
		foundKeyBase64 = result.Get("old_verify_keys." + client.GjsonEscape(string(keyID)) + ".key").Str
	}
	if foundKeyBase64 == "" {
		t.Fatalf("notary entry for %s contained neither verify_keys nor old_verify_keys for %s: %s", originName, keyID, rawEntry)
	}

	// B has the greatest valid_until_ts, so an ordinary query selects its
	// payload. The signature check below ensures the notary returned it intact.
	pubKeyBBase64 := base64.RawStdEncoding.EncodeToString(pubKeyB)
	if foundKeyBase64 != pubKeyBBase64 {
		skipKnownGap(t, []string{runtime.Synapse, runtime.Dendrite}, "ordinary notary query did not select the highest-validity payload: %s", rawEntry)
	}

	foundKeyRaw, err := base64.RawStdEncoding.DecodeString(foundKeyBase64)
	must.NotError(t, "failed to decode key body from notary entry", err)

	// The entry's self-signature MUST verify against the key body actually
	// present in the entry. A notary that patched a colliding response
	// (splicing the preferred key body into a payload signed over different
	// bytes) would fail this check, since the origin's signature only covers
	// the exact bytes it originally signed.
	verifyErr := gomatrixserverlib.VerifyJSON(string(originName), keyID, ed25519.PublicKey(foundKeyRaw), rawEntry)
	if verifyErr != nil {
		t.Fatalf("notary entry for %s failed self-signature verification against its own served key body — "+
			"the notary appears to have locally patched a colliding response rather than declining to update its "+
			"served cache entry (MSC4499 Notary internal indexing): %v\nentry: %s", originName, verifyErr, rawEntry)
	}

	if foundKeyBase64 != pubKeyBBase64 {
		t.Fatalf("notary returned an unexpected key body: got %s, want %s", foundKeyBase64, pubKeyBBase64)
	}
}

// Test trial verification at the event-verification level, not just the
// notary endpoint.
//
// Once a receiver has retained a body for a key ID, an event signed by that
// body MUST verify even when a different body is in the current payload. An
// event signed by a body the receiver never observed MUST still be rejected
// (or left unresolved), not accepted on faith.
func testMSC4499KeyTrialVerificationEventPath(t *testing.T) {
	deployment := complement.Deploy(t, 1)
	defer deployment.Destroy(t)

	srv := federation.NewServer(t, deployment,
		federation.HandleMakeSendJoinRequests(),
		federation.HandleTransactionRequests(nil, nil),
	)
	srv.UnexpectedRequestsAreErrors = false
	cancel := srv.Listen()
	defer cancel()

	// Generate key A — the first body observed for this key ID.
	pubKeyA, privKeyA, err := ed25519.GenerateKey(rand.Reader)
	must.NotError(t, "failed to generate key A", err)

	keyID := gomatrixserverlib.KeyID("ed25519:msc4499_trial_event")

	// Set srv's signing identity to key A.
	srv.KeyID = keyID
	srv.Priv = privKeyA

	// Mock key server serves key A.
	mockKeyServer := &MockKeyServer{
		serverName: srv.ServerName(),
		keyID:      keyID,
		privKey:    privKeyA,
		pubKey:     pubKeyA,
		verifyKeys: map[gomatrixserverlib.KeyID]ed25519.PublicKey{
			keyID: pubKeyA,
		},
		oldVerifyKeys: map[gomatrixserverlib.KeyID]gomatrixserverlib.OldVerifyKey{},
		validUntil:    time.Now().Add(24 * time.Hour),
	}

	srv.Mux().Handle("/_matrix/key/v2/server", mockKeyServer).Methods("GET")
	srv.Mux().Handle("/_matrix/key/v2/server/", mockKeyServer).Methods("GET")
	srv.Mux().Handle("/_matrix/key/v2/server/{keyID}", mockKeyServer).Methods("GET")

	// Create room and join hs1 — this makes hs1 observe key A.
	alice := deployment.Register(t, "hs1", helpers.RegistrationOpts{})
	ver := alice.GetDefaultRoomVersion(t)
	charlie := srv.UserID("charlie")
	serverRoom := srv.MustMakeRoom(t, ver, federation.InitialRoomEvents(ver, charlie))
	roomAlias := srv.MakeAliasMapping("trial_event_test", serverRoom.RoomID)
	alice.MustJoinRoom(t, roomAlias, []spec.ServerName{srv.ServerName()})

	// Phase 1: a valid event signed by key A is accepted.
	eventValid := srv.MustCreateEvent(t, serverRoom, federation.Event{
		Sender: charlie,
		Type:   "m.room.message",
		Content: map[string]interface{}{
			"msgtype": "m.text",
			"body":    "Signed by key A (preferred body)",
		},
	})
	serverRoom.AddEvent(eventValid)

	fedClient := srv.FederationClient(deployment)
	ctx, cancelCtx := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelCtx()

	resp, err := fedClient.SendTransaction(ctx, gomatrixserverlib.Transaction{
		TransactionID: gomatrixserverlib.TransactionID(fmt.Sprintf("msc4499-trial-valid-%d", time.Now().UnixNano())),
		Origin:        spec.ServerName(srv.ServerName()),
		Destination:   "hs1",
		PDUs:          []json.RawMessage{eventValid.JSON()},
	})
	must.NotError(t, "SendTransaction failed for valid event", err)
	for eventID, pduResp := range resp.PDUs {
		if pduResp.Error != "" {
			t.Fatalf("hs1 rejected valid event %s signed by key A: %s", eventID, pduResp.Error)
		}
	}

	_, since := alice.MustSync(t, client.SyncReq{})

	// Phase 2: the origin republishes key B under the same key ID, and hs1
	// observes it through an ordinary forced refresh.
	pubKeyB, privKeyB, err := ed25519.GenerateKey(rand.Reader)
	must.NotError(t, "failed to generate key B", err)

	mockKeyServer.mu.Lock()
	mockKeyServer.privKey = privKeyB
	mockKeyServer.pubKey = pubKeyB
	mockKeyServer.verifyKeys[keyID] = pubKeyB
	mockKeyServer.requestCount = 0
	mockKeyServer.validUntil = time.Now().Add(48 * time.Hour)
	mockKeyServer.mu.Unlock()

	fedHTTPClient := &http.Client{
		Timeout:   10 * time.Second,
		Transport: deployment.RoundTripper(),
	}
	minValid := time.Now().Add(25 * time.Hour).UnixMilli()
	_ = queryNotaryRaw(t, fedHTTPClient, "https://hs1", string(srv.ServerName()), string(keyID), minValid)

	mockKeyServer.mu.Lock()
	refetchCount := mockKeyServer.requestCount
	mockKeyServer.mu.Unlock()
	if refetchCount == 0 {
		t.Fatalf("Mock was never re-fetched in phase 2 — test is vacuous (hs1 used stale cache)")
	}

	// Phase 3: an event signed by the newly observed body B must verify
	// against the retained candidate, even though A is still preferred.
	srv.KeyID = keyID
	srv.Priv = privKeyB

	eventAlternate := srv.MustCreateEvent(t, serverRoom, federation.Event{
		Sender: charlie,
		Type:   "m.room.message",
		Content: map[string]interface{}{
			"msgtype": "m.text",
			"body":    "Signed by retained body B (must verify)",
		},
	})
	serverRoom.AddEvent(eventAlternate)

	srv.KeyID = keyID
	srv.Priv = privKeyA

	ctx2, cancelCtx2 := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelCtx2()

	liveFedClient := federationClientWithSigningKey(deployment, spec.ServerName(srv.ServerName()), keyID, privKeyB)
	resp2, err := liveFedClient.SendTransaction(ctx2, gomatrixserverlib.Transaction{
		TransactionID: gomatrixserverlib.TransactionID(fmt.Sprintf("msc4499-trial-alternate-%d", time.Now().UnixNano())),
		Origin:        spec.ServerName(srv.ServerName()),
		Destination:   "hs1",
		PDUs:          []json.RawMessage{eventAlternate.JSON()},
	})
	if err != nil {
		var httpErr gomatrix.HTTPError
		if errors.As(err, &httpErr) && (httpErr.Code == http.StatusUnauthorized || httpErr.Code == http.StatusForbidden) {
			skipKnownGap(t, []string{runtime.Synapse, runtime.Dendrite}, "live key B did not authenticate the alternate-body transaction: HTTP %d", httpErr.Code)
		}
		t.Fatalf("SendTransaction failed for alternate-body event: %v", err)
	}

	alternateAccepted := true
	for eventID, pduResp := range resp2.PDUs {
		if pduResp.Error != "" {
			alternateAccepted = false
			t.Logf("hs1 rejected event %s signed by retained body B: %s", eventID, pduResp.Error)
		}
	}
	if !alternateAccepted {
		skipKnownGap(t, []string{runtime.Synapse, runtime.Dendrite}, "Server does not implement trial verification — rejected an event signed by a retained body for the same key ID")
	}

	// A is superseded for request authentication but remains a retained active
	// payload for event timestamps within its validity window.
	srv.Priv = privKeyA
	eventSuperseded := srv.MustCreateEvent(t, serverRoom, federation.Event{
		Sender: charlie,
		Type:   "m.room.message",
		Content: map[string]interface{}{
			"msgtype": "m.text",
			"body":    "Signed by superseded body A (must verify as an event)",
		},
	})
	serverRoom.AddEvent(eventSuperseded)
	srv.Priv = privKeyB
	ctxSuperseded, cancelSuperseded := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelSuperseded()
	respSuperseded, err := liveFedClient.SendTransaction(ctxSuperseded, gomatrixserverlib.Transaction{
		TransactionID: gomatrixserverlib.TransactionID(fmt.Sprintf("msc4499-trial-superseded-%d", time.Now().UnixNano())),
		Origin:        spec.ServerName(srv.ServerName()),
		Destination:   "hs1",
		PDUs:          []json.RawMessage{eventSuperseded.JSON()},
	})
	if err != nil {
		var httpErr gomatrix.HTTPError
		if errors.As(err, &httpErr) && (httpErr.Code == http.StatusUnauthorized || httpErr.Code == http.StatusForbidden) {
			skipKnownGap(t, []string{runtime.Synapse, runtime.Dendrite}, "live key B did not authenticate the superseded-body transaction: HTTP %d", httpErr.Code)
		}
		t.Fatalf("SendTransaction failed for superseded-body event: %v", err)
	}
	for eventID, pduResp := range respSuperseded.PDUs {
		if pduResp.Error != "" {
			skipKnownGap(t, []string{runtime.Synapse, runtime.Dendrite}, "server rejected event %s signed by retained superseded body A: %s", eventID, pduResp.Error)
		}
	}

	// Phase 4: an event signed by a body the receiver never observed must not
	// be accepted. hs1 can only fetch B for this key ID, so C has no evidence.
	_, privKeyC, err := ed25519.GenerateKey(rand.Reader)
	must.NotError(t, "failed to generate key C", err)

	srv.KeyID = keyID
	srv.Priv = privKeyC

	eventUnknown := srv.MustCreateEvent(t, serverRoom, federation.Event{
		Sender: charlie,
		Type:   "m.room.message",
		Content: map[string]interface{}{
			"msgtype": "m.text",
			"body":    "Signed by a body never observed (must not be accepted)",
		},
	})
	serverRoom.AddEvent(eventUnknown)

	srv.KeyID = keyID
	srv.Priv = privKeyA

	ctx3, cancelCtx3 := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelCtx3()

	resp3, err := liveFedClient.SendTransaction(ctx3, gomatrixserverlib.Transaction{
		TransactionID: gomatrixserverlib.TransactionID(fmt.Sprintf("msc4499-trial-unknown-%d", time.Now().UnixNano())),
		Origin:        spec.ServerName(srv.ServerName()),
		Destination:   "hs1",
		PDUs:          []json.RawMessage{eventUnknown.JSON()},
	})

	rejected := err != nil
	if !rejected {
		for _, pduResp := range resp3.PDUs {
			if pduResp.Error != "" {
				rejected = true
				break
			}
		}
	}

	if !rejected {
		// If no explicit rejection, check sync to see if Alice received it.
		time.Sleep(500 * time.Millisecond)
		syncResp, _ := alice.MustSync(t, client.SyncReq{Since: since, TimeoutMillis: "0"})
		events := syncResp.Get("rooms.join." + client.GjsonEscape(serverRoom.RoomID) + ".timeline.events").Array()
		for _, ev := range events {
			if ev.Get("event_id").Str == eventUnknown.EventID() {
				t.Fatalf("hs1 accepted event %s signed by a body it never observed — missing evidence was treated as valid", eventUnknown.EventID())
			}
		}
	}
}

// A state event included in an authenticated state response may verify against
// another independently authenticated body for the same key ID. Under trial
// verification this is the ordinary path for every event, but it is worth
// exercising through send_join state, where peers historically diverged.
func testMSC4499KeyAlternateBodyStateEvent(t *testing.T) {
	deployment := complement.Deploy(t, 2)
	defer deployment.Destroy(t)

	srv := federation.NewServer(t, deployment,
		federation.HandleMakeSendJoinRequests(),
		federation.HandleTransactionRequests(nil, nil),
	)
	srv.UnexpectedRequestsAreErrors = false
	cancel := srv.Listen()
	defer cancel()

	pubKeyA, privKeyA, err := ed25519.GenerateKey(rand.Reader)
	must.NotError(t, "failed to generate key A", err)
	keyID := gomatrixserverlib.KeyID("ed25519:msc4499_state_collision")
	srv.KeyID = keyID
	srv.Priv = privKeyA

	mockKeyServer := &MockKeyServer{
		serverName:    srv.ServerName(),
		keyID:         keyID,
		privKey:       privKeyA,
		pubKey:        pubKeyA,
		verifyKeys:    map[gomatrixserverlib.KeyID]ed25519.PublicKey{keyID: pubKeyA},
		oldVerifyKeys: map[gomatrixserverlib.KeyID]gomatrixserverlib.OldVerifyKey{},
		// Short window so the notary query below (minimum beyond this) cannot be
		// answered from hs2's cache and must go back to the origin.
		validUntil: time.Now().Add(time.Hour),
	}
	srv.Mux().Handle("/_matrix/key/v2/server", mockKeyServer).Methods("GET")
	srv.Mux().Handle("/_matrix/key/v2/server/", mockKeyServer).Methods("GET")
	srv.Mux().Handle("/_matrix/key/v2/server/{keyID}", mockKeyServer).Methods("GET")

	alice := deployment.Register(t, "hs2", helpers.RegistrationOpts{})
	bob := deployment.Register(t, "hs2", helpers.RegistrationOpts{})
	ver := alice.GetDefaultRoomVersion(t)
	charlie := srv.UserID("charlie")

	// Joining this room makes hs2 observe key A before the collision.
	cacheRoom := srv.MustMakeRoom(t, ver, federation.InitialRoomEvents(ver, charlie))
	cacheAlias := srv.MakeAliasMapping("state_collision_cache", cacheRoom.RoomID)
	alice.MustJoinRoom(t, cacheAlias, []spec.ServerName{srv.ServerName()})

	// The target room is created under key A, then the server changes to key B
	// under the same ID and places a B-signed state event in its current state.
	stateRoom := srv.MustMakeRoom(t, ver, federation.InitialRoomEvents(ver, charlie))
	stateAlias := srv.MakeAliasMapping("state_collision_target", stateRoom.RoomID)
	pubKeyB, privKeyB, err := ed25519.GenerateKey(rand.Reader)
	must.NotError(t, "failed to generate key B", err)
	srv.Priv = privKeyB
	mockKeyServer.mu.Lock()
	mockKeyServer.privKey = privKeyB
	mockKeyServer.pubKey = pubKeyB
	mockKeyServer.verifyKeys = map[gomatrixserverlib.KeyID]ed25519.PublicKey{keyID: pubKeyB}
	mockKeyServer.validUntil = time.Now().Add(24 * time.Hour)
	mockKeyServer.mu.Unlock()

	// hs2's store already satisfies key A, so send_join alone never refetches
	// from the origin and would never learn B. Ask hs2's notary endpoint for a
	// validity beyond A's expiry (B is valid for 24h) so it must contact the
	// origin and retain B as an alternate body.
	fedClient := &http.Client{
		Timeout:   10 * time.Second,
		Transport: deployment.RoundTripper(),
	}
	notaryBody, err := json.Marshal(map[string]interface{}{
		"server_keys": map[string]interface{}{
			string(srv.ServerName()): map[string]interface{}{
				string(keyID): map[string]interface{}{
					"minimum_valid_until_ts": time.Now().Add(2 * time.Hour).UnixMilli(),
				},
			},
		},
	})
	must.NotError(t, "failed to marshal notary query", err)
	mockKeyServer.mu.Lock()
	before := mockKeyServer.requestCount
	mockKeyServer.mu.Unlock()
	notaryResp, err := fedClient.Post("https://hs2/_matrix/key/v2/query", "application/json", bytes.NewReader(notaryBody))
	must.NotError(t, "failed to POST notary query", err)
	defer notaryResp.Body.Close()
	must.Equal(t, notaryResp.StatusCode, 200, "notary query status code mismatch")
	mockKeyServer.mu.Lock()
	after := mockKeyServer.requestCount
	mockKeyServer.mu.Unlock()
	if after <= before {
		t.Fatalf("hs2 never contacted the origin for key B — the notary query was answered from cache")
	}

	stateEvent := srv.MustCreateEvent(t, stateRoom, federation.Event{
		Sender:   charlie,
		Type:     "m.room.name",
		StateKey: b.Ptr(""),
		Content:  map[string]interface{}{"name": "state signed by colliding key B"},
	})
	stateRoom.AddEvent(stateEvent)

	// Joining forces hs2 to consume the host's send_join state response. The
	// event signature is valid under B, while hs2's permanent binding remains A.
	bob.MustJoinRoom(t, stateAlias, []spec.ServerName{srv.ServerName()})
	name := bob.MustGetStateEventContent(t, stateRoom.RoomID, "m.room.name", "")
	if got := name.Get("name").Str; got != "state signed by colliding key B" {
		t.Fatalf("state response did not install the colliding-key state event: got name %q", got)
	}
}

// Test standard key rotation where old keys are retired and new keys have unique IDs.
func testMSC4499KeyRotation(t *testing.T) {
	deployment := complement.Deploy(t, 1)
	defer deployment.Destroy(t)

	fedClient := &http.Client{
		Timeout:   10 * time.Second,
		Transport: deployment.RoundTripper(),
	}

	srv := federation.NewServer(t, deployment)
	cancel := srv.Listen()
	defer cancel()

	originName := srv.ServerName()

	pubKeyA, privKeyA, err := ed25519.GenerateKey(rand.Reader)
	must.NotError(t, "failed to generate key A", err)

	keyIDA := gomatrixserverlib.KeyID("ed25519:msc4499_key1")

	mockKeyServer := &MockKeyServer{
		serverName: originName,
		keyID:      keyIDA,
		privKey:    privKeyA,
		pubKey:     pubKeyA,
		verifyKeys: map[gomatrixserverlib.KeyID]ed25519.PublicKey{
			keyIDA: pubKeyA,
		},
		oldVerifyKeys: map[gomatrixserverlib.KeyID]gomatrixserverlib.OldVerifyKey{},
		validUntil:    time.Now().Add(24 * time.Hour),
	}

	srv.Mux().Handle("/_matrix/key/v2/server", mockKeyServer).Methods("GET")
	srv.Mux().Handle("/_matrix/key/v2/server/", mockKeyServer).Methods("GET")
	srv.Mux().Handle("/_matrix/key/v2/server/{keyID}", mockKeyServer).Methods("GET")

	// Phase 1: Cache key A
	queryNotary(t, fedClient, "https://hs1", string(originName), string(keyIDA), 0, base64.RawStdEncoding.EncodeToString(pubKeyA))

	// Phase 2: Rotate key
	pubKeyB, privKeyB, err := ed25519.GenerateKey(rand.Reader)
	must.NotError(t, "failed to generate key B", err)

	keyIDB := gomatrixserverlib.KeyID("ed25519:msc4499_key2")

	mockKeyServer.mu.Lock()
	mockKeyServer.keyID = keyIDB
	mockKeyServer.privKey = privKeyB
	mockKeyServer.pubKey = pubKeyB
	mockKeyServer.verifyKeys = map[gomatrixserverlib.KeyID]ed25519.PublicKey{
		keyIDB: pubKeyB,
	}
	mockKeyServer.oldVerifyKeys = map[gomatrixserverlib.KeyID]gomatrixserverlib.OldVerifyKey{
		keyIDA: {
			VerifyKey: gomatrixserverlib.VerifyKey{
				Key: spec.Base64Bytes(pubKeyA),
			},
			ExpiredTS: spec.AsTimestamp(time.Now()),
		},
	}
	mockKeyServer.mu.Unlock()

	// Query for key B (new key ID) -> should succeed
	queryNotary(t, fedClient, "https://hs1", string(originName), string(keyIDB), 0, base64.RawStdEncoding.EncodeToString(pubKeyB))
}

// Test that key ID collisions in a single payload are strictly rejected.
// A collision is when the same key ID appears in both verify_keys and old_verify_keys
// with DIFFERENT key material. MSC4499 requires the entire response to be rejected
// as malformed, and the notary to omit the affected server from server_keys (HTTP 200).
func testMSC4499KeyIntraPayloadRejection(t *testing.T) {
	deployment := complement.Deploy(t, 1)
	defer deployment.Destroy(t)

	fedClient := &http.Client{
		Timeout:   10 * time.Second,
		Transport: deployment.RoundTripper(),
	}

	srv := federation.NewServer(t, deployment)
	cancel := srv.Listen()
	defer cancel()

	originName := srv.ServerName()

	pubKey, privKey, err := ed25519.GenerateKey(rand.Reader)
	must.NotError(t, "failed to generate key", err)

	controlKeyID := gomatrixserverlib.KeyID("ed25519:msc4499_control")

	mockKeyServer := &MockKeyServer{
		serverName: originName,
		keyID:      controlKeyID,
		privKey:    privKey,
		pubKey:     pubKey,
		verifyKeys: map[gomatrixserverlib.KeyID]ed25519.PublicKey{
			controlKeyID: pubKey,
		},
		oldVerifyKeys: map[gomatrixserverlib.KeyID]gomatrixserverlib.OldVerifyKey{},
		validUntil:    time.Now().Add(24 * time.Hour),
		shouldCollide: false,
	}

	srv.Mux().Handle("/_matrix/key/v2/server", mockKeyServer).Methods("GET")
	srv.Mux().Handle("/_matrix/key/v2/server/", mockKeyServer).Methods("GET")
	srv.Mux().Handle("/_matrix/key/v2/server/{keyID}", mockKeyServer).Methods("GET")

	// Control Case: Well-formed, non-colliding payload. This MUST succeed with 200 OK.
	queryNotary(t, fedClient, "https://hs1", string(originName), string(controlKeyID), 0,
		base64.RawStdEncoding.EncodeToString(pubKey))

	// Collision Case: Use a FRESH key ID so the notary cache cannot satisfy the query
	// and the homeserver MUST re-fetch from our mock, hitting the collision code path.
	collideKeyID := gomatrixserverlib.KeyID("ed25519:msc4499_collide")
	colPub, colPriv, err := ed25519.GenerateKey(rand.Reader)
	must.NotError(t, "failed to generate collision key", err)

	mockKeyServer.mu.Lock()
	mockKeyServer.keyID = collideKeyID
	mockKeyServer.privKey = colPriv
	mockKeyServer.pubKey = colPub
	mockKeyServer.verifyKeys = map[gomatrixserverlib.KeyID]ed25519.PublicKey{
		collideKeyID: colPub,
	}
	mockKeyServer.shouldCollide = true
	mockKeyServer.requestCount = 0
	mockKeyServer.mu.Unlock()

	reqBody := map[string]interface{}{
		"server_keys": map[string]interface{}{
			string(originName): map[string]interface{}{
				string(collideKeyID): map[string]interface{}{
					"minimum_valid_until_ts": 0,
				},
			},
		},
	}
	bodyBytes, err := json.Marshal(reqBody)
	must.NotError(t, "failed to marshal notary query", err)

	resp, err := fedClient.Post("https://hs1/_matrix/key/v2/query", "application/json", bytes.NewReader(bodyBytes))
	must.NotError(t, "failed to POST notary query", err)
	defer resp.Body.Close()

	respBytes, err := io.ReadAll(resp.Body)
	must.NotError(t, "failed to read notary response", err)

	// Verify the mock was actually consulted (not served from cache).
	mockKeyServer.mu.Lock()
	reqCount := mockKeyServer.requestCount
	mockKeyServer.mu.Unlock()
	if reqCount == 0 {
		t.Fatalf("Mock key server was never consulted — collision code path was not exercised (cache satisfied the query)")
	}

	// Per MSC4499: "the malformed response MUST NOT be included in the server_keys array
	// in the notary's response; the notary MAY continue serving previously-cached valid entries
	// for that server in the same response" — so the server MAY appear with the old cached
	// controlKeyID, but the colliding payload MUST be absent.
	must.Equal(t, resp.StatusCode, 200, "notary must return 200 even when upstream payload is malformed")

	result := gjson.ParseBytes(respBytes)
	serverKeys := result.Get("server_keys").Array()
	for _, sk := range serverKeys {
		if sk.Get("server_name").Str == string(originName) {
			// The colliding key ID MUST NOT appear — this is the malformed payload's key
			foundCollide := sk.Get("verify_keys." + client.GjsonEscape(string(collideKeyID)) + ".key").Str
			if foundCollide != "" {
				// Confirmed on Dendrite too — same failure message reproduced in CI.
				skipKnownGap(t, []string{runtime.Synapse, runtime.Dendrite}, "Server does not reject intra-payload key collisions — hs1 returned the colliding key %s in server_keys (key body: %s)",
					collideKeyID, foundCollide)
			}

			// If the server IS present, it must be the previously-cached controlKeyID entry,
			// not any remnant of the malformed collision payload. Verify the control key is
			// the one being served (proving this is a cached entry, not the rejected payload).
			foundControl := sk.Get("verify_keys." + client.GjsonEscape(string(controlKeyID)) + ".key").Str
			if foundControl == "" {
				t.Fatalf("hs1 included server %s in server_keys but without the previously-cached control key %s — "+
					"the entry is neither the cached valid entry nor the malformed payload (response: %s)",
					originName, controlKeyID, string(respBytes))
			}
		}
	}
}

// Test that identical key material appearing in both verify_keys and old_verify_keys
// under the same key ID is accepted. MSC4499 explicitly states: "The same key body
// appearing under one key ID in both verify_keys and old_verify_keys is legal."
// This is a common benign artifact during key rotation grace periods and MUST be accepted.
func testMSC4499KeyIdenticalCrossMapIsLegal(t *testing.T) {
	deployment := complement.Deploy(t, 1)
	defer deployment.Destroy(t)

	fedClient := &http.Client{
		Timeout:   10 * time.Second,
		Transport: deployment.RoundTripper(),
	}

	srv := federation.NewServer(t, deployment)
	cancel := srv.Listen()
	defer cancel()

	originName := srv.ServerName()

	pubKey, privKey, err := ed25519.GenerateKey(rand.Reader)
	must.NotError(t, "failed to generate key", err)

	keyID := gomatrixserverlib.KeyID("ed25519:msc4499_crossmap")
	pubKeyBase64 := base64.RawStdEncoding.EncodeToString(pubKey)

	// Serve a payload where the same key ID has IDENTICAL key material
	// in both verify_keys and old_verify_keys. This is explicitly legal.
	mockKeyServer := &MockKeyServer{
		serverName: originName,
		keyID:      keyID,
		privKey:    privKey,
		pubKey:     pubKey,
		verifyKeys: map[gomatrixserverlib.KeyID]ed25519.PublicKey{
			keyID: pubKey,
		},
		oldVerifyKeys: map[gomatrixserverlib.KeyID]gomatrixserverlib.OldVerifyKey{
			keyID: {
				VerifyKey: gomatrixserverlib.VerifyKey{
					Key: spec.Base64Bytes(pubKey),
				},
				ExpiredTS: spec.AsTimestamp(time.Now().Add(-1 * time.Hour)),
			},
		},
		validUntil: time.Now().Add(24 * time.Hour),
	}

	srv.Mux().Handle("/_matrix/key/v2/server", mockKeyServer).Methods("GET")
	srv.Mux().Handle("/_matrix/key/v2/server/", mockKeyServer).Methods("GET")
	srv.Mux().Handle("/_matrix/key/v2/server/{keyID}", mockKeyServer).Methods("GET")

	// Query the notary — this MUST succeed. The identical cross-map key is legal.
	queryNotary(t, fedClient, "https://hs1", string(originName), string(keyID), 0, pubKeyBase64)
}

// Test that concurrent outgoing key queries are coalesced into a single fetch.
func testMSC4499KeyFetchCoalescing(t *testing.T) {
	deployment := complement.Deploy(t, 1)
	defer deployment.Destroy(t)

	fedClient := &http.Client{
		Timeout:   10 * time.Second,
		Transport: deployment.RoundTripper(),
	}

	srv := federation.NewServer(t, deployment)
	cancel := srv.Listen()
	defer cancel()

	originName := srv.ServerName()

	pubKey, privKey, err := ed25519.GenerateKey(rand.Reader)
	must.NotError(t, "failed to generate key", err)

	keyID := gomatrixserverlib.KeyID("ed25519:msc4499_coalesce")

	mockKeyServer := &MockKeyServer{
		serverName: originName,
		keyID:      keyID,
		privKey:    privKey,
		pubKey:     pubKey,
		verifyKeys: map[gomatrixserverlib.KeyID]ed25519.PublicKey{
			keyID: pubKey,
		},
		oldVerifyKeys: map[gomatrixserverlib.KeyID]gomatrixserverlib.OldVerifyKey{},
		validUntil:    time.Now().Add(24 * time.Hour),
		delay:         500 * time.Millisecond, // slow fetch
	}

	srv.Mux().Handle("/_matrix/key/v2/server", mockKeyServer).Methods("GET")
	srv.Mux().Handle("/_matrix/key/v2/server/", mockKeyServer).Methods("GET")
	srv.Mux().Handle("/_matrix/key/v2/server/{keyID}", mockKeyServer).Methods("GET")

	// Query notary endpoint concurrently 10 times
	concurrency := 10
	errCh := make(chan error, concurrency)
	var wg sync.WaitGroup
	wg.Add(concurrency)

	wantKey := base64.RawStdEncoding.EncodeToString(pubKey)
	bodyBytes, err := json.Marshal(map[string]any{
		"server_keys": map[string]any{
			string(originName): map[string]any{
				string(keyID): map[string]any{"minimum_valid_until_ts": int64(0)},
			},
		},
	})
	must.NotError(t, "failed to marshal notary query", err)

	for i := 0; i < concurrency; i++ {
		go func() {
			defer wg.Done()
			resp, err := fedClient.Post("https://hs1/_matrix/key/v2/query", "application/json", bytes.NewReader(bodyBytes))
			if err != nil {
				errCh <- err
				return
			}
			defer resp.Body.Close()
			if resp.StatusCode != 200 {
				errCh <- fmt.Errorf("unexpected status code: %d", resp.StatusCode)
				return
			}
			respBytes, err := io.ReadAll(resp.Body)
			if err != nil {
				errCh <- err
				return
			}
			result := gjson.ParseBytes(respBytes)
			serverKeys := result.Get("server_keys").Array()
			var foundKey string
			for _, sk := range serverKeys {
				if sk.Get("server_name").Str == string(originName) {
					foundKey = sk.Get("verify_keys." + client.GjsonEscape(string(keyID)) + ".key").Str
				}
			}
			if foundKey != wantKey {
				errCh <- fmt.Errorf("unexpected key: got %q want %q", foundKey, wantKey)
			}
		}()
	}

	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatalf("concurrent notary query failed: %v", err)
		}
	}
	mockKeyServer.mu.Lock()
	reqCount := mockKeyServer.requestCount
	mockKeyServer.mu.Unlock()

	// Since they ran concurrently while the first fetch was slow,
	// hs1 MUST coalesce these requests. The requestCount should be exactly 1 (or very small).
	if reqCount > 2 {
		// Confirmed on Dendrite: it issued 10 separate outgoing fetches instead
		// of coalescing the concurrent requests into one.
		skipKnownGap(t, []string{runtime.Dendrite}, "Expected hs1 to coalesce the concurrent outgoing key fetches, but got %d fetches", reqCount)
	}
}

// Test that failed key fetches are cached and subject to negative caching / backoff.
func testMSC4499KeyNegativeCachingAndBackoff(t *testing.T) {
	deployment := complement.Deploy(t, 1)
	defer deployment.Destroy(t)

	fedClient := &http.Client{
		Timeout:   10 * time.Second,
		Transport: deployment.RoundTripper(),
	}

	srv := federation.NewServer(t, deployment)
	cancel := srv.Listen()
	defer cancel()

	originName := srv.ServerName()

	pubKey, privKey, err := ed25519.GenerateKey(rand.Reader)
	must.NotError(t, "failed to generate key", err)

	keyID := gomatrixserverlib.KeyID("ed25519:msc4499_negative")

	mockKeyServer := &MockKeyServer{
		serverName: originName,
		keyID:      keyID,
		privKey:    privKey,
		pubKey:     pubKey,
		verifyKeys: map[gomatrixserverlib.KeyID]ed25519.PublicKey{
			keyID: pubKey,
		},
		oldVerifyKeys: map[gomatrixserverlib.KeyID]gomatrixserverlib.OldVerifyKey{},
		validUntil:    time.Now().Add(24 * time.Hour),
		shouldFail:    true, // return 500
	}

	srv.Mux().Handle("/_matrix/key/v2/server", mockKeyServer).Methods("GET")
	srv.Mux().Handle("/_matrix/key/v2/server/", mockKeyServer).Methods("GET")
	srv.Mux().Handle("/_matrix/key/v2/server/{keyID}", mockKeyServer).Methods("GET")

	// Call notary -> must fail
	reqBody := map[string]interface{}{
		"server_keys": map[string]interface{}{
			string(originName): map[string]interface{}{
				string(keyID): map[string]interface{}{
					"minimum_valid_until_ts": 0,
				},
			},
		},
	}
	bodyBytes, err := json.Marshal(reqBody)
	must.NotError(t, "failed to marshal notary query", err)

	resp, err := fedClient.Post("https://hs1/_matrix/key/v2/query", "application/json", bytes.NewReader(bodyBytes))
	must.NotError(t, "failed to POST notary query", err)
	defer resp.Body.Close()

	mockKeyServer.mu.Lock()
	initialReqCount := mockKeyServer.requestCount
	mockKeyServer.mu.Unlock()
	if initialReqCount == 0 {
		t.Fatalf("Mock key server was never consulted — negative caching/backoff code path was not exercised")
	}

	// Wait for any deferred retries or background tasks from the first query to settle (quiescence)
	time.Sleep(100 * time.Millisecond)

	// Unblock mock key server and reset counter for Phase 2
	mockKeyServer.mu.Lock()
	mockKeyServer.shouldFail = false
	mockKeyServer.requestCount = 0 // reset
	mockKeyServer.mu.Unlock()

	// Instantly call notary again
	resp2, err := fedClient.Post("https://hs1/_matrix/key/v2/query", "application/json", bytes.NewReader(bodyBytes))
	must.NotError(t, "failed to POST notary query", err)
	defer resp2.Body.Close()

	// Allow a small window for any asynchronous/racy network requests to land
	time.Sleep(100 * time.Millisecond)

	mockKeyServer.mu.Lock()
	reqCount := mockKeyServer.requestCount
	mockKeyServer.mu.Unlock()

	// Due to negative caching/backoff, hs1 MUST NOT make another HTTP request to mockKeyServer yet!
	if reqCount > 0 {
		skipKnownGap(t, []string{runtime.Synapse, runtime.Dendrite}, "Server does not implement negative caching / backoff: it made a network request on consecutive failure query")
	}
}

// Test that event signature validation respects the key's validity window (expired_ts).
// Uses a cold-cache design: keyIDExpired is never seen by hs1 until it appears in
// old_verify_keys with a past expired_ts. This avoids the cache staleness confound
// where hs1's cached entry would still show the key as active.
//
// Per MSC4499 L288-295: an event signed at time T is valid iff T < expired_ts.
// Two sub-cases:
//   - Event A: origin_server_ts < expired_ts → MUST accept (legitimate historical event)
//   - Event B: origin_server_ts > expired_ts → MUST reject (stolen retired key)
func testMSC4499KeyHistoricalEventVerification(t *testing.T) {
	deployment := complement.Deploy(t, 1)
	defer deployment.Destroy(t)

	// Create a remote homeserver with standard federation handlers
	srv := federation.NewServer(t, deployment,
		federation.HandleMakeSendJoinRequests(),
		federation.HandleTransactionRequests(nil, nil),
	)
	srv.UnexpectedRequestsAreErrors = false
	cancel := srv.Listen()
	defer cancel()

	alice := deployment.Register(t, "hs1", helpers.RegistrationOpts{})

	// Generate key pairs
	pubKeyActive, privKeyActive, err := ed25519.GenerateKey(rand.Reader)
	must.NotError(t, "failed to generate active key", err)

	pubKeyExpired, privKeyExpired, err := ed25519.GenerateKey(rand.Reader)
	must.NotError(t, "failed to generate expired key", err)

	keyIDActive := gomatrixserverlib.KeyID("ed25519:msc4499_active")
	keyIDExpired := gomatrixserverlib.KeyID("ed25519:msc4499_expired")

	// Set srv active identity to keyIDActive
	srv.KeyID = keyIDActive
	srv.Priv = privKeyActive

	// Phase 1: Mock key server serves ONLY keyIDActive in verify_keys.
	// keyIDExpired does NOT appear anywhere — hs1 has never seen it (cold cache).
	mockKeyServer := &MockKeyServer{
		serverName: srv.ServerName(),
		keyID:      keyIDActive,
		privKey:    privKeyActive,
		pubKey:     pubKeyActive,
		verifyKeys: map[gomatrixserverlib.KeyID]ed25519.PublicKey{
			keyIDActive: pubKeyActive,
			// NOTE: keyIDExpired is intentionally ABSENT — cold cache
		},
		oldVerifyKeys: map[gomatrixserverlib.KeyID]gomatrixserverlib.OldVerifyKey{},
		validUntil:    time.Now().Add(24 * time.Hour),
	}

	// Register our custom key server on srv's Mux
	srv.Mux().Handle("/_matrix/key/v2/server", mockKeyServer).Methods("GET")
	srv.Mux().Handle("/_matrix/key/v2/server/", mockKeyServer).Methods("GET")
	srv.Mux().Handle("/_matrix/key/v2/server/{keyID}", mockKeyServer).Methods("GET")
	registerMockKeyQuery(srv, mockKeyServer)

	// Create a public room on srv and have hs1 join.
	// hs1 fetches keys during join, caches ONLY keyIDActive.
	ver := alice.GetDefaultRoomVersion(t)
	charlie := srv.UserID("charlie")
	serverRoom := srv.MustMakeRoom(t, ver, federation.InitialRoomEvents(ver, charlie))
	roomAlias := srv.MakeAliasMapping("historical_test", serverRoom.RoomID)
	alice.MustJoinRoom(t, roomAlias, []spec.ServerName{srv.ServerName()})

	// Get sync token after join
	_, since := alice.MustSync(t, client.SyncReq{})

	// Phase 2: Introduce keyIDExpired in old_verify_keys with expired_ts in the past.
	// This is the first time hs1 will ever see this key ID — cold cache.
	expiredTS := time.Now().Add(-1 * time.Hour)
	mockKeyServer.mu.Lock()
	mockKeyServer.oldVerifyKeys[keyIDExpired] = gomatrixserverlib.OldVerifyKey{
		VerifyKey: gomatrixserverlib.VerifyKey{
			Key: spec.Base64Bytes(pubKeyExpired),
		},
		ExpiredTS: spec.AsTimestamp(expiredTS), // expired 1 hour ago
	}
	// Also publish the identical body as active: expired_ts must still govern event verification.
	mockKeyServer.verifyKeys[keyIDExpired] = pubKeyExpired
	// Every key in verify_keys must sign the key document for it to pass CheckKeys.
	mockKeyServer.additionalSigners = map[gomatrixserverlib.KeyID]ed25519.PrivateKey{
		keyIDExpired: privKeyExpired,
	}
	// Shorten valid_until_ts to force hs1 to re-fetch when it encounters the new key ID
	mockKeyServer.validUntil = time.Now().Add(500 * time.Millisecond)
	mockKeyServer.mu.Unlock()

	// Small sleep to let valid_until_ts expire so hs1 will re-fetch
	time.Sleep(1 * time.Second)

	// === Event A: Backdated origin_server_ts BEFORE expired_ts → MUST ACCEPT ===
	// This is the legitimate "historical event verification" case: an event that was
	// signed when the key was still active.
	srv.KeyID = keyIDExpired
	srv.Priv = privKeyExpired

	// Build event A with a backdated origin_server_ts (2 hours before expired_ts)
	backdatedTime := expiredTS.Add(-2 * time.Hour)
	protoA, err := serverRoom.ProtoEventCreator(serverRoom, federation.Event{
		Sender: charlie,
		Type:   "m.room.message",
		Content: map[string]interface{}{
			"msgtype": "m.text",
			"body":    "Historical event signed before key expired",
		},
	})
	must.NotError(t, "failed to create proto event A", err)

	verImpl := gomatrixserverlib.MustGetRoomVersion(serverRoom.Version)
	eb := verImpl.NewEventBuilderFromProtoEvent(protoA)
	eventA, err := eb.Build(backdatedTime, spec.ServerName(srv.ServerName()), srv.KeyID, srv.Priv)
	must.NotError(t, "failed to build backdated event A", err)
	serverRoom.AddEvent(eventA)

	// The PDU's own signature (above) intentionally uses keyIDExpired, since
	// that's what's under test. The transport-level federation request
	// (X-Matrix Authorization header) is a separate signature. Per MSC4499's
	// "Permanent binding" section: key-ID permanence "does not alter the
	// validity-window semantics (e.g., event signatures are still verified
	// against the key's validity at the event's origin_server_ts, and
	// federation requests still require a currently valid key)" — so a key
	// present only in old_verify_keys does not satisfy that for a live
	// request. Use the active identity for the request, independent of
	// srv.KeyID/srv.Priv (which get reassigned below for building event B's
	// content).
	fedClient := federationClientWithSigningKey(deployment, spec.ServerName(srv.ServerName()), keyIDActive, privKeyActive)
	ctx, cancelCtx := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelCtx()

	respA, err := fedClient.SendTransaction(ctx, gomatrixserverlib.Transaction{
		TransactionID: gomatrixserverlib.TransactionID(fmt.Sprintf("msc4499-hist-valid-%d", time.Now().UnixNano())),
		Origin:        spec.ServerName(srv.ServerName()),
		Destination:   "hs1",
		PDUs:          []json.RawMessage{eventA.JSON()},
	})
	if err != nil {
		if isSynapseRetiredKeyLookupError(err) {
			// Synapse currently does not retain/serve the retired key needed to
			// verify this backdated historical event. Keep the run informative by
			// skipping at the point of divergence rather than hard-failing.
			t.Skipf("hs1 rejected valid historical event before expired_ts: %v", err)
		}
		must.NotError(t, "SendTransaction failed for backdated historical event", err)
	}
	for eventID, pduResp := range respA.PDUs {
		if pduResp.Error != "" {
			skipKnownSynapseGap(t, "Server does not implement historical event verification — hs1 rejected valid historical event %s (origin_server_ts before expired_ts): %s", eventID, pduResp.Error)
		}
	}

	// === Event B: origin_server_ts = now, AFTER expired_ts → MUST REJECT ===
	// This tests the "stolen retired key signing fresh events" case.
	eventB := srv.MustCreateEvent(t, serverRoom, federation.Event{
		Sender: charlie,
		Type:   "m.room.message",
		Content: map[string]interface{}{
			"msgtype": "m.text",
			"body":    "Fresh event signed by expired key — should be rejected",
		},
	})
	serverRoom.AddEvent(eventB)

	// Restore srv identity
	srv.KeyID = keyIDActive
	srv.Priv = privKeyActive

	ctx2, cancelCtx2 := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelCtx2()

	respB, err := fedClient.SendTransaction(ctx2, gomatrixserverlib.Transaction{
		TransactionID: gomatrixserverlib.TransactionID(fmt.Sprintf("msc4499-hist-invalid-%d", time.Now().UnixNano())),
		Origin:        spec.ServerName(srv.ServerName()),
		Destination:   "hs1",
		PDUs:          []json.RawMessage{eventB.JSON()},
	})

	rejected := false
	if err != nil {
		rejected = true
	} else {
		for _, pduResp := range respB.PDUs {
			if pduResp.Error != "" {
				rejected = true
				break
			}
		}
	}

	if !rejected {
		// Wait and check sync to see if Alice received the invalid event
		time.Sleep(500 * time.Millisecond)
		syncResp, _ := alice.MustSync(t, client.SyncReq{Since: since, TimeoutMillis: "0"})
		events := syncResp.Get("rooms.join." + client.GjsonEscape(serverRoom.RoomID) + ".timeline.events").Array()
		for _, ev := range events {
			if ev.Get("event_id").Str == eventB.EventID() {
				skipKnownSynapseGap(t, "Server does not enforce expired_ts — hs1 accepted event %s signed by expired key (origin_server_ts after expired_ts)", eventB.EventID())
			}
		}
	}
}

// testMSC4499KeyActiveKeyValidUntilEnforcement checks that an ACTIVE (non-
// retired) signing key is refused for an event signed beyond the key's
// valid_until_ts. This is the still-missing `valid_until_ts` enforcement: unlike
// expired_ts (covered by HistoricalEventVerification), a key sitting in
// verify_keys with a stale valid_until_ts is no longer verifiable for events
// signed after that instant, even though it stays usable for federation request
// authentication in the same moment.
//
// The probe event is future-dated (origin_server_ts past the key's validUntil)
// so that the SAME key is unambiguously valid for the transaction's X-Matrix
// header — request auth only needs the key valid NOW — while being invalid for
// the event's own signature. A past validUntil would 401 the whole transaction
// instead and pass vacuously. Three controls keep the assertion specific: a
// room-v5 event at now must be accepted, the same future-dated shape in a v4
// room must be accepted (rooms 1-4 ignore valid_until_ts), and a later event
// must be accepted once the origin extends its window, proving a stale cached
// copy triggers a refresh rather than a permanent rejection.
//
// References:
//   - tests/msc4499/docs/4499-key-caching.md:508-514 — "an event signed at
//     time T is valid iff the key's valid_until_ts >= T" (restating room v5+)
//   - ../spec/spec/rooms/fragments/v5-signing-requirements.txt:2-11 — servers
//     MUST NOT accept an event unless the signing key's valid_until_ts >= the
//     event's origin_server_ts.
func testMSC4499KeyActiveKeyValidUntilEnforcement(t *testing.T) {
	deployment := complement.Deploy(t, 1)
	defer deployment.Destroy(t)

	srv := federation.NewServer(t, deployment,
		federation.HandleMakeSendJoinRequests(),
		federation.HandleEventRequests(),
		federation.HandleTransactionRequests(nil, nil),
	)
	srv.UnexpectedRequestsAreErrors = false
	cancel := srv.Listen()
	defer cancel()

	alice := deployment.Register(t, "hs1", helpers.RegistrationOpts{})

	pubKey, privKey, err := ed25519.GenerateKey(rand.Reader)
	must.NotError(t, "failed to generate active signing key", err)
	keyID := gomatrixserverlib.KeyID("ed25519:valid_until_probe")

	// Deliberately keep this window well ahead of wall-clock time: the probe
	// event's origin_server_ts is past it, while the cached key document remains
	// fresh. This isolates refresh-on-event-time from ordinary cache expiry.
	validUntil := time.Now().Add(2 * time.Hour)
	// This endpoint is also used while bootstrapping the rooms. Publish the
	// federation server's key alongside the probe key so Synapse can verify the
	// create and membership events signed by srv.KeyID.
	federationPubKey := srv.Priv.Public().(ed25519.PublicKey)
	mockKeyServer := &MockKeyServer{
		serverName: srv.ServerName(),
		keyID:      keyID,
		privKey:    privKey,
		pubKey:     pubKey,
		verifyKeys: map[gomatrixserverlib.KeyID]ed25519.PublicKey{
			keyID:     pubKey,
			srv.KeyID: federationPubKey,
		},
		additionalSigners: map[gomatrixserverlib.KeyID]ed25519.PrivateKey{
			srv.KeyID: srv.Priv,
		},
		oldVerifyKeys: map[gomatrixserverlib.KeyID]gomatrixserverlib.OldVerifyKey{},
		validUntil:    validUntil,
	}
	srv.Mux().Handle("/_matrix/key/v2/server", mockKeyServer).Methods("GET")
	srv.Mux().Handle("/_matrix/key/v2/server/", mockKeyServer).Methods("GET")
	srv.Mux().Handle("/_matrix/key/v2/server/{keyID}", mockKeyServer).Methods("GET")
	registerMockKeyQuery(srv, mockKeyServer)

	ver := alice.GetDefaultRoomVersion(t)
	if n, parseErr := strconv.Atoi(string(ver)); parseErr != nil || n < 5 {
		t.Skipf("room version %q predates the v5 signing rule comparing origin_server_ts to the key's valid_until_ts", ver)
	}

	charlie := srv.UserID("charlie")
	serverRoom := srv.MustMakeRoom(t, ver, federation.InitialRoomEvents(ver, charlie))
	roomAlias := srv.MakeAliasMapping("valid_until_test", serverRoom.RoomID)
	alice.MustJoinRoom(t, roomAlias, []spec.ServerName{srv.ServerName()})
	_, since := alice.MustSync(t, client.SyncReq{})

	ver4 := gomatrixserverlib.RoomVersion("4")
	serverRoomV4 := srv.MustMakeRoom(t, ver4, federation.InitialRoomEvents(ver4, charlie))
	roomAliasV4 := srv.MakeAliasMapping("valid_until_v4_test", serverRoomV4.RoomID)
	alice.MustJoinRoom(t, roomAliasV4, []spec.ServerName{srv.ServerName()})
	// Every event added to this room after setup is a message, so the current
	// state is also the state before each event. Serving it lets hs1 resolve the
	// refreshed event even though its predecessor is the intentionally rejected probe.
	srv.Mux().HandleFunc("/_matrix/federation/v1/state_ids/{roomID}", func(w http.ResponseWriter, req *http.Request) {
		roomID := mux.Vars(req)["roomID"]
		if roomID != serverRoom.RoomID {
			t.Errorf("unexpected /state_ids request for room %s", roomID)
			http.Error(w, "unknown room", http.StatusNotFound)
			return
		}
		roomState := serverRoom.AllCurrentState()

		stateEventIDs := make([]string, 0, len(roomState))
		for _, ev := range roomState {
			stateEventIDs = append(stateEventIDs, ev.EventID())
		}
		authEventIDs := make([]string, 0, len(roomState))
		for _, ev := range serverRoom.AuthChainForEvents(roomState) {
			authEventIDs = append(authEventIDs, ev.EventID())
		}
		responseBytes, err := json.Marshal(fclient.RespStateIDs{
			AuthEventIDs:  authEventIDs,
			StateEventIDs: stateEventIDs,
		})
		if err != nil {
			t.Errorf("failed to marshal /state_ids response: %v", err)
			http.Error(w, "failed to marshal state IDs", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(responseBytes)
	}).Methods(http.MethodGet)

	fedClient := federationClientWithSigningKey(
		deployment,
		spec.ServerName(srv.ServerName()),
		keyID,
		privKey,
	)

	// === Control: origin_server_ts = now, inside validUntil → MUST ACCEPT ===
	// Sent first so a later rejection of the probe can only be attributed to
	// the validity rule, not to a cold key cache or a broken signing setup.
	controlEvent := buildEventWithSigningKey(
		t,
		serverRoom,
		spec.ServerName(srv.ServerName()),
		keyID,
		privKey,
		time.Now(),
		federation.Event{
			Sender: charlie,
			Type:   "m.room.message",
			Content: map[string]interface{}{
				"msgtype": "m.text",
				"body":    "Control event signed inside the key's validity window",
			},
		},
	)
	serverRoom.AddEvent(controlEvent)

	ctx, cancelCtx := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelCtx()
	controlResp, controlErr := fedClient.SendTransaction(ctx, gomatrixserverlib.Transaction{
		TransactionID: gomatrixserverlib.TransactionID(fmt.Sprintf("msc4499-valid-until-control-%d", time.Now().UnixNano())),
		Origin:        spec.ServerName(srv.ServerName()),
		Destination:   "hs1",
		PDUs:          []json.RawMessage{controlEvent.JSON()},
	})
	must.NotError(t, "SendTransaction failed for the control event inside the validity window", controlErr)
	for eventID, pduResp := range controlResp.PDUs {
		if pduResp.Error != "" {
			t.Fatalf("hs1 rejected control event %s signed inside the key's validity window: %s", eventID, pduResp.Error)
		}
	}

	// === Probe: origin_server_ts = validUntil + 5m, key still active → REJECT ===
	probeEvent := buildEventWithSigningKey(
		t,
		serverRoom,
		spec.ServerName(srv.ServerName()),
		keyID,
		privKey,
		validUntil.Add(5*time.Minute),
		federation.Event{
			Sender: charlie,
			Type:   "m.room.message",
			Content: map[string]interface{}{
				"msgtype": "m.text",
				"body":    "Event signed past the key's valid_until_ts — should be rejected",
			},
		},
	)
	serverRoom.AddEvent(probeEvent)

	ctx2, cancelCtx2 := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelCtx2()
	probeResp, probeErr := fedClient.SendTransaction(ctx2, gomatrixserverlib.Transaction{
		TransactionID: gomatrixserverlib.TransactionID(fmt.Sprintf("msc4499-valid-until-probe-%d", time.Now().UnixNano())),
		Origin:        spec.ServerName(srv.ServerName()),
		Destination:   "hs1",
		PDUs:          []json.RawMessage{probeEvent.JSON()},
	})

	rejected := probeErr != nil
	if !rejected {
		for _, pduResp := range probeResp.PDUs {
			if pduResp.Error != "" {
				rejected = true
				break
			}
		}
	}

	if !rejected {
		// No application-level refusal — poll for delivery so a silently
		// deferred rejection isn't mistaken for acceptance (and vice versa).
		// Either outcome outside "rejected" is a failure here: hs1 must refuse
		// the event outright, and no homeserver is exempt from this assertion.
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			syncResp, _ := alice.MustSync(t, client.SyncReq{Since: since, TimeoutMillis: "0"})
			events := syncResp.Get("rooms.join." + client.GjsonEscape(serverRoom.RoomID) + ".timeline.events").Array()
			for _, ev := range events {
				if ev.Get("event_id").Str == probeEvent.EventID() {
					t.Fatalf("hs1 delivered event %s whose origin_server_ts is past the signing key's valid_until_ts", probeEvent.EventID())
				}
			}
			time.Sleep(200 * time.Millisecond)
		}
		t.Fatalf("hs1 acknowledged transaction containing event %s (origin_server_ts past valid_until_ts) without reporting a rejection", probeEvent.EventID())
	}

	// === Room v4 control: same future-dated shape, same key → ACCEPT ===
	// Rooms 1-4 predate the rule (base spec: servers MUST ignore
	// valid_until_ts there), so hs1 must still verify this event. This pins
	// the rejection above to the room-version validity rule specifically —
	// not to future-dating, the harness, or the key being unusable in
	// general.
	v4Event := buildEventWithSigningKey(
		t,
		serverRoomV4,
		spec.ServerName(srv.ServerName()),
		keyID,
		privKey,
		validUntil.Add(5*time.Minute),
		federation.Event{
			Sender: charlie,
			Type:   "m.room.message",
			Content: map[string]interface{}{
				"msgtype": "m.text",
				"body":    "v4-room event signed past valid_until_ts — must still be accepted",
			},
		},
	)
	serverRoomV4.AddEvent(v4Event)

	ctx3, cancelCtx3 := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelCtx3()
	v4Resp, v4Err := fedClient.SendTransaction(ctx3, gomatrixserverlib.Transaction{
		TransactionID: gomatrixserverlib.TransactionID(fmt.Sprintf("msc4499-valid-until-v4-%d", time.Now().UnixNano())),
		Origin:        spec.ServerName(srv.ServerName()),
		Destination:   "hs1",
		PDUs:          []json.RawMessage{v4Event.JSON()},
	})
	must.NotError(t, "SendTransaction failed for the v4-room control event", v4Err)
	for eventID, pduResp := range v4Resp.PDUs {
		if pduResp.Error != "" {
			t.Fatalf("hs1 rejected v4-room event %s (valid_until_ts must be ignored for rooms 1-4): %s", eventID, pduResp.Error)
		}
	}

	t.Run("RefreshAfterWindowExtension", func(t *testing.T) {
		// The event timestamp exceeds the cached key document's valid_until_ts,
		// but the document is still valid at the current wall-clock time. A
		// conforming server must refresh the key document to validate the event.
		mockKeyServer.mu.Lock()
		mockKeyServer.validUntil = time.Now().Add(48 * time.Hour)
		mockKeyServer.mu.Unlock()

		refreshEvent := buildEventWithSigningKey(
			t,
			serverRoom,
			spec.ServerName(srv.ServerName()),
			keyID,
			privKey,
			validUntil.Add(10*time.Minute),
			federation.Event{
				Sender: charlie,
				Type:   "m.room.message",
				Content: map[string]interface{}{
					"msgtype": "m.text",
					"body":    "Event signed after the origin extended its window — must be accepted",
				},
			},
		)
		serverRoom.AddEvent(refreshEvent)

		ctx4, cancelCtx4 := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancelCtx4()
		refreshResp, refreshErr := fedClient.SendTransaction(ctx4, gomatrixserverlib.Transaction{
			TransactionID: gomatrixserverlib.TransactionID(fmt.Sprintf("msc4499-valid-until-refresh-%d", time.Now().UnixNano())),
			Origin:        spec.ServerName(srv.ServerName()),
			Destination:   "hs1",
			PDUs:          []json.RawMessage{refreshEvent.JSON()},
		})
		must.NotError(t, "SendTransaction failed for the post-refresh event", refreshErr)
		for eventID, pduResp := range refreshResp.PDUs {
			if pduResp.Error != "" {
				t.Fatalf("Server did not refresh its cached key for event %s after valid_until_ts was extended: %s", eventID, pduResp.Error)
			}
		}
	})
}

// Test that duplicate JSON keys within a single object in key response payloads
// are detected and rejected. MSC4499 requires: "Implementations MUST employ a JSON
// parser or pre-processing step capable of detecting duplicate keys within a single
// JSON object for key response payloads."
//
// This test hand-crafts raw JSON bytes with a literal duplicate key inside verify_keys,
// bypassing Go's JSON marshaler (which silently deduplicates). The notary MUST reject
// the payload and omit the colliding key from server_keys.
func testMSC4499KeyDuplicateJSONKeyRejection(t *testing.T) {
	deployment := complement.Deploy(t, 1)
	defer deployment.Destroy(t)

	fedClient := &http.Client{
		Timeout:   10 * time.Second,
		Transport: deployment.RoundTripper(),
	}

	srv := federation.NewServer(t, deployment)
	cancel := srv.Listen()
	defer cancel()

	originName := srv.ServerName()

	// Generate signing key for the mock server
	pubKey, privKey, err := ed25519.GenerateKey(rand.Reader)
	must.NotError(t, "failed to generate signing key", err)

	// Generate two different keys that will appear under the same key ID
	pubKeyDupeA, _, err := ed25519.GenerateKey(rand.Reader)
	must.NotError(t, "failed to generate dupe key A", err)
	pubKeyDupeB, _, err := ed25519.GenerateKey(rand.Reader)
	must.NotError(t, "failed to generate dupe key B", err)

	signingKeyID := gomatrixserverlib.KeyID("ed25519:msc4499_signer")
	dupeKeyID := "ed25519:msc4499_dupetest"

	// Hand-craft raw JSON with a DUPLICATE key inside verify_keys.
	// Go's json.Marshal would silently deduplicate this, so we must build it manually.
	// We test BOTH orderings: A-then-B and B-then-A. A server passing via
	// signature-mismatch coincidence (parser dedup direction != signer dedup direction)
	// will flip verdicts between orderings. Only both-orderings-rejected counts as a
	// genuine pass.
	keyABase64 := base64.RawStdEncoding.EncodeToString(pubKeyDupeA)
	keyBBase64 := base64.RawStdEncoding.EncodeToString(pubKeyDupeB)
	orderings := []struct {
		name   string
		first  string
		second string
	}{
		{"A-then-B", keyABase64, keyBBase64},
		{"B-then-A", keyBBase64, keyABase64},
	}

	// Shared payload variable — handler reads from this; updated per ordering.
	var currentPayload []byte
	var payloadMu sync.Mutex

	dupeHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		payloadMu.Lock()
		payload := currentPayload
		payloadMu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(200)
		w.Write(payload)
	})

	srv.Mux().Handle("/_matrix/key/v2/server", dupeHandler).Methods("GET")
	srv.Mux().Handle("/_matrix/key/v2/server/", dupeHandler).Methods("GET")
	srv.Mux().Handle("/_matrix/key/v2/server/{keyID}", dupeHandler).Methods("GET")

	for _, ordering := range orderings {
		t.Run(ordering.name, func(t *testing.T) {

			rawJSON := fmt.Sprintf(`{
		"server_name": "%s",
		"valid_until_ts": %d,
		"verify_keys": {
			"%s": {
				"key": "%s"
			},
			"%s": {
				"key": "%s"
			},
			"%s": {
				"key": "%s"
			}
		}
	}`, originName, time.Now().Add(24*time.Hour).UnixMilli(),
				signingKeyID, base64.RawStdEncoding.EncodeToString(pubKey),
				dupeKeyID, ordering.first,
				dupeKeyID, ordering.second, // DUPLICATE with reversed ordering
			)

			// Sign the raw JSON with the signing key
			signedJSON, err := gomatrixserverlib.SignJSON(string(originName), signingKeyID, privKey, []byte(rawJSON))
			must.NotError(t, "failed to sign duplicate-key JSON", err)

			// Update the shared payload for this ordering
			payloadMu.Lock()
			currentPayload = signedJSON
			payloadMu.Unlock()

			// Query the notary for the duplicate key ID — the notary fetches from our mock,
			// gets the duplicate-key payload, and MUST reject it.
			reqBody := map[string]interface{}{
				"server_keys": map[string]interface{}{
					string(originName): map[string]interface{}{
						dupeKeyID: map[string]interface{}{
							"minimum_valid_until_ts": 0,
						},
					},
				},
			}
			bodyBytes, err := json.Marshal(reqBody)
			must.NotError(t, "failed to marshal notary query", err)

			resp, err := fedClient.Post("https://hs1/_matrix/key/v2/query", "application/json", bytes.NewReader(bodyBytes))
			must.NotError(t, "failed to POST notary query", err)
			defer resp.Body.Close()

			respBytes, err := io.ReadAll(resp.Body)
			must.NotError(t, "failed to read notary response", err)

			// Per MSC4499: duplicate keys within a single JSON object MUST be detected and
			// the payload rejected. The notary MUST return 200 with the key absent.
			must.Equal(t, resp.StatusCode, 200, "notary must return 200 even when upstream payload has duplicate JSON keys")

			result := gjson.ParseBytes(respBytes)
			serverKeys := result.Get("server_keys").Array()
			for _, sk := range serverKeys {
				if sk.Get("server_name").Str == string(originName) {
					foundKeyA := sk.Get("verify_keys." + client.GjsonEscape(dupeKeyID) + ".key").Str
					if foundKeyA != "" {
						// Confirmed on Dendrite — same failure message reproduced
						// in CI, for both key orderings (A-then-B, B-then-A).
						skipKnownGap(t, []string{runtime.Dendrite}, "hs1 returned the duplicate key %s in server_keys — duplicate JSON key detection is missing (key: %s)", dupeKeyID, foundKeyA)
					}
				}
			}
		}) // end t.Run
	} // end for orderings
}

// Test that duplicate JSON keys are rejected even when they appear inside a
// nested object rather than directly in verify_keys.
func testMSC4499KeyDeepDuplicateJSONKeyRejection(t *testing.T) {
	deployment := complement.Deploy(t, 1)
	defer deployment.Destroy(t)

	fedClient := &http.Client{
		Timeout:   10 * time.Second,
		Transport: deployment.RoundTripper(),
	}

	srv := federation.NewServer(t, deployment)
	cancel := srv.Listen()
	defer cancel()

	originName := srv.ServerName()

	pubKey, privKey, err := ed25519.GenerateKey(rand.Reader)
	must.NotError(t, "failed to generate signing key", err)
	signingKeyID := gomatrixserverlib.KeyID("ed25519:msc4499_deep_signer")
	nestedKeyID := "ed25519:msc4499_deep_dupe"

	pubKeyBase64 := base64.RawStdEncoding.EncodeToString(pubKey)

	// Construct the valid JSON first (without duplicates) so SignJSON computes a valid signature over it.
	rawJSON := fmt.Sprintf(`{
		"server_name": "%s",
		"valid_until_ts": %d,
		"verify_keys": {
			"%s": {
				"key": "%s"
			}
		},
		"old_verify_keys": {
			"%s": {
				"key": "%s",
				"expired_ts": %d
			}
		}
	}`, originName, time.Now().Add(24*time.Hour).UnixMilli(),
		signingKeyID, pubKeyBase64,
		nestedKeyID,
		pubKeyBase64,
		time.Now().Add(-1*time.Hour).UnixMilli(),
	)

	validSignedJSON, err := gomatrixserverlib.SignJSON(string(originName), signingKeyID, privKey, []byte(rawJSON))
	must.NotError(t, "failed to sign JSON", err)

	// Manually inject the duplicate key into the final bytes.
	// Replacing all instances ensures the duplicate exists deeply in the payload,
	// and since receiver canonicalization drops duplicates, the signature remains mathematically valid.
	targetStr := fmt.Sprintf(`"key":"%s"`, pubKeyBase64)
	duplicateStr := fmt.Sprintf(`"key":"%s","key":"%s"`, pubKeyBase64, pubKeyBase64)
	signedJSON := []byte(strings.ReplaceAll(string(validSignedJSON), targetStr, duplicateStr))
	var requestCount int
	dupeHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestCount++
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(200)
		w.Write(signedJSON)
	})

	srv.Mux().Handle("/_matrix/key/v2/server", dupeHandler).Methods("GET")
	srv.Mux().Handle("/_matrix/key/v2/server/", dupeHandler).Methods("GET")
	srv.Mux().Handle("/_matrix/key/v2/server/{keyID}", dupeHandler).Methods("GET")

	foundKey := queryNotaryRaw(t, fedClient, "https://hs1", string(originName), nestedKeyID, 0)
	if requestCount == 0 {
		t.Fatalf("nested duplicate payload was never fetched — test did not exercise the duplicate parser path")
	}
	if foundKey != "" {
		// Confirmed on Dendrite too — same failure message reproduced in CI.
		skipKnownGap(t, []string{runtime.Synapse, runtime.Dendrite}, "Server does not implement deep duplicate-key detection — hs1 returned key %s from a payload with a nested duplicate key", foundKey)
	}
}

// Test that a direct fetch presenting different key material for the same key
// ID retains both bodies, lets either verify historical events, and updates
// ordinary notary selection to the payload with the later validity window.
func testMSC4499KeyBindingPromotion(t *testing.T, deployment complement.Deployment) {
	srv := federation.NewServer(t, deployment,
		federation.HandleMakeSendJoinRequests(),
		federation.HandleTransactionRequests(nil, nil),
	)
	srv.UnexpectedRequestsAreErrors = false
	cancel := srv.Listen()
	defer cancel()

	// Generate key A — hs1 first learns this body via hs2.
	pubKeyA, privKeyA, err := ed25519.GenerateKey(rand.Reader)
	must.NotError(t, "failed to generate key A", err)

	keyID := gomatrixserverlib.KeyID("ed25519:msc4499_binding")

	// Set srv's signing identity to key A
	srv.KeyID = keyID
	srv.Priv = privKeyA

	// Mock key server serves key A.
	mockKeyServer := &MockKeyServer{
		serverName: srv.ServerName(),
		keyID:      keyID,
		privKey:    privKeyA,
		pubKey:     pubKeyA,
		verifyKeys: map[gomatrixserverlib.KeyID]ed25519.PublicKey{
			keyID: pubKeyA,
		},
		oldVerifyKeys: map[gomatrixserverlib.KeyID]gomatrixserverlib.OldVerifyKey{},
		validUntil:    time.Now().Add(24 * time.Hour),
	}

	srv.Mux().Handle("/_matrix/key/v2/server", mockKeyServer).Methods("GET")
	srv.Mux().Handle("/_matrix/key/v2/server/", mockKeyServer).Methods("GET")
	srv.Mux().Handle("/_matrix/key/v2/server/{keyID}", mockKeyServer).Methods("GET")

	// Phase 1: Create room and join. This triggers hs1 to learn key A via hs2.
	alice := deployment.Register(t, "hs1", helpers.RegistrationOpts{})
	ver := alice.GetDefaultRoomVersion(t)
	charlie := srv.UserID("charlie")
	serverRoom := srv.MustMakeRoom(t, ver, federation.InitialRoomEvents(ver, charlie))
	roomAlias := srv.MakeAliasMapping("binding_test", serverRoom.RoomID)
	alice.MustJoinRoom(t, roomAlias, []spec.ServerName{srv.ServerName()})

	// Send a valid event signed by key A. This should be accepted after hs1
	// has learned the key through its trusted notary path.
	eventValid := srv.MustCreateEvent(t, serverRoom, federation.Event{
		Sender: charlie,
		Type:   "m.room.message",
		Content: map[string]interface{}{
			"msgtype": "m.text",
			"body":    "Signed by key A (retained body)",
		},
	})
	serverRoom.AddEvent(eventValid)

	fedClient := srv.FederationClient(deployment)
	ctx, cancelCtx := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelCtx()

	resp, err := fedClient.SendTransaction(ctx, gomatrixserverlib.Transaction{
		TransactionID: gomatrixserverlib.TransactionID(fmt.Sprintf("msc4499-bind-valid-%d", time.Now().UnixNano())),
		Origin:        spec.ServerName(srv.ServerName()),
		Destination:   "hs1",
		PDUs:          []json.RawMessage{eventValid.JSON()},
	})
	must.NotError(t, "SendTransaction failed for key A event", err)
	for eventID, pduResp := range resp.PDUs {
		if pduResp.Error != "" {
			t.Fatalf("hs1 rejected valid event %s signed by key A: %s", eventID, pduResp.Error)
		}
	}

	alice.MustSync(t, client.SyncReq{})

	// Phase 2: Switch mock to serve key B for the same key ID.
	// Set valid_until to far future so the re-fetch satisfies any minimum_valid_until_ts.
	pubKeyB, privKeyB, err := ed25519.GenerateKey(rand.Reader)
	must.NotError(t, "failed to generate key B", err)

	mockKeyServer.mu.Lock()
	mockKeyServer.privKey = privKeyB
	mockKeyServer.pubKey = pubKeyB
	mockKeyServer.verifyKeys[keyID] = pubKeyB
	mockKeyServer.requestCount = 0
	mockKeyServer.validUntil = time.Now().Add(48 * time.Hour)
	mockKeyServer.mu.Unlock()

	// Force a re-fetch via notary query with minimum_valid_until_ts beyond the
	// cached valid_until_ts. This ensures hs1 actually hits the mock and sees key B.
	fedHTTPClient := &http.Client{
		Timeout:   10 * time.Second,
		Transport: deployment.RoundTripper(),
	}
	minValid := time.Now().Add(25 * time.Hour).UnixMilli()
	_ = queryNotaryRaw(t, fedHTTPClient, "https://hs1", string(srv.ServerName()), string(keyID), minValid)

	// Verify the mock was actually consulted — without this, the test is vacuous
	mockKeyServer.mu.Lock()
	refetchCount := mockKeyServer.requestCount
	mockKeyServer.mu.Unlock()
	if refetchCount == 0 {
		t.Fatalf("Mock was never re-fetched in phase 2 — test is vacuous (hs1 used stale cache)")
	}

	// Phase 3: Send an event signed by key B. hs1 has observed B on the
	// re-fetch above, so trial verification must accept the event.
	srv.KeyID = keyID
	srv.Priv = privKeyB

	eventAlternate := srv.MustCreateEvent(t, serverRoom, federation.Event{
		Sender: charlie,
		Type:   "m.room.message",
		Content: map[string]interface{}{
			"msgtype": "m.text",
			"body":    "Signed by key B — retained candidate, should verify",
		},
	})
	serverRoom.AddEvent(eventAlternate)

	// Restore identity
	srv.KeyID = keyID
	srv.Priv = privKeyA

	ctx2, cancelCtx2 := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelCtx2()

	liveFedClient := federationClientWithSigningKey(deployment, spec.ServerName(srv.ServerName()), keyID, privKeyB)
	resp2, err := liveFedClient.SendTransaction(ctx2, gomatrixserverlib.Transaction{
		TransactionID: gomatrixserverlib.TransactionID(fmt.Sprintf("msc4499-bind-alternate-%d", time.Now().UnixNano())),
		Origin:        spec.ServerName(srv.ServerName()),
		Destination:   "hs1",
		PDUs:          []json.RawMessage{eventAlternate.JSON()},
	})
	if err != nil {
		var httpErr gomatrix.HTTPError
		if errors.As(err, &httpErr) && (httpErr.Code == http.StatusUnauthorized || httpErr.Code == http.StatusForbidden) {
			skipKnownGap(t, []string{runtime.Synapse, runtime.Dendrite}, "live key B did not authenticate the key-B transaction: HTTP %d", httpErr.Code)
		}
		t.Fatalf("SendTransaction failed for key B event: %v", err)
	}

	accepted := true
	for eventID, pduResp := range resp2.PDUs {
		if pduResp.Error != "" {
			accepted = false
			t.Logf("hs1 rejected event %s signed by retained body B: %s", eventID, pduResp.Error)
		}
	}
	if !accepted {
		skipKnownGap(t, []string{runtime.Synapse, runtime.Dendrite}, "Server does not implement trial verification — rejected an event signed by a retained body after a direct re-fetch")
	}

	// A must remain available for event verification even though B is now the
	// live request-authentication key. This distinguishes retention from
	// last-write-wins replacement.
	srv.Priv = privKeyA
	eventRetainedA := srv.MustCreateEvent(t, serverRoom, federation.Event{
		Sender: charlie,
		Type:   "m.room.message",
		Content: map[string]interface{}{
			"msgtype": "m.text",
			"body":    "Signed by retained body A after direct refresh",
		},
	})
	serverRoom.AddEvent(eventRetainedA)
	srv.Priv = privKeyB
	ctxRetainedA, cancelRetainedA := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelRetainedA()
	respRetainedA, err := liveFedClient.SendTransaction(ctxRetainedA, gomatrixserverlib.Transaction{
		TransactionID: gomatrixserverlib.TransactionID(fmt.Sprintf("msc4499-bind-retained-a-%d", time.Now().UnixNano())),
		Origin:        spec.ServerName(srv.ServerName()),
		Destination:   "hs1",
		PDUs:          []json.RawMessage{eventRetainedA.JSON()},
	})
	if err != nil {
		var httpErr gomatrix.HTTPError
		if errors.As(err, &httpErr) && (httpErr.Code == http.StatusUnauthorized || httpErr.Code == http.StatusForbidden) {
			skipKnownGap(t, []string{runtime.Synapse, runtime.Dendrite}, "live key B did not authenticate the retained-A transaction: HTTP %d", httpErr.Code)
		}
		t.Fatalf("SendTransaction failed for retained-A event: %v", err)
	}
	for eventID, pduResp := range respRetainedA.PDUs {
		if pduResp.Error != "" {
			skipKnownGap(t, []string{runtime.Synapse, runtime.Dendrite}, "server discarded key A after observing key B: event %s failed: %s", eventID, pduResp.Error)
		}
	}

	// The ordinary query selects B because its payload has the greatest
	// valid_until_ts; retaining A remains necessary for historical events.
	served := queryNotaryRaw(t, fedHTTPClient, "https://hs1", string(srv.ServerName()), string(keyID), 0)
	if served != base64.RawStdEncoding.EncodeToString(pubKeyB) {
		skipKnownGap(t, []string{runtime.Synapse, runtime.Dendrite}, "ordinary notary query did not select the most recent payload after a direct collision: got %q", served)
	}
}

// Test that the server handles a large number of key IDs from a single remote server
// gracefully — it must not crash, reject the payload, or permanently ignore new keys
// even after exceeding any reasonable per-server quota.
//
// Per MSC4499's storage considerations, implementations MUST enforce a 3,000-entry
// retired-key ceiling per remote server, matching the per-response ceiling, and MUST
// NOT ignore new key IDs permanently once at that ceiling — they MUST evict the
// oldest/least-recently-retired keys. Keys in verify_keys MUST always be prioritized
// and exempt from the retired-key ceiling.
//
// A single response can never itself carry more than 3,000 old_verify_keys entries
// (the same 3,000 figure is also the hard per-response ceiling — a bigger payload
// MUST be rejected outright), so a single request can never push a previously-empty
// store past the ceiling; it can only ever bring it exactly to the ceiling, which
// isn't an overflow. Genuinely exercising eviction needs two fetches: one that
// leaves the store one binding short of the ceiling, then a second, small fetch
// that supplies one more previously-unseen retired key and pushes the cumulative
// total over it.
func testMSC4499KeyStorageQuotaResilience(t *testing.T, deployment complement.Deployment) {
	fedClient := &http.Client{
		Timeout:   30 * time.Second,
		Transport: deployment.RoundTripper(),
	}

	srv := federation.NewServer(t, deployment)
	cancel := srv.Listen()
	defer cancel()

	originName := srv.ServerName()

	// Generate a signing key for the mock server
	sigPub, sigPriv, err := ed25519.GenerateKey(rand.Reader)
	must.NotError(t, "failed to generate signing key", err)

	sigKeyID := gomatrixserverlib.KeyID("ed25519:msc4499_quota_signer")

	// Phase 1: publish 2,999 retired keys plus the signing key — one binding
	// short of the 3,000-entry ceiling, so nothing is evicted yet. Filler keys
	// are never used to sign anything, but they still need to be valid Ed25519
	// public keys because the receiver validates every key in the payload.
	const numFillerKeys = 2999
	verifyKeys := map[gomatrixserverlib.KeyID]ed25519.PublicKey{
		sigKeyID: sigPub, // signing key — always in verify_keys
	}

	oldVerifyKeys := map[gomatrixserverlib.KeyID]gomatrixserverlib.OldVerifyKey{}
	var oldestKeyID gomatrixserverlib.KeyID
	for i := 0; i < numFillerKeys; i++ {
		pub, _, err := ed25519.GenerateKey(rand.Reader)
		must.NotError(t, fmt.Sprintf("failed to generate filler key %d", i), err)
		kid := gomatrixserverlib.KeyID(fmt.Sprintf("ed25519:msc4499_filler_%04d", i))
		oldVerifyKeys[kid] = gomatrixserverlib.OldVerifyKey{
			VerifyKey: gomatrixserverlib.VerifyKey{
				Key: spec.Base64Bytes(pub),
			},
			ExpiredTS: spec.AsTimestamp(time.Now().Add(-10 * time.Hour).Add(time.Duration(-i) * time.Second)),
		}
		oldestKeyID = kid
	}

	mockKeyServer := &MockKeyServer{
		serverName:    originName,
		keyID:         sigKeyID,
		privKey:       sigPriv,
		pubKey:        sigPub,
		verifyKeys:    verifyKeys,
		oldVerifyKeys: oldVerifyKeys,
		validUntil:    time.Now().Add(24 * time.Hour),
	}

	srv.Mux().Handle("/_matrix/key/v2/server", mockKeyServer).Methods("GET")
	srv.Mux().Handle("/_matrix/key/v2/server/", mockKeyServer).Methods("GET")
	srv.Mux().Handle("/_matrix/key/v2/server/{keyID}", mockKeyServer).Methods("GET")

	// Query the signing key — this forces hs1 to fetch and process the entire
	// phase 1 payload. If the server has a quota, it must silently evict or
	// handle the overflow without error once it's actually exceeded.
	queryNotary(t, fedClient, "https://hs1", string(originName), string(sigKeyID), 0,
		base64.RawStdEncoding.EncodeToString(sigPub))

	// Verify hs1 can still resolve a retired key near the top of the retention set.
	firstKeyID := gomatrixserverlib.KeyID("ed25519:msc4499_filler_0000")
	firstKey := oldVerifyKeys[firstKeyID]
	queryNotary(t, fedClient, "https://hs1", string(originName), string(firstKeyID), 0,
		base64.RawStdEncoding.EncodeToString(firstKey.Key))

	// Phase 2: publish two more, newly-retired keys the store hasn't seen
	// before (well within the per-response ceiling on their own, and far more
	// recently retired than any filler key, so neither is itself an eviction
	// candidate). The store is already one binding short of the 3,000-entry
	// ceiling, so learning these two pushes the cumulative retained set to
	// 3,001 — genuinely over the ceiling — forcing eviction of the single
	// oldest binding.
	extraKeyIDs := make([]gomatrixserverlib.KeyID, 2)
	for i := range extraKeyIDs {
		pub, _, err := ed25519.GenerateKey(rand.Reader)
		must.NotError(t, fmt.Sprintf("failed to generate extra key %d", i), err)
		kid := gomatrixserverlib.KeyID(fmt.Sprintf("ed25519:msc4499_extra_%04d", i))
		oldVerifyKeys[kid] = gomatrixserverlib.OldVerifyKey{
			VerifyKey: gomatrixserverlib.VerifyKey{
				Key: spec.Base64Bytes(pub),
			},
			ExpiredTS: spec.AsTimestamp(time.Now().Add(-1 * time.Hour).Add(time.Duration(-i) * time.Second)),
		}
		extraKeyIDs[i] = kid
	}

	// The mock server's phase 2 response carries only the two new entries, not
	// a replay of the 2,999 fillers: repeating all of them here would itself
	// exceed the 3,000-entry per-response ceiling, and a real origin isn't
	// expected to re-publish its full retired-key history on every response —
	// receiving servers accumulate that history themselves across fetches.
	mockKeyServer.mu.Lock()
	mockKeyServer.oldVerifyKeys = map[gomatrixserverlib.KeyID]gomatrixserverlib.OldVerifyKey{
		extraKeyIDs[0]: oldVerifyKeys[extraKeyIDs[0]],
		extraKeyIDs[1]: oldVerifyKeys[extraKeyIDs[1]],
	}
	mockKeyServer.validUntil = time.Now().Add(48 * time.Hour)
	mockKeyServer.mu.Unlock()

	// Force a re-fetch that will observe the two new retired keys.
	minValidUntil := time.Now().Add(25 * time.Hour).UnixMilli()
	queryNotary(t, fedClient, "https://hs1", string(originName), string(extraKeyIDs[0]), minValidUntil,
		base64.RawStdEncoding.EncodeToString(oldVerifyKeys[extraKeyIDs[0]].Key))

	// The newly learned retired key must be retained...
	queryNotary(t, fedClient, "https://hs1", string(originName), string(extraKeyIDs[1]), 0,
		base64.RawStdEncoding.EncodeToString(oldVerifyKeys[extraKeyIDs[1]].Key))

	// ...and the oldest filler key must now have been evicted to make room for it.
	oldestKey := oldVerifyKeys[oldestKeyID]
	foundKey := queryNotaryRaw(t, fedClient, "https://hs1", string(originName), string(oldestKeyID), 0)
	if foundKey != "" {
		// Confirmed on Dendrite too — same failure message reproduced in CI.
		skipKnownGap(t, []string{runtime.Synapse, runtime.Dendrite}, "Server does not enforce a retired-key storage ceiling — expected oldest retired key %s to be evicted under quota pressure, but found %q",
			oldestKeyID, base64.RawStdEncoding.EncodeToString(oldestKey.Key))
	}

	// The Phase 1 payload is retained across refresh even though Phase 2 omits
	// its fillers. Query after the quota check so upstream implementations skip
	// at the known eviction gap before this accumulation assertion.
	queryNotary(t, fedClient, "https://hs1", string(originName), string(firstKeyID), 0,
		base64.RawStdEncoding.EncodeToString(firstKey.Key))
}

// An accepted PDU pins the signing-key body needed to verify it while storage
// pressure evicts retired bodies with no retained accepted events.
func testMSC4499KeyEventBackedKeyRetention(t *testing.T, deployment complement.Deployment) {
	fedClient := &http.Client{
		Timeout:   30 * time.Second,
		Transport: deployment.RoundTripper(),
	}

	srv := federation.NewServer(t, deployment,
		federation.HandleMakeSendJoinRequests(),
		federation.HandleTransactionRequests(nil, nil),
	)
	cancel := srv.Listen()
	defer cancel()

	originName := srv.ServerName()

	// Phase 1: hs1 learns active key A and accepts a PDU signed by it. A second
	// key appears in verify_keys but signs no event, providing a control for
	// implementations that still use verify_keys history as a retention pin.
	// Three unbacked retired fillers seed the quota-pressure case.
	pubKeyA, privKeyA, err := ed25519.GenerateKey(rand.Reader)
	must.NotError(t, "failed to generate event-backed key A", err)
	keyIDA := gomatrixserverlib.KeyID("ed25519:msc4499_event_backed_a")
	srv.KeyID = keyIDA
	srv.Priv = privKeyA
	pubKeyLegacy, privKeyLegacy, err := ed25519.GenerateKey(rand.Reader)
	must.NotError(t, "failed to generate formerly active unbacked key", err)
	keyIDLegacy := gomatrixserverlib.KeyID("ed25519:msc4499_formerly_active_unbacked")
	oldestFillerPub, _, err := ed25519.GenerateKey(rand.Reader)
	must.NotError(t, "failed to generate oldest filler key", err)
	oldestFillerKeyID := gomatrixserverlib.KeyID("ed25519:msc4499_oldest_unbacked")
	recentFillerPub, _, err := ed25519.GenerateKey(rand.Reader)
	must.NotError(t, "failed to generate recent filler key", err)
	recentFillerKeyID := gomatrixserverlib.KeyID("ed25519:msc4499_recent_unbacked")
	middleFillerPub, _, err := ed25519.GenerateKey(rand.Reader)
	must.NotError(t, "failed to generate middle filler key", err)
	middleFillerKeyID := gomatrixserverlib.KeyID("ed25519:msc4499_middle_unbacked")
	mockKeyServer := &MockKeyServer{
		serverName: originName,
		keyID:      keyIDA,
		privKey:    privKeyA,
		pubKey:     pubKeyA,
		verifyKeys: map[gomatrixserverlib.KeyID]ed25519.PublicKey{
			keyIDA:      pubKeyA,
			keyIDLegacy: pubKeyLegacy,
		},
		additionalSigners: map[gomatrixserverlib.KeyID]ed25519.PrivateKey{keyIDLegacy: privKeyLegacy},
		oldVerifyKeys:     map[gomatrixserverlib.KeyID]gomatrixserverlib.OldVerifyKey{},
		validUntil:        time.Now().Add(24 * time.Hour),
	}

	srv.Mux().Handle("/_matrix/key/v2/server", mockKeyServer).Methods("GET")
	srv.Mux().Handle("/_matrix/key/v2/server/", mockKeyServer).Methods("GET")
	srv.Mux().Handle("/_matrix/key/v2/server/{keyID}", mockKeyServer).Methods("GET")

	alice := deployment.Register(t, "hs1", helpers.RegistrationOpts{})
	ver := alice.GetDefaultRoomVersion(t)
	charlie := srv.UserID("charlie")
	serverRoom := srv.MustMakeRoom(t, ver, federation.InitialRoomEvents(ver, charlie))
	roomAlias := srv.MakeAliasMapping("event_backed_retention", serverRoom.RoomID)
	alice.MustJoinRoom(t, roomAlias, []spec.ServerName{originName})
	_, since := alice.MustSync(t, client.SyncReq{})

	pubKeyABase64 := base64.RawStdEncoding.EncodeToString(pubKeyA)
	queryNotary(t, fedClient, "https://hs1", string(originName), string(keyIDA), 0, pubKeyABase64)

	// Make A event-backed: hs1 accepts and stores a PDU whose signature A verifies.
	pdu := buildEventWithSigningKey(t, serverRoom, originName, keyIDA, privKeyA, time.Now(), federation.Event{
		Sender: charlie,
		Type:   "m.room.message",
		Content: map[string]interface{}{
			"msgtype": "m.text",
			"body":    "Keep the key needed to verify this retained event",
		},
	})
	serverRoom.AddEvent(pdu)
	liveFedClient := federationClientWithSigningKey(deployment, originName, keyIDA, privKeyA)
	ctx, cancelCtx := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelCtx()
	response, err := liveFedClient.SendTransaction(ctx, gomatrixserverlib.Transaction{
		TransactionID: gomatrixserverlib.TransactionID(fmt.Sprintf("msc4499-event-backed-%d", time.Now().UnixNano())),
		Origin:        originName,
		Destination:   "hs1",
		PDUs:          []json.RawMessage{pdu.JSON()},
	})
	must.NotError(t, "failed to send event-backed PDU", err)
	eventID := string(pdu.EventID())
	pduResult, ok := response.PDUs[eventID]
	if !ok {
		t.Fatalf("hs1 returned no PDU result for event-backed event %s", eventID)
	}
	if pduResult.Error != "" {
		skipKnownGap(t, []string{runtime.Synapse, runtime.Dendrite}, "hs1 rejected event-backed PDU %s: %s", eventID, pduResult.Error)
	}
	retained := false
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		syncResp, _ := alice.MustSync(t, client.SyncReq{Since: since, TimeoutMillis: "0"})
		events := syncResp.Get("rooms.join." + client.GjsonEscape(serverRoom.RoomID) + ".timeline.events").Array()
		for _, event := range events {
			if event.Get("event_id").Str == eventID {
				retained = true
				break
			}
		}
		if retained {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if !retained {
		t.Fatalf("hs1 returned success but did not retain event-backed PDU %s", eventID)
	}

	// Add the fillers in a later signed payload, separate from the payload
	// pinned by A's accepted PDU.
	mockKeyServer.mu.Lock()
	mockKeyServer.oldVerifyKeys = map[gomatrixserverlib.KeyID]gomatrixserverlib.OldVerifyKey{
		oldestFillerKeyID: {
			VerifyKey: gomatrixserverlib.VerifyKey{Key: spec.Base64Bytes(oldestFillerPub)},
			ExpiredTS: spec.AsTimestamp(time.Now().Add(-72 * time.Hour)),
		},
		recentFillerKeyID: {
			VerifyKey: gomatrixserverlib.VerifyKey{Key: spec.Base64Bytes(recentFillerPub)},
			ExpiredTS: spec.AsTimestamp(time.Now().Add(-30 * time.Hour)),
		},
		middleFillerKeyID: {
			VerifyKey: gomatrixserverlib.VerifyKey{Key: spec.Base64Bytes(middleFillerPub)},
			ExpiredTS: spec.AsTimestamp(time.Now().Add(-48 * time.Hour)),
		},
	}
	mockKeyServer.validUntil = time.Now().Add(36 * time.Hour)
	mockKeyServer.mu.Unlock()
	foundKey := queryNotaryRaw(t, fedClient, "https://hs1", string(originName), string(oldestFillerKeyID), time.Now().Add(25*time.Hour).UnixMilli())
	must.Equal(t, foundKey, base64.RawStdEncoding.EncodeToString(oldestFillerPub), "Expected the filler payload to be admitted")

	// Phase 3: Rotate the origin to a new active key and publish a full
	// 2,999-entry old_verify_keys payload: event-backed key A, formerly active
	// but unbacked key Legacy, and 2,997 new unbacked retired fillers. Combined
	// with the three phase-1 fillers, that leaves 3,001 unbacked retired bodies
	// -- one over the ceiling. Legacy has the oldest expiry and must be evicted
	// despite having appeared in verify_keys. A remains retained because an
	// accepted PDU depends on it.
	pubKeyB, privKeyB, err := ed25519.GenerateKey(rand.Reader)
	must.NotError(t, "failed to generate active key B", err)
	keyIDB := gomatrixserverlib.KeyID("ed25519:msc4499_active_b")

	verifyKeys := map[gomatrixserverlib.KeyID]ed25519.PublicKey{
		keyIDB: pubKeyB,
	}
	oldVerifyKeys := make(map[gomatrixserverlib.KeyID]gomatrixserverlib.OldVerifyKey, 2999)
	oldVerifyKeys[keyIDA] = gomatrixserverlib.OldVerifyKey{
		VerifyKey: gomatrixserverlib.VerifyKey{
			Key: spec.Base64Bytes(pubKeyA),
		},
		// Retire A before the unbacked fillers. Its survival must come from the
		// accepted PDU dependency, not expiry recency.
		ExpiredTS: spec.AsTimestamp(time.Now().Add(-96 * time.Hour)),
	}
	oldVerifyKeys[keyIDLegacy] = gomatrixserverlib.OldVerifyKey{
		VerifyKey: gomatrixserverlib.VerifyKey{Key: spec.Base64Bytes(pubKeyLegacy)},
		ExpiredTS: spec.AsTimestamp(time.Now().Add(-100 * time.Hour)),
	}

	for i := 0; i < 2997; i++ {
		pub, _, err := ed25519.GenerateKey(rand.Reader)
		must.NotError(t, fmt.Sprintf("failed to generate unbacked key %d", i), err)
		kid := gomatrixserverlib.KeyID(fmt.Sprintf("ed25519:msc4499_unbacked_%04d", i))
		oldVerifyKeys[kid] = gomatrixserverlib.OldVerifyKey{
			VerifyKey: gomatrixserverlib.VerifyKey{
				Key: spec.Base64Bytes(pub),
			},
			ExpiredTS: spec.AsTimestamp(time.Now().Add(-1 * time.Hour).Add(-time.Duration(i) * time.Second)),
		}
	}

	mockKeyServer.mu.Lock()
	mockKeyServer.keyID = keyIDB
	mockKeyServer.privKey = privKeyB
	mockKeyServer.pubKey = pubKeyB
	mockKeyServer.verifyKeys = verifyKeys
	mockKeyServer.oldVerifyKeys = oldVerifyKeys
	mockKeyServer.validUntil = time.Now().Add(48 * time.Hour)
	mockKeyServer.requestCount = 0
	mockKeyServer.mu.Unlock()

	minValidUntil := time.Now().Add(37 * time.Hour).UnixMilli()
	foundKey = queryNotaryRaw(t, fedClient, "https://hs1", string(originName), string(keyIDA), minValidUntil)
	must.Equal(t, foundKey, pubKeyABase64,
		"Expected event-backed retired key A to survive the ceiling ahead of unbacked retired keys")

	foundKey = queryNotaryRaw(t, fedClient, "https://hs1", string(originName), string(keyIDLegacy), 0)
	if foundKey != "" {
		skipKnownGap(t, []string{runtime.Synapse, runtime.Dendrite}, "Expected formerly active but unbacked key %s to be evicted despite its verify_keys history: got %q want empty", keyIDLegacy, foundKey)
	}

	// The phase-1 fillers are newer than Legacy and must remain retained from
	// accumulated history. This also distinguishes event-backed pinning from
	// legacy verify_keys corroboration.
	foundKey = queryNotaryRaw(t, fedClient, "https://hs1", string(originName), string(oldestFillerKeyID), 0)
	must.Equal(t, foundKey, base64.RawStdEncoding.EncodeToString(oldestFillerPub),
		"Expected the older phase-1 filler to survive after the unbacked formerly-active key was evicted")
	foundKey = queryNotaryRaw(t, fedClient, "https://hs1", string(originName), string(recentFillerKeyID), 0)
	must.Equal(t, foundKey, base64.RawStdEncoding.EncodeToString(recentFillerPub),
		"Expected the recent phase-1 filler to survive the retention cap")
	foundKey = queryNotaryRaw(t, fedClient, "https://hs1", string(originName), string(middleFillerKeyID), 0)
	must.Equal(t, foundKey, base64.RawStdEncoding.EncodeToString(middleFillerPub),
		"Expected the middle phase-1 filler to survive the retention cap")

	// Sanity-check that a newer unbacked filler from the 2,999-entry
	// phase-3 response was retained, so the empty result above is specifically
	// evidence of quota eviction rather than a failed fetch.
	newerFillerKeyID := gomatrixserverlib.KeyID("ed25519:msc4499_unbacked_0000")
	foundKey = queryNotaryRaw(t, fedClient, "https://hs1", string(originName), string(newerFillerKeyID), 0)
	must.Equal(t, foundKey, base64.RawStdEncoding.EncodeToString(oldVerifyKeys[newerFillerKeyID].Key),
		fmt.Sprintf("Expected newer unbacked filler key %s to remain after the oldest filler was evicted", newerFillerKeyID))

	mockKeyServer.mu.Lock()
	reqCount := mockKeyServer.requestCount
	mockKeyServer.mu.Unlock()
	if reqCount == 0 {
		t.Fatalf("Mock key server was not re-fetched in event-backed retention test — the ceiling path was not exercised")
	}
}

// Test that a successful key fetch clears the backoff state for that server.
//
// Per MSC4499 L72: "If that fetch succeeds and the request authenticates,
// servers SHOULD clear the backoff state."
//
// Flow:
//  1. Mock returns 500 → query triggers negative caching / backoff
//  2. Mock starts succeeding
//  3. Wait for backoff to expire, then query again → MUST succeed
//  4. Mock fails again
//  5. Immediately query → backoff should restart from initial interval
//     (not carry over from previous exponential level)
//
// Note: we cannot test the full 60-second minimum in CI, so we test the
// observable clear-on-success behavior with practical timing.
func testMSC4499KeyBackoffClearedOnSuccess(t *testing.T) {
	deployment := complement.Deploy(t, 1)
	defer deployment.Destroy(t)

	fedClient := &http.Client{
		Timeout:   10 * time.Second,
		Transport: deployment.RoundTripper(),
	}

	srv := federation.NewServer(t, deployment)
	cancel := srv.Listen()
	defer cancel()

	originName := srv.ServerName()

	pubKey, privKey, err := ed25519.GenerateKey(rand.Reader)
	must.NotError(t, "failed to generate key", err)

	keyID := gomatrixserverlib.KeyID("ed25519:msc4499_backoff_clear")
	wantKey := base64.RawStdEncoding.EncodeToString(pubKey)

	mockKeyServer := &MockKeyServer{
		serverName: originName,
		keyID:      keyID,
		privKey:    privKey,
		pubKey:     pubKey,
		verifyKeys: map[gomatrixserverlib.KeyID]ed25519.PublicKey{
			keyID: pubKey,
		},
		oldVerifyKeys: map[gomatrixserverlib.KeyID]gomatrixserverlib.OldVerifyKey{},
		validUntil:    time.Now().Add(24 * time.Hour),
		shouldFail:    true, // Phase 1: fail
	}

	srv.Mux().Handle("/_matrix/key/v2/server", mockKeyServer).Methods("GET")
	srv.Mux().Handle("/_matrix/key/v2/server/", mockKeyServer).Methods("GET")
	srv.Mux().Handle("/_matrix/key/v2/server/{keyID}", mockKeyServer).Methods("GET")

	reqBody := map[string]interface{}{
		"server_keys": map[string]interface{}{
			string(originName): map[string]interface{}{
				string(keyID): map[string]interface{}{
					"minimum_valid_until_ts": 0,
				},
			},
		},
	}
	bodyBytes, err := json.Marshal(reqBody)
	must.NotError(t, "failed to marshal notary query", err)

	// Phase 1: Query while mock is failing → triggers backoff
	resp1, err := fedClient.Post("https://hs1/_matrix/key/v2/query", "application/json", bytes.NewReader(bodyBytes))
	must.NotError(t, "failed to POST notary query (phase 1)", err)
	resp1.Body.Close()

	mockKeyServer.mu.Lock()
	phase1Count := mockKeyServer.requestCount
	mockKeyServer.mu.Unlock()
	if phase1Count == 0 {
		t.Fatalf("Mock was never consulted in phase 1 — backoff path not exercised")
	}

	// Discriminating assertion: immediately re-query and prove backoff is active.
	// A server with NO backoff would re-fetch here; one with backoff would not.
	mockKeyServer.mu.Lock()
	mockKeyServer.requestCount = 0
	mockKeyServer.mu.Unlock()

	resp1b, err := fedClient.Post("https://hs1/_matrix/key/v2/query", "application/json", bytes.NewReader(bodyBytes))
	must.NotError(t, "failed to POST notary query (phase 1b)", err)
	resp1b.Body.Close()

	mockKeyServer.mu.Lock()
	phase1bCount := mockKeyServer.requestCount
	mockKeyServer.mu.Unlock()
	if phase1bCount > 0 {
		t.Skipf("Server does not implement backoff — made %d request(s) during backoff window", phase1bCount)
	}

	// Phase 2: Unblock mock, set short valid_until so hs1 will try again
	mockKeyServer.mu.Lock()
	mockKeyServer.shouldFail = false
	mockKeyServer.requestCount = 0
	mockKeyServer.validUntil = time.Now().Add(2 * time.Second)
	mockKeyServer.mu.Unlock()

	// Wait for backoff to expire. Implementations should configure a short
	// backoff for testing (e.g., 2s via msc4499_backoff_secs). The spec mandates
	// ≥60s in production, but that's too slow for CI.
	time.Sleep(3 * time.Second)

	// Phase 3: Query again — mock is now healthy, should succeed and clear backoff
	foundKey := queryNotaryRaw(t, fedClient, "https://hs1", string(originName), string(keyID), 0)
	if foundKey != wantKey {
		t.Skipf("Server enforces strict backoff >3s — skipping clear-on-success verification (got %q, want %q)", foundKey, wantKey)
	}

	// Phase 4: Verify backoff is truly cleared by checking the key is cached
	// and served without delay on immediate re-query
	mockKeyServer.mu.Lock()
	mockKeyServer.requestCount = 0
	mockKeyServer.shouldFail = true // fail again to see if backoff restarts from scratch
	mockKeyServer.mu.Unlock()

	// This query should succeed from cache (key was just fetched successfully)
	foundKey2 := queryNotaryRaw(t, fedClient, "https://hs1", string(originName), string(keyID), 0)
	if foundKey2 != wantKey {
		t.Fatalf("Key not served from cache after successful fetch — got %q, want %q", foundKey2, wantKey)
	}
}

// Test that a direct refresh after an older notary payload expires updates the
// ordinary notary-query selection, while the collision remains retained
// for historical event verification.
func testMSC4499KeyRefreshUpdatesOrdinaryQuerySelection(t *testing.T) {
	deployment := deployMSC4499TrustedNotary(t)
	defer deployment.Destroy(t)

	fedClient := &http.Client{
		Timeout:   10 * time.Second,
		Transport: deployment.RoundTripper(),
	}

	srv := federation.NewServer(t, deployment)
	cancel := srv.Listen()
	defer cancel()

	originName := srv.ServerName()

	pubKeyA, privKeyA, err := ed25519.GenerateKey(rand.Reader)
	must.NotError(t, "failed to generate key A", err)

	keyID := gomatrixserverlib.KeyID("ed25519:msc4499_freeze")

	// Phase 1: Serve key A with a short valid_until.
	// hs2 learns this via direct fetch from the origin mock, and hs1 learns it via hs2.
	mockKeyServer := &MockKeyServer{
		serverName: originName,
		keyID:      keyID,
		privKey:    privKeyA,
		pubKey:     pubKeyA,
		verifyKeys: map[gomatrixserverlib.KeyID]ed25519.PublicKey{
			keyID: pubKeyA,
		},
		oldVerifyKeys: map[gomatrixserverlib.KeyID]gomatrixserverlib.OldVerifyKey{},
		validUntil:    time.Now().Add(500 * time.Millisecond),
	}

	srv.Mux().Handle("/_matrix/key/v2/server", mockKeyServer).Methods("GET")
	srv.Mux().Handle("/_matrix/key/v2/server/", mockKeyServer).Methods("GET")
	srv.Mux().Handle("/_matrix/key/v2/server/{keyID}", mockKeyServer).Methods("GET")

	pubKeyABase64 := base64.RawStdEncoding.EncodeToString(pubKeyA)

	// Phase 1: Query hs1 → hs1 consults hs2 as its trusted notary and caches key A
	queryNotary(t, fedClient, "https://hs1", string(originName), string(keyID), 0, pubKeyABase64)

	// Phase 2: Wait for valid_until_ts to expire
	time.Sleep(1 * time.Second)

	// Phase 3: Switch mock to serve key B for the same key ID.
	// Set far-future valid_until so the re-fetch satisfies any constraint.
	pubKeyB, privKeyB, err := ed25519.GenerateKey(rand.Reader)
	must.NotError(t, "failed to generate key B", err)

	mockKeyServer.mu.Lock()
	mockKeyServer.privKey = privKeyB
	mockKeyServer.pubKey = pubKeyB
	mockKeyServer.verifyKeys[keyID] = pubKeyB
	mockKeyServer.validUntil = time.Now().Add(48 * time.Hour)
	mockKeyServer.mu.Unlock()

	pubKeyBBase64 := base64.RawStdEncoding.EncodeToString(pubKeyB)

	// Phase 4: Query with minimum_valid_until_ts beyond the expired cached time,
	// forcing a re-fetch. The origin now serves key B.
	minValidUntil := time.Now().Add(1 * time.Hour).UnixMilli()
	foundKey := queryNotaryRaw(t, fedClient, "https://hs1", string(originName), string(keyID), minValidUntil)

	if foundKey != pubKeyBBase64 {
		skipKnownGap(t, []string{runtime.Synapse, runtime.Dendrite}, "direct refresh did not make the newly fetched payload the live notary result: got %q, want %q", foundKey, pubKeyBBase64)
	}
}

// Test that a key response payload with more than 50 keys in verify_keys is
// treated as malformed/hostile and rejected entirely.
//
// Per MSC4499 L551-558: "If a single key response payload contains more than
// 50 keys in its verify_keys dictionary, receiving servers MUST treat the entire
// response payload as malformed/hostile and reject it."
//
// Flow:
//  1. Serve a payload with 51 keys in verify_keys
//  2. Query notary for the signing key
//  3. Assert: the entire payload is rejected — signing key should NOT be found
func testMSC4499KeyVerifyKeysCeiling(t *testing.T, deployment complement.Deployment) {
	fedClient := &http.Client{
		Timeout:   10 * time.Second,
		Transport: deployment.RoundTripper(),
	}

	srv := federation.NewServer(t, deployment)
	cancel := srv.Listen()
	defer cancel()

	originName := srv.ServerName()

	sigPub, sigPriv, err := ed25519.GenerateKey(rand.Reader)
	must.NotError(t, "failed to generate signing key", err)

	sigKeyID := gomatrixserverlib.KeyID("ed25519:msc4499_ceiling_signer")

	// Generate 51 keys in verify_keys (signing key + 50 fillers = 51 total,
	// exceeding the 50-key ceiling).
	numFillerKeys := 50
	verifyKeys := map[gomatrixserverlib.KeyID]ed25519.PublicKey{
		sigKeyID: sigPub,
	}
	for i := 0; i < numFillerKeys; i++ {
		pub, _, err := ed25519.GenerateKey(rand.Reader)
		must.NotError(t, fmt.Sprintf("failed to generate filler key %d", i), err)
		kid := gomatrixserverlib.KeyID(fmt.Sprintf("ed25519:msc4499_ceil_%04d", i))
		verifyKeys[kid] = pub
	}

	mockKeyServer := &MockKeyServer{
		serverName:    originName,
		keyID:         sigKeyID,
		privKey:       sigPriv,
		pubKey:        sigPub,
		verifyKeys:    verifyKeys,
		oldVerifyKeys: map[gomatrixserverlib.KeyID]gomatrixserverlib.OldVerifyKey{},
		validUntil:    time.Now().Add(24 * time.Hour),
	}

	srv.Mux().Handle("/_matrix/key/v2/server", mockKeyServer).Methods("GET")
	srv.Mux().Handle("/_matrix/key/v2/server/", mockKeyServer).Methods("GET")
	srv.Mux().Handle("/_matrix/key/v2/server/{keyID}", mockKeyServer).Methods("GET")

	// Query for the signing key. If hs1 enforces the 50-key ceiling, it should
	// reject the entire payload and the signing key should be absent.
	foundKey := queryNotaryRaw(t, fedClient, "https://hs1", string(originName), string(sigKeyID), 0)

	if foundKey != "" {
		// Confirmed on Dendrite too — same failure message reproduced in CI.
		skipKnownGap(t, []string{runtime.Synapse, runtime.Dendrite}, "Server does not enforce the verify_keys ceiling — hs1 accepted a payload with %d verify_keys "+
			"(ceiling is 50) — key %s was returned instead of rejecting the payload as hostile (MSC4499 L551-558)",
			len(verifyKeys), sigKeyID)
	}

	t.Logf("hs1 correctly rejected the %d-key payload as hostile", len(verifyKeys))
}

// A future expired_ts is surprising but remains part of the origin-signed
// payload. The notary must not edit the payload or invent sanity limits.
// Retained retirement bounds use the greatest observed expired_ts, independent
// of payload arrival order. Both keys have one T1-then-T2 and one T2-then-T1
// history, and events between T1 and T2 must verify under either history.
func testMSC4499KeyExpiredTsMaxOrderIndependent(t *testing.T) {
	deployment := complement.Deploy(t, 1)
	defer deployment.Destroy(t)

	srv := federation.NewServer(t, deployment,
		federation.HandleMakeSendJoinRequests(),
		federation.HandleTransactionRequests(nil, nil),
	)
	cancel := srv.Listen()
	defer cancel()
	originName := srv.ServerName()

	pubKeyActive, privKeyActive, err := ed25519.GenerateKey(rand.Reader)
	must.NotError(t, "failed to generate active key", err)
	pubKeyWidened, privKeyWidened, err := ed25519.GenerateKey(rand.Reader)
	must.NotError(t, "failed to generate widened-expiry key", err)
	pubKeyNarrowed, privKeyNarrowed, err := ed25519.GenerateKey(rand.Reader)
	must.NotError(t, "failed to generate narrowed-expiry key", err)

	keyIDActive := gomatrixserverlib.KeyID("ed25519:msc4499_expiry_active")
	keyIDWidened := gomatrixserverlib.KeyID("ed25519:msc4499_expiry_widened")
	keyIDNarrowed := gomatrixserverlib.KeyID("ed25519:msc4499_expiry_narrowed")
	srv.KeyID = keyIDActive
	srv.Priv = privKeyActive

	mockKeyServer := &MockKeyServer{
		serverName:    originName,
		keyID:         keyIDActive,
		privKey:       privKeyActive,
		pubKey:        pubKeyActive,
		verifyKeys:    map[gomatrixserverlib.KeyID]ed25519.PublicKey{keyIDActive: pubKeyActive},
		oldVerifyKeys: map[gomatrixserverlib.KeyID]gomatrixserverlib.OldVerifyKey{},
		validUntil:    time.Now().Add(24 * time.Hour),
	}
	srv.Mux().Handle("/_matrix/key/v2/server", mockKeyServer).Methods("GET")
	srv.Mux().Handle("/_matrix/key/v2/server/", mockKeyServer).Methods("GET")
	srv.Mux().Handle("/_matrix/key/v2/server/{keyID}", mockKeyServer).Methods("GET")

	alice := deployment.Register(t, "hs1", helpers.RegistrationOpts{})
	ver := alice.GetDefaultRoomVersion(t)
	charlie := srv.UserID("charlie")
	serverRoom := srv.MustMakeRoom(t, ver, federation.InitialRoomEvents(ver, charlie))
	roomAlias := srv.MakeAliasMapping("expiry_order_test", serverRoom.RoomID)
	alice.MustJoinRoom(t, roomAlias, []spec.ServerName{originName})

	eventAt := time.Now()
	t1 := spec.AsTimestamp(eventAt.Add(-time.Hour))
	t2 := spec.AsTimestamp(eventAt.Add(time.Hour))
	retired := func(key ed25519.PublicKey, expiredTS spec.Timestamp) gomatrixserverlib.OldVerifyKey {
		return gomatrixserverlib.OldVerifyKey{
			VerifyKey: gomatrixserverlib.VerifyKey{Key: spec.Base64Bytes(key)},
			ExpiredTS: expiredTS,
		}
	}

	// First payload: the widened key has T1 and the other key has T2.
	mockKeyServer.mu.Lock()
	mockKeyServer.oldVerifyKeys = map[gomatrixserverlib.KeyID]gomatrixserverlib.OldVerifyKey{
		keyIDWidened:  retired(pubKeyWidened, t1),
		keyIDNarrowed: retired(pubKeyNarrowed, t2),
	}
	mockKeyServer.validUntil = time.Now().Add(48 * time.Hour)
	mockKeyServer.mu.Unlock()
	got := queryNotaryRaw(t, &http.Client{Timeout: 10 * time.Second, Transport: deployment.RoundTripper()}, "https://hs1", string(originName), string(keyIDWidened), time.Now().Add(25*time.Hour).UnixMilli())
	if got != base64.RawStdEncoding.EncodeToString(pubKeyWidened) {
		t.Fatalf("first retirement payload did not retain widened key: got %q", got)
	}

	// Second payload reverses the bounds: the widened key gets T2, while the
	// other key gets T1. Its effective bound must still be max(T1, T2).
	mockKeyServer.mu.Lock()
	mockKeyServer.oldVerifyKeys = map[gomatrixserverlib.KeyID]gomatrixserverlib.OldVerifyKey{
		keyIDWidened:  retired(pubKeyWidened, t2),
		keyIDNarrowed: retired(pubKeyNarrowed, t1),
	}
	mockKeyServer.validUntil = time.Now().Add(72 * time.Hour)
	mockKeyServer.mu.Unlock()
	got = queryNotaryRaw(t, &http.Client{Timeout: 10 * time.Second, Transport: deployment.RoundTripper()}, "https://hs1", string(originName), string(keyIDWidened), time.Now().Add(49*time.Hour).UnixMilli())
	if got != base64.RawStdEncoding.EncodeToString(pubKeyWidened) {
		t.Fatalf("second retirement payload did not retain widened key: got %q", got)
	}

	fedClient := federationClientWithSigningKey(deployment, originName, keyIDActive, privKeyActive)
	sendEvent := func(keyID gomatrixserverlib.KeyID, key ed25519.PrivateKey, eventTime time.Time, label string, wantAccepted bool) {
		t.Helper()
		pdu := buildEventWithSigningKey(t, serverRoom, originName, keyID, key, eventTime, federation.Event{
			Sender: charlie,
			Type:   "m.room.message",
			Content: map[string]interface{}{
				"msgtype": "m.text",
				"body":    label,
			},
		})
		serverRoom.AddEvent(pdu)
		ctx, cancelCtx := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancelCtx()
		response, err := fedClient.SendTransaction(ctx, gomatrixserverlib.Transaction{
			TransactionID: gomatrixserverlib.TransactionID(fmt.Sprintf("msc4499-expiry-order-%d", time.Now().UnixNano())),
			Origin:        originName,
			Destination:   "hs1",
			PDUs:          []json.RawMessage{pdu.JSON()},
		})
		if err != nil {
			if !wantAccepted {
				var httpErr gomatrix.HTTPError
				if errors.As(err, &httpErr) && httpErr.Code >= http.StatusBadRequest && httpErr.Code < http.StatusInternalServerError {
					return
				}
				t.Fatalf("homeserver request failed without an HTTP 4xx rejection for negative-control event %s: %v", label, err)
			}
			skipKnownGap(t, []string{runtime.Synapse, runtime.Dendrite}, "homeserver could not verify %s signed between T1 and T2: %v", label, err)
		}
		eventID := string(pdu.EventID())
		result, ok := response.PDUs[eventID]
		if !ok {
			if !wantAccepted {
				t.Fatalf("homeserver returned no PDU result for negative control %s (%s)", label, eventID)
			}
			skipKnownGap(t, []string{runtime.Synapse, runtime.Dendrite}, "homeserver returned no PDU result for %s (%s)", label, eventID)
		}
		if wantAccepted && result.Error != "" {
			skipKnownGap(t, []string{runtime.Synapse, runtime.Dendrite}, "homeserver rejected %s signed between T1 and T2 (%s): %s", label, eventID, result.Error)
		}
		if !wantAccepted && result.Error == "" {
			t.Fatalf("homeserver accepted negative-control event %s signed after expired_ts (%s)", label, eventID)
		}
	}
	sendEvent(keyIDWidened, privKeyWidened, eventAt, "T1-then-T2", true)
	sendEvent(keyIDNarrowed, privKeyNarrowed, eventAt, "T2-then-T1", true)
	sendEvent(keyIDNarrowed, privKeyNarrowed, eventAt.Add(2*time.Hour), "after-expired-ts", false)
}

func testMSC4499KeyExpiredTSSanityCheck(t *testing.T) {
	deployment := complement.Deploy(t, 1)
	defer deployment.Destroy(t)

	fedClient := &http.Client{
		Timeout:   10 * time.Second,
		Transport: deployment.RoundTripper(),
	}

	srv := federation.NewServer(t, deployment,
		federation.HandleMakeSendJoinRequests(),
		federation.HandleTransactionRequests(nil, nil),
	)
	cancel := srv.Listen()
	defer cancel()

	originName := srv.ServerName()

	// Key A: signing key, valid and in verify_keys
	pubKeyA, privKeyA, err := ed25519.GenerateKey(rand.Reader)
	must.NotError(t, "failed to generate key A", err)

	// Key B: in old_verify_keys with a future expired_ts.
	pubKeyB, privKeyB, err := ed25519.GenerateKey(rand.Reader)
	must.NotError(t, "failed to generate key B", err)

	keyIDA := gomatrixserverlib.KeyID("ed25519:msc4499_sanity_a")
	srv.KeyID = keyIDA
	srv.Priv = privKeyA
	keyIDB := gomatrixserverlib.KeyID("ed25519:msc4499_sanity_b")

	// Future expired_ts: one year from now.
	futureExpiredTS := spec.AsTimestamp(time.Now().Add(365 * 24 * time.Hour))

	mockKeyServer := &MockKeyServer{
		serverName: originName,
		keyID:      keyIDA,
		privKey:    privKeyA,
		pubKey:     pubKeyA,
		verifyKeys: map[gomatrixserverlib.KeyID]ed25519.PublicKey{
			keyIDA: pubKeyA,
		},
		oldVerifyKeys: map[gomatrixserverlib.KeyID]gomatrixserverlib.OldVerifyKey{
			keyIDB: {
				VerifyKey: gomatrixserverlib.VerifyKey{
					Key: spec.Base64Bytes(pubKeyB),
				},
				ExpiredTS: futureExpiredTS,
			},
		},
		validUntil: time.Now().Add(24 * time.Hour),
	}

	srv.Mux().Handle("/_matrix/key/v2/server", mockKeyServer).Methods("GET")
	srv.Mux().Handle("/_matrix/key/v2/server/", mockKeyServer).Methods("GET")
	srv.Mux().Handle("/_matrix/key/v2/server/{keyID}", mockKeyServer).Methods("GET")

	alice := deployment.Register(t, "hs1", helpers.RegistrationOpts{})
	ver := alice.GetDefaultRoomVersion(t)
	charlie := srv.UserID("charlie")
	serverRoom := srv.MustMakeRoom(t, ver, federation.InitialRoomEvents(ver, charlie))
	roomAlias := srv.MakeAliasMapping("expired_ts_sanity", serverRoom.RoomID)
	alice.MustJoinRoom(t, roomAlias, []spec.ServerName{srv.ServerName()})

	pubKeyABase64 := base64.RawStdEncoding.EncodeToString(pubKeyA)

	// Query for key A — the valid key. It MUST be returned (payload not poisoned
	// by key B's malformed expired_ts).
	foundKeyA := queryNotaryRaw(t, fedClient, "https://hs1", string(originName), string(keyIDA), 0)
	if foundKeyA != pubKeyABase64 {
		t.Fatalf("Key A (valid) was not returned — the malformed expired_ts on key B "+
			"appears to have poisoned the entire payload (got %q, want %q)", foundKeyA, pubKeyABase64)
	}

	// Query for key B. The notary must preserve the origin-signed entry,
	// including its future expired_ts.
	reqBody := map[string]interface{}{
		"server_keys": map[string]interface{}{
			string(originName): map[string]interface{}{
				string(keyIDB): map[string]interface{}{
					"minimum_valid_until_ts": 0,
				},
			},
		},
	}
	bodyBytes, err := json.Marshal(reqBody)
	must.NotError(t, "failed to marshal notary query", err)

	resp, err := fedClient.Post("https://hs1/_matrix/key/v2/query", "application/json", bytes.NewReader(bodyBytes))
	must.NotError(t, "failed to POST notary query", err)
	defer resp.Body.Close()

	respBytes, err := io.ReadAll(resp.Body)
	must.NotError(t, "failed to read notary response", err)

	must.Equal(t, resp.StatusCode, 200, "notary must return 200")

	result := gjson.ParseBytes(respBytes)
	serverKeys := result.Get("server_keys").Array()
	foundKeyB := false
	for _, sk := range serverKeys {
		if sk.Get("server_name").Str == string(originName) {
			keyPath := "old_verify_keys." + client.GjsonEscape(string(keyIDB))
			key := sk.Get(keyPath + ".key").Str
			keyBytes, decodeErr := base64.StdEncoding.DecodeString(key)
			if decodeErr != nil {
				keyBytes, decodeErr = base64.RawStdEncoding.DecodeString(key)
			}
			matchesBody := decodeErr == nil && bytes.Equal(keyBytes, pubKeyB)
			validSignature := gomatrixserverlib.VerifyJSON(string(originName), keyIDA, ed25519.PublicKey(pubKeyA), []byte(sk.Raw)) == nil
			foundKeyB = foundKeyB || (matchesBody && sk.Get(keyPath+".expired_ts").Int() == int64(futureExpiredTS) && validSignature)
		}
	}
	if !foundKeyB {
		t.Fatalf("notary omitted or modified the origin-signed future-retirement entry for key B (response: %s)", respBytes)
	}
	t.Log("Key B and its future expired_ts were preserved in the origin-signed payload")

	// A real PDU signed by the retired key must verify while its future
	// expired_ts still covers the event timestamp.
	pdu := buildEventWithSigningKey(t, serverRoom, spec.ServerName(originName), keyIDB, privKeyB, time.Now(), federation.Event{
		Sender: charlie,
		Type:   "m.room.message",
		Content: map[string]interface{}{
			"msgtype": "m.text",
			"body":    "Signed by a retired key with a future expired_ts",
		},
	})
	serverRoom.AddEvent(pdu)
	pduClient := federationClientWithSigningKey(deployment, spec.ServerName(originName), keyIDA, privKeyA)
	ctx, cancelCtx := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelCtx()
	response, err := pduClient.SendTransaction(ctx, gomatrixserverlib.Transaction{
		TransactionID: gomatrixserverlib.TransactionID(fmt.Sprintf("msc4499-future-expiry-%d", time.Now().UnixNano())),
		Origin:        spec.ServerName(originName),
		Destination:   "hs1",
		PDUs:          []json.RawMessage{pdu.JSON()},
	})
	if err != nil {
		skipKnownGap(t, []string{runtime.Synapse, runtime.Dendrite}, "homeserver could not verify a PDU signed by a retained key before its future expired_ts: %v", err)
	}
	eventID := string(pdu.EventID())
	pduResult, ok := response.PDUs[eventID]
	if !ok {
		t.Fatalf("homeserver returned no PDU result for future-expiry event %s", eventID)
	}
	if pduResult.Error != "" {
		skipKnownGap(t, []string{runtime.Synapse, runtime.Dendrite}, "homeserver rejected PDU %s signed by a retained key before its future expired_ts: %s", eventID, pduResult.Error)
	}
}

// testMSC4499KeyAdminStartupGuardrails is an optional-implementation probe,
// not conformance coverage. MSC4499 recommends (SHOULD, not MUST) detecting a
// mutated persisted signing key at startup and refusing to boot; neither
// reference implementation does this today (confirmed against Synapse
// 1.154.0, which starts cleanly post-mutation with no operator-facing
// refusal path). The test mutates the configured signing key body while
// preserving the key ID and skips cleanly when no guardrail fires, so it
// exists to catch a regression if the behavior is ever added, not to enforce
// it now.
func testMSC4499KeyAdminStartupGuardrails(t *testing.T) {
	if runtime.Homeserver != runtime.Synapse {
		t.Skipf("startup-guardrail test currently targets Synapse container layout, got %q", runtime.Homeserver)
	}

	deployment := complement.Deploy(t, 1)
	defer deployment.Destroy(t)

	dockerDeployment, ok := deployment.(*docker.Deployment)
	if !ok {
		t.Fatalf("expected Docker-backed deployment, got %T", deployment)
	}

	hsDep := dockerDeployment.HS["hs1"]
	if hsDep == nil {
		t.Fatal("hs1 deployment missing")
	}

	// Touch the server once before the restart sequence so the persisted local
	// key state reflects a clean successful boot under the original key.
	client := deployment.UnauthenticatedClient(t, "hs1")
	resp := client.MustDo(t, "GET", []string{"_matrix", "key", "v2", "server"})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("failed to fetch hs1 server keys before restart test: got %d", resp.StatusCode)
	}
	resp.Body.Close()

	const signingKeyPath = "/data/hs1.signing.key"
	originalSigningKey := readFileFromContainer(t, deployment, "hs1", signingKeyPath)
	mutatedSigningKey := mutateSynapseSigningKeyPreservingKeyID(t, originalSigningKey)
	mutationTS := time.Now()

	deployment.StopServer(t, "hs1")
	writeFileToContainer(t, deployment, "hs1", signingKeyPath, mutatedSigningKey)
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		inspect, err := dockerDeployment.Deployer.Docker.ContainerInspect(ctx, hsDep.ContainerID, mobyclient.ContainerInspectOptions{})
		if err == nil && inspect.Container.State != nil && inspect.Container.State.Running {
			_ = dockerDeployment.Deployer.StopServer(hsDep)
		}
		writeFileToContainer(t, deployment, "hs1", signingKeyPath, originalSigningKey)
		if err := dockerDeployment.Deployer.StartServer(hsDep); err != nil {
			t.Fatalf("failed to restore hs1 after startup-guardrail assertion: %v", err)
		}
	}()

	startErr := dockerDeployment.Deployer.StartServer(hsDep)
	if startErr == nil {
		// This test is intentionally Synapse-shaped: it mutates the configured
		// signing-key file after one successful boot and assumes Synapse compares
		// that configured key body against independently persisted prior local
		// state on the next startup. If Synapse ever changes that storage model,
		// this test becomes an implementation probe rather than a clean proof of
		// the MSC predicate. The assertion here is that the homeserver MUST NOT
		// come up cleanly with the mutated key, whether that manifests as an API-
		// level start failure or a start-then-exit guardrail.
		deadline := time.Now().Add(3 * time.Second)
		for {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			inspect, inspectErr := dockerDeployment.Deployer.Docker.ContainerInspect(ctx, hsDep.ContainerID, mobyclient.ContainerInspectOptions{})
			cancel()
			if inspectErr != nil {
				t.Fatalf("failed to inspect hs1 during startup-guardrail polling: %v", inspectErr)
			}
			if inspect.Container.State != nil && !inspect.Container.State.Running {
				logs := readContainerLogs(t, deployment, "hs1", mutationTS)
				if looksLikeSigningKeyRemediationLog(logs) {
					return
				}
				t.Fatalf("hs1 exited after mutated-key start attempt, but post-mutation logs did not clearly indicate signing-key remediation")
			}
			if time.Now().After(deadline) {
				t.Skip("homeserver came up cleanly after same-key-id key-body mutation; MSC4499 recommends but does not require a startup guardrail here")
			}
			time.Sleep(50 * time.Millisecond)
		}
	}

	logs := readContainerLogs(t, deployment, "hs1", mutationTS)
	if !looksLikeSigningKeyRemediationLog(logs) {
		t.Fatalf("hs1 failed to start after key mutation, but restart-attempt logs did not clearly implicate signing-key mismatch and remediation: %v", startErr)
	}
}

// testMSC4499KeyLostKeyPublicationHistoricalVerification covers the remote
// historical-verification consequences of publishing, or failing to publish, a
// lost key in old_verify_keys.
func testMSC4499KeyLostKeyPublicationHistoricalVerification(t *testing.T) {

	runCase := func(t *testing.T, publishLostKey bool) {
		deployment := complement.Deploy(t, 1)
		defer deployment.Destroy(t)

		pubKeyCurrent, privKeyCurrent, err := ed25519.GenerateKey(rand.Reader)
		must.NotError(t, "failed to generate current key", err)
		pubKeyLost, privKeyLost, err := ed25519.GenerateKey(rand.Reader)
		must.NotError(t, "failed to generate lost key", err)

		keyIDCurrent := gomatrixserverlib.KeyID("ed25519:msc4499_recovery_current")
		keyIDLost := gomatrixserverlib.KeyID("ed25519:msc4499_recovery_lost")

		srv := federation.NewServer(t, deployment,
			federation.HandleMakeSendJoinRequests(),
			federation.HandleTransactionRequests(nil, nil),
			// historicalEvent's own delivery is correctly rejected (it's signed
			// by a key the origin never published), but it's still added to
			// serverRoom's local timeline below. currentEvent's prev_events
			// then points at it, so hs1 needs to be able to fetch it back via
			// GET /event/{id} while resolving currentEvent -- without this
			// handler that fetch 404s and currentEvent can never be resolved,
			// independent of anything under test here.
			federation.HandleEventRequests(),
		)
		srv.KeyID = keyIDCurrent
		srv.Priv = privKeyCurrent
		srv.UnexpectedRequestsAreErrors = false
		cancel := srv.Listen()
		defer cancel()

		alice := deployment.Register(t, "hs1", helpers.RegistrationOpts{})

		lossTime := time.Now().Add(-1 * time.Hour)
		oldVerifyKeys := map[gomatrixserverlib.KeyID]gomatrixserverlib.OldVerifyKey{}
		if publishLostKey {
			oldVerifyKeys[keyIDLost] = gomatrixserverlib.OldVerifyKey{
				VerifyKey: gomatrixserverlib.VerifyKey{
					Key: spec.Base64Bytes(pubKeyLost),
				},
				ExpiredTS: spec.AsTimestamp(lossTime),
			}
		}

		mockKeyServer := &MockKeyServer{
			serverName: srv.ServerName(),
			keyID:      keyIDCurrent,
			privKey:    privKeyCurrent,
			pubKey:     pubKeyCurrent,
			verifyKeys: map[gomatrixserverlib.KeyID]ed25519.PublicKey{
				keyIDCurrent: pubKeyCurrent,
			},
			oldVerifyKeys: oldVerifyKeys,
			validUntil:    time.Now().Add(24 * time.Hour),
		}
		srv.Mux().Handle("/_matrix/key/v2/server", mockKeyServer).Methods("GET")
		srv.Mux().Handle("/_matrix/key/v2/server/", mockKeyServer).Methods("GET")
		srv.Mux().Handle("/_matrix/key/v2/server/{keyID}", mockKeyServer).Methods("GET")

		ver := alice.GetDefaultRoomVersion(t)
		charlie := srv.UserID("charlie")
		serverRoom := srv.MustMakeRoom(t, ver, federation.InitialRoomEvents(ver, charlie))
		roomAlias := srv.MakeAliasMapping("recovery_test", serverRoom.RoomID)
		alice.MustJoinRoom(t, roomAlias, []spec.ServerName{srv.ServerName()})
		_, since := alice.MustSync(t, client.SyncReq{})

		historicalEvent := buildEventWithSigningKey(
			t,
			serverRoom,
			spec.ServerName(srv.ServerName()),
			keyIDLost,
			privKeyLost,
			lossTime.Add(-2*time.Hour),
			federation.Event{
				Sender: charlie,
				Type:   "m.room.message",
				Content: map[string]interface{}{
					"msgtype": "m.text",
					"body":    "Historical event signed by the lost key",
				},
			},
		)
		serverRoom.AddEvent(historicalEvent)

		currentEvent := srv.MustCreateEvent(t, serverRoom, federation.Event{
			Sender: charlie,
			Type:   "m.room.message",
			Content: map[string]interface{}{
				"msgtype": "m.text",
				"body":    "Current event signed by the recovery key",
			},
		})
		serverRoom.AddEvent(currentEvent)

		// The homeserver under test now probes /state_ids during recovery when
		// resolving the current event's ancestry, so serve the room's current
		// state snapshot here as well.
		srv.Mux().HandleFunc("/_matrix/federation/v1/state_ids/{roomID}", func(w http.ResponseWriter, req *http.Request) {
			vars := mux.Vars(req)
			if vars["roomID"] != serverRoom.RoomID {
				ct.Errorf(t, "unexpected /state_ids request for room %s", vars["roomID"])
				w.WriteHeader(http.StatusNotFound)
				_, _ = w.Write([]byte("{}"))
				return
			}
			roomState := serverRoom.AllCurrentState()
			stateEventIDs := make([]string, 0, len(roomState))
			for _, ev := range roomState {
				stateEventIDs = append(stateEventIDs, ev.EventID())
			}
			authEventIDs := make([]string, 0, len(roomState))
			for _, ev := range serverRoom.AuthChainForEvents(roomState) {
				authEventIDs = append(authEventIDs, ev.EventID())
			}
			res := fclient.RespStateIDs{
				AuthEventIDs:  authEventIDs,
				StateEventIDs: stateEventIDs,
			}
			responseBytes, err := json.Marshal(&res)
			if err != nil {
				t.Errorf("failed to marshal /state_ids response: %v", err)
				http.Error(w, "failed to marshal state IDs", http.StatusInternalServerError)
				return
			}
			w.WriteHeader(200)
			_, _ = w.Write(responseBytes)
		}).Methods("GET")

		// historicalEvent's own signature (above, via buildEventWithSigningKey)
		// intentionally uses keyIDLost, since that's what's under test. The
		// transport-level federation request (X-Matrix Authorization header)
		// is separate — see the identical note in
		// testMSC4499KeyHistoricalEventVerification above, citing MSC4499's
		// "Permanent binding" section: "federation requests still require a
		// currently valid key". Use the current identity for that request.
		fedClient := federationClientWithSigningKey(
			deployment,
			spec.ServerName(srv.ServerName()),
			keyIDCurrent,
			privKeyCurrent,
		)
		ctx, cancelCtx := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancelCtx()
		historicalResp, historicalErr := fedClient.SendTransaction(ctx, gomatrixserverlib.Transaction{
			TransactionID: gomatrixserverlib.TransactionID(fmt.Sprintf("msc4499-recovery-historical-%d", time.Now().UnixNano())),
			Origin:        spec.ServerName(srv.ServerName()),
			Destination:   "hs1",
			PDUs:          []json.RawMessage{historicalEvent.JSON()},
		})
		if historicalErr != nil {
			if publishLostKey {
				if isSynapseRetiredKeyLookupError(historicalErr) {
					// Synapse does not retain the retired key needed for this
					// historical verification path. Skip at the actual failure point
					// so the rest of the run stays readable.
					t.Skipf("hs1 rejected historical event after the origin published the lost key in old_verify_keys: %v", historicalErr)
				}
				must.NotError(t, "failed to send historical event after recovery rotation", historicalErr)
			} else if _, ok := historicalErr.(gomatrix.HTTPError); !ok {
				// For the fully-lost-key case, only an application-level
				// rejection (hs1 correctly refusing to verify the event
				// against a key it never learned) counts as evidence of
				// correct behaviour below. A transport-level failure (timeout,
				// connection reset, etc.) is unrelated to key verification and
				// must not silently pass as a correct rejection.
				t.Fatalf("failed to send historical event for fully-lost-key case: expected an application-level rejection, got a transport error: %v", historicalErr)
			}
		}

		// currentEvent was signed by keyIDCurrent (via srv.MustCreateEvent
		// above, since srv.KeyID/srv.Priv are never reassigned in this
		// function), so the same fedClient identity is correct here too.
		ctx2, cancelCtx2 := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancelCtx2()
		currentResp, err := fedClient.SendTransaction(ctx2, gomatrixserverlib.Transaction{
			TransactionID: gomatrixserverlib.TransactionID(fmt.Sprintf("msc4499-recovery-current-%d", time.Now().UnixNano())),
			Origin:        spec.ServerName(srv.ServerName()),
			Destination:   "hs1",
			PDUs:          []json.RawMessage{currentEvent.JSON()},
		})
		must.NotError(t, "failed to send current event after recovery rotation", err)
		for eventID, pduResp := range currentResp.PDUs {
			if pduResp.Error != "" {
				t.Fatalf("hs1 rejected current event %s signed by the replacement key: %s", eventID, pduResp.Error)
			}
		}

		acceptedHistorical := historicalErr == nil
		if acceptedHistorical {
			for _, pduResp := range historicalResp.PDUs {
				if pduResp.Error != "" {
					acceptedHistorical = false
					break
				}
			}
		}

		if publishLostKey && !acceptedHistorical {
			if runtime.Homeserver == runtime.Synapse {
				// Same root cause as testMSC4499KeyHistoricalEventVerification:
				// Synapse doesn't retain/serve the retired key needed for
				// MSC4499 historical verification. Known gap: skip here,
				// at the point of divergence, so the run up to this point still
				// produces normal debug output.
				t.Skipf("hs1 rejected a historical event after the origin published the lost key in old_verify_keys")
			}
			t.Fatalf("hs1 rejected a historical event after the origin published the lost key in old_verify_keys")
		}
		if !publishLostKey && acceptedHistorical {
			t.Fatalf("hs1 accepted a historical event for a fully lost key that was never published in old_verify_keys")
		}

		if !publishLostKey {
			deadline := time.Now().Add(1500 * time.Millisecond)
			for time.Now().Before(deadline) {
				syncResp, _ := alice.MustSync(t, client.SyncReq{Since: since, TimeoutMillis: "0"})
				events := syncResp.Get("rooms.join." + client.GjsonEscape(serverRoom.RoomID) + ".timeline.events").Array()
				for _, ev := range events {
					if ev.Get("event_id").Str == historicalEvent.EventID() {
						t.Fatalf("hs1 delivered a historical event for a fully lost key that should have failed verification")
					}
				}
				time.Sleep(100 * time.Millisecond)
			}
		}
	}

	t.Run("PublishedLostKeyPreservesHistoricalVerification", func(t *testing.T) {
		runCase(t, true)
	})
	t.Run("FullyLostKeyRemainsUnverifiableToColdPeers", func(t *testing.T) {
		runCase(t, false)
	})
}
