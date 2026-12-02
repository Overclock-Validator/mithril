package dashboard

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func TestLocalPeerPublicOptIn(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		t.Run(map[bool]string{false: "default_off", true: "enabled"}[enabled], func(t *testing.T) {
			path, _ := fixtureFeed(t) // no source: the public route must stay unavailable, not return empty peers
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan error, 1)
			go func() {
				done <- serveProfile(ctx, path, listener, "https://stats.example", PublicOptions{LocalPeers: enabled})
			}()
			t.Cleanup(func() {
				cancel()
				select {
				case err := <-done:
					if err != nil {
						t.Error(err)
					}
				case <-time.After(5 * time.Second):
					t.Error("reader did not stop")
				}
			})
			client := &http.Client{Timeout: 2 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
			request := func(method, path, host, origin, body string) *http.Response {
				t.Helper()
				r, err := http.NewRequest(method, "http://"+listener.Addr().String()+path, strings.NewReader(body))
				if err != nil {
					t.Fatal(err)
				}
				r.Host = host
				if origin != "" {
					r.Header.Set("Origin", origin)
				}
				response, err := client.Do(r)
				if err != nil {
					t.Fatal(err)
				}
				return response
			}
			legacy := request("GET", "/api/v1/features", "stats.example", "", "")
			var old struct {
				SchemaVersion int  `json:"schema_version"`
				History       bool `json:"history"`
				Cluster       bool `json:"cluster"`
			}
			decoder := json.NewDecoder(legacy.Body)
			decoder.DisallowUnknownFields()
			if err := decoder.Decode(&old); err != nil {
				t.Fatalf("legacy features shape changed: %v", err)
			}
			legacy.Body.Close()
			features := request("GET", "/api/v1/features?include=advanced_status", "stats.example", "", "")
			var f map[string]any
			if err := json.NewDecoder(features.Body).Decode(&f); err != nil {
				t.Fatal(err)
			}
			features.Body.Close()
			if got := f["local_peers"]; enabled && got != true || !enabled && got != nil {
				t.Fatalf("feature advertised incorrectly: %v", got)
			}
			want := http.StatusNotFound
			if enabled {
				want = http.StatusServiceUnavailable
			}
			response := request("GET", localPeerPublicPath, "stats.example", "", "")
			io.Copy(io.Discard, response.Body)
			response.Body.Close()
			if response.StatusCode != want {
				t.Fatalf("peer route: got %d, want %d", response.StatusCode, want)
			}
			if !enabled {
				return
			}
			for _, tc := range []struct {
				method, path, host, origin, body string
				status                           int
			}{
				{"GET", localPeerPublicPath, "wrong.example", "", "", 403},
				{"GET", localPeerPublicPath, "stats.example", "https://wrong.example", "", 403},
				{"GET", localPeerPublicPath + "?x=1", "stats.example", "", "", 400},
				{"GET", localPeerPublicPath + "/", "stats.example", "", "", 400},
				{"GET", localPeerPublicPath, "stats.example", "", "x", 400},
				{"POST", localPeerPublicPath, "stats.example", "", "", 400},
			} {
				res := request(tc.method, tc.path, tc.host, tc.origin, tc.body)
				io.Copy(io.Discard, res.Body)
				res.Body.Close()
				if res.StatusCode != tc.status {
					t.Errorf("%s %s: got %d, want %d", tc.method, tc.path, res.StatusCode, tc.status)
				}
			}
		})
	}
}

// The public server expects a TCP listener address. Connections themselves use
// the existing unbuffered pipe fixture so a nonreader really blocks Write.
type localPeerPipeListener struct{ *pipeListener }

func (*localPeerPipeListener) Addr() net.Addr {
	return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1}
}

type localPeerClosingConn struct {
	net.Conn
	closed chan struct{}
	once   sync.Once
}

func (c *localPeerClosingConn) Close() error {
	err := c.Conn.Close()
	c.once.Do(func() { close(c.closed) })
	return err
}

func TestLocalPeerPublicSlowWriters(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	now := time.Now()
	snapshot := testSnapshot(now.UTC())
	detail := localPeerTestDetail(LocalPeerCapacity)
	snapshot.GenesisHash = detail.Binding.GenesisHash
	detail.Binding = NodeNetworkBinding{RunID: snapshot.RunID, NodeStartedAt: snapshot.StartedAt, GenesisHash: snapshot.GenesisHash}
	detail.ClientStartedAt, detail.RunStartedAt = snapshot.StartedAt, snapshot.StartedAt
	detail.CapturedAt, detail.SampledAt = now.UTC(), now.UTC()
	for i := range detail.Rows {
		detail.Rows[i].ObservedAt = now.UTC()
	}
	prepared, err := PrepareLocalPeers(detail)
	require.NoError(t, err)
	var samples atomic.Int64
	path := socketPath(t)
	feed, err := ListenFeedWithDetails(ctx, path, "", func() Snapshot {
		s := snapshot
		s.SampledAt = time.Now().UTC()
		return s
	}, DetailSamplers{LocalPeers: func(time.Time) (LocalPeerCapture, error) {
		samples.Add(1)
		return LocalPeerCapture{Data: prepared, FreshUntil: now.Add(30 * time.Second)}, nil
	}})
	require.NoError(t, err)
	defer feed.Close()
	require.Eventually(t, func() bool { return feed.localPeers.latest.Load() != nil }, 2*time.Second, time.Millisecond)

	listener := &localPeerPipeListener{&pipeListener{connections: make(chan net.Conn, 8), done: make(chan struct{})}}
	done := make(chan error, 1)
	go func() {
		done <- serveProfile(ctx, path, listener, "https://stats.example", PublicOptions{LocalPeers: true})
	}()
	defer func() {
		cancel()
		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(3 * time.Second):
			t.Error("public reader and its collection worker did not join")
		}
	}()
	transport := &http.Transport{DisableKeepAlives: true, DialContext: func(context.Context, string, string) (net.Conn, error) {
		server, client := net.Pipe()
		listener.connections <- server
		return client, nil
	}}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: 2 * time.Second}
	get := func(path string) (int, int64) {
		t.Helper()
		response, err := client.Get("http://stats.example" + path)
		require.NoError(t, err)
		n, err := io.Copy(io.Discard, response.Body)
		require.NoError(t, err)
		require.NoError(t, response.Body.Close())
		return response.StatusCode, n
	}
	require.Eventually(t, func() bool {
		status, n := get(localPeerPublicPath)
		return status == http.StatusOK && n == int64(prepared.Bytes())
	}, 5*time.Second, 600*time.Millisecond, "maximum body did not reach the actual public reader")

	var blocked [2]*localPeerClosingConn
	before := samples.Load()
	started := time.Now()
	for i := range blocked {
		server, client := net.Pipe()
		blocked[i] = &localPeerClosingConn{Conn: server, closed: make(chan struct{})}
		listener.connections <- blocked[i]
		defer client.Close()
		require.NoError(t, client.SetDeadline(time.Now().Add(2*time.Second)))
		_, err := fmt.Fprint(client, "GET "+localPeerPublicPath+" HTTP/1.1\r\nHost: stats.example\r\nConnection: close\r\n\r\n")
		require.NoError(t, err)
		response, err := http.ReadResponse(bufio.NewReader(client), nil)
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, response.StatusCode)
		require.NotEmpty(t, response.Header.Get(replayDetailRemainingHeader))
		// Do not read/close Body: it is larger than the header reader buffer.
		require.NoError(t, client.SetDeadline(time.Time{}))
	}
	// Refill the request limiter while both body writers remain blocked, so
	// the refusal below exercises the two-writer admission bound, not rate alone.
	time.Sleep(time.Second)
	for _, conn := range blocked {
		select {
		case <-conn.closed:
			t.Fatal("slow connection closed before the backpressure assertion")
		default:
		}
	}
	status, _ := get(localPeerPublicPath)
	require.Equal(t, http.StatusTooManyRequests, status)
	status, _ = get("/api/v1/status")
	require.Equal(t, http.StatusOK, status, "slow peer bodies blocked ordinary status")
	require.Equal(t, before, samples.Load(), "viewer requests sampled the node")
	deadline := time.NewTimer(time.Until(started.Add(7 * time.Second)))
	defer deadline.Stop()
	for _, conn := range blocked {
		select {
		case <-conn.closed:
		case <-deadline.C:
			t.Fatal("public HTTP write deadline did not release both slow viewers")
		}
	}
	status, n := get(localPeerPublicPath)
	require.Equal(t, http.StatusOK, status, "writer slots were not released")
	require.Equal(t, int64(prepared.Bytes()), n)
	t.Logf("max body=%d bytes; two nonreaders closed and admission recovered in %s", prepared.Bytes(), time.Since(started))
}

func localPeerTestDetail(count int) LocalPeerDetail {
	at := time.Date(2026, 11, 3, 12, 0, 0, 999999999, time.UTC)
	genesis := solana.Hash{255}.String()
	d := LocalPeerDetail{SchemaVersion: 1, Family: "local_peers", Scope: "local_signed_contacts",
		Binding:    NodeNetworkBinding{RunID: strings.Repeat("\x01", 128), NodeStartedAt: at, GenesisHash: &genesis},
		CapturedAt: at, ClientGeneration: math.MaxUint64, ClientStartedAt: at,
		RunGeneration: math.MaxUint64, RunStartedAt: at, PublicationSequence: math.MaxUint64, SampledAt: at,
		Capacity: LocalPeerCapacity, Limited: true, CountersSaturated: true,
		AcceptedAdverts: math.MaxUint64, RetainedAdverts: math.MaxUint64, CapacityRefusals: math.MaxUint64,
		Rows: make([]LocalPeerRow, count)}
	for i := range d.Rows {
		key := solana.PublicKey{255}
		binary.BigEndian.PutUint64(key[24:], uint64(i))
		d.Rows[i] = LocalPeerRow{Identity: key.String(), ObservedAt: at,
			Outset: math.MaxUint64, Wallclock: math.MaxUint64,
			Version: LocalPeerVersion{Major: math.MaxUint16, Minor: math.MaxUint16, Patch: math.MaxUint16,
				Commit: math.MaxUint32, FeatureSet: math.MaxUint32, Client: math.MaxUint16},
			ShredVersion: math.MaxUint16} // false is the longest bool encoding.
	}
	return d
}

func TestLocalPeerDetail(t *testing.T) {
	t.Run("maximum_canonical_and_detached", func(t *testing.T) {
		d := localPeerTestDetail(LocalPeerCapacity)
		prepared, err := PrepareLocalPeers(d)
		if err != nil {
			t.Fatal(err)
		}
		body := prepared.Body()
		if prepared.Bytes() != len(body) || len(body) > MaxLocalPeerBytes {
			t.Fatalf("body size = %d, limit %d", len(body), MaxLocalPeerBytes)
		}
		decoded, err := DecodeLocalPeers([]byte(body))
		if err != nil || len(decoded.Rows) != LocalPeerCapacity {
			t.Fatalf("maximum roundtrip: rows=%d, err=%v", len(decoded.Rows), err)
		}
		sum := sha256.Sum256([]byte(body))
		if prepared.Digest() != hex.EncodeToString(sum[:]) {
			t.Fatal("digest does not cover the canonical body")
		}
		originalGenesis := *prepared.Binding().GenesisHash
		*d.Binding.GenesisHash = solana.Hash{1}.String()
		d.Rows[0].Identity = "changed"
		b := prepared.Binding()
		*b.GenesisHash = "changed"
		if prepared.Body() != body || *prepared.Binding().GenesisHash != originalGenesis {
			t.Fatal("source or returned binding aliases prepared data")
		}
		t.Logf("maximum canonical body: %d/%d bytes (%d rows)", len(body), MaxLocalPeerBytes, len(decoded.Rows))
	})
	t.Run("known_empty_and_independent_clocks", func(t *testing.T) {
		d := localPeerTestDetail(0)
		d.CountersSaturated, d.Limited = false, false
		// No UTC ordering is invented for a monotonic-source publication. Totals
		// can include post-sample adverts and refusals from expired windows.
		d.SampledAt = d.CapturedAt.Add(-time.Hour)
		d.RunStartedAt = d.CapturedAt.Add(time.Hour)
		p, err := PrepareLocalPeers(d)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = DecodeLocalPeers([]byte(p.Body())); err != nil || !strings.HasSuffix(p.Body(), `"rows":[]}`) {
			t.Fatalf("known empty rows: %v", err)
		}
		var nilPrepared *PreparedLocalPeers
		if nilPrepared.Body() != "" || nilPrepared.Digest() != "" || nilPrepared.Bytes() != 0 || nilPrepared.Binding().RunID != "" {
			t.Fatal("nil preparation must be unavailable")
		}
	})
	t.Run("invalid_metadata_and_rows", func(t *testing.T) {
		changes := map[string]func(*LocalPeerDetail){
			"schema":        func(d *LocalPeerDetail) { d.SchemaVersion++ },
			"family":        func(d *LocalPeerDetail) { d.Family = "peers" },
			"scope":         func(d *LocalPeerDetail) { d.Scope = "cluster" },
			"binding":       func(d *LocalPeerDetail) { d.Binding.RunID = "" },
			"no_genesis":    func(d *LocalPeerDetail) { d.Binding.GenesisHash = nil },
			"zero_genesis":  func(d *LocalPeerDetail) { v := (solana.Hash{}).String(); d.Binding.GenesisHash = &v },
			"capacity":      func(d *LocalPeerDetail) { d.Capacity-- },
			"client_zero":   func(d *LocalPeerDetail) { d.ClientGeneration = 0 },
			"run_zero":      func(d *LocalPeerDetail) { d.RunGeneration = 0 },
			"sequence_zero": func(d *LocalPeerDetail) { d.PublicationSequence = 0 },
			"nil_rows":      func(d *LocalPeerDetail) { d.Rows = nil },
			"over_rows":     func(d *LocalPeerDetail) { d.Rows = make([]LocalPeerRow, LocalPeerCapacity+1) },
			"saturation":    func(d *LocalPeerDetail) { d.Limited = false },
			"date":          func(d *LocalPeerDetail) { d.SampledAt = time.Time{} },
			"offset":        func(d *LocalPeerDetail) { d.Rows[0].ObservedAt = d.SampledAt.In(time.FixedZone("offset", 60)) },
			"identity":      func(d *LocalPeerDetail) { d.Rows[0].Identity = "127.0.0.1:8001" },
			"zero_key":      func(d *LocalPeerDetail) { d.Rows[0].Identity = (solana.PublicKey{}).String() },
			"duplicate":     func(d *LocalPeerDetail) { d.Rows[1] = d.Rows[0] },
			"order":         func(d *LocalPeerDetail) { d.Rows[0], d.Rows[1] = d.Rows[1], d.Rows[0] },
		}
		for name, change := range changes {
			t.Run(name, func(t *testing.T) {
				d := localPeerTestDetail(2)
				change(&d)
				if _, err := PrepareLocalPeers(d); err == nil {
					t.Fatal("accepted invalid source projection")
				}
			})
		}
	})
	t.Run("strict_wire", func(t *testing.T) {
		p, err := PrepareLocalPeers(localPeerTestDetail(1))
		if err != nil {
			t.Fatal(err)
		}
		body := p.Body()
		bad := []string{
			" " + body,
			body + " ",
			strings.Replace(body, `"schema_version":1`, `"schema_version":1,"schema_version":1`, 1),
			strings.Replace(body, `"schema_version":1`, `"endpoint":"127.0.0.1:8001","schema_version":1`, 1),
			strings.Replace(body, `"repair":false`, `"repair":null`, 1),
			strings.Replace(body, `"repair":false,`, "", 1),
			strings.Replace(body, `"outset":"18446744073709551615"`, `"outset":"01"`, 1),
			strings.Replace(body, `"outset":"18446744073709551615"`, `"outset":1`, 1),
			strings.Replace(body, `"outset":"18446744073709551615"`, `"outset":"18446744073709551616"`, 1),
			strings.Replace(body, `"publication_sequence":"18446744073709551615",`, "", 1),
			strings.Replace(body, `"publication_sequence":"18446744073709551615"`, `"publication_sequence":"0"`, 1),
			strings.Replace(body, `"publication_sequence":"18446744073709551615"`, `"publication_sequence":"01"`, 1),
			strings.Replace(body, `"publication_sequence":"18446744073709551615"`, `"publication_sequence":1`, 1),
			strings.Replace(body, `"publication_sequence":"18446744073709551615"`, `"publication_sequence":"18446744073709551616"`, 1),
			strings.Replace(body, `"major":65535`, `"major":65536`, 1),
			string(bytes.Repeat([]byte(" "), MaxLocalPeerBytes+1)),
		}
		for i, raw := range bad {
			if _, err := DecodeLocalPeers([]byte(raw)); err == nil {
				t.Fatalf("accepted malformed wire case %d", i)
			}
		}
		var envelope map[string]json.RawMessage
		if err = json.Unmarshal([]byte(body), &envelope); err != nil {
			t.Fatal(err)
		}
		envelope["rows"] = json.RawMessage("[" + strings.Repeat("{},", LocalPeerCapacity) + "{}]")
		raw, err := json.Marshal(envelope)
		if err != nil {
			t.Fatal(err)
		}
		if boundedLocalPeerRows(raw) {
			t.Fatal("row preflight accepted capacity+1 empty objects")
		}
	})
}
