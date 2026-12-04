package node

import (
	"bytes"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/Overclock-Validator/mithril/internal/mcpwire"
)

func TestPprofHandlerIsIsolatedFromMetrics(t *testing.T) {
	previousDefault := http.DefaultServeMux
	http.DefaultServeMux = http.NewServeMux()
	http.DefaultServeMux.HandleFunc("/metrics", func(http.ResponseWriter, *http.Request) {})
	t.Cleanup(func() { http.DefaultServeMux = previousDefault })

	handler := newPprofHandler()

	index := httptest.NewRecorder()
	handler.ServeHTTP(index, httptest.NewRequest(http.MethodGet, "/debug/pprof/", nil))
	if index.Code != http.StatusOK {
		t.Fatalf("GET /debug/pprof/ status = %d, want 200", index.Code)
	}
	if got := index.Header().Get(mithrilEndpointHeader); got != mithrilPprofEndpoint {
		t.Fatalf("GET /debug/pprof/ identity = %q, want %q", got, mithrilPprofEndpoint)
	}

	metrics := httptest.NewRecorder()
	handler.ServeHTTP(metrics, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if metrics.Code != http.StatusNotFound {
		t.Fatalf("GET /metrics status = %d, want 404", metrics.Code)
	}
}

func TestMCPProfileRoutes(t *testing.T) {
	h := newPprofHandler()
	body := httptest.NewRecorder()
	h.ServeHTTP(body, httptest.NewRequest(http.MethodGet, mcpwire.HeapProfilePath, bytes.NewBufferString("gc=1")))
	if body.Code != http.StatusBadRequest {
		t.Fatalf("heap profile with a request body: status %d, want 400", body.Code)
	}
	for _, tc := range []struct {
		method, path string
		status       int
	}{
		{"HEAD", "/mithril/pprof/profile?seconds=1", 405},
		{"HEAD", "/mithril/pprof/heap", 405},
		{"POST", "/mithril/pprof/profile?seconds=1", 405},
		{"GET", "/mithril/pprof/profile", 400},
		{"GET", "/mithril/pprof/profile?seconds=31", 400},
		{"GET", "/mithril/pprof/profile?seconds=1&seconds=2", 400},
		{"GET", "/mithril/pprof/heap?gc=1", 400},
		{"GET", "/mithril/pprof/heap", 200},
		{"GET", "/mithril/pprof/profile?seconds=1", 200},
	} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(tc.method, tc.path, nil))
		if w.Code != tc.status {
			t.Fatalf("%s %s: status %d, want %d", tc.method, tc.path, w.Code, tc.status)
		}
		marked := w.Header().Get(mcpwire.EndpointHeader) == mcpwire.MCPProfileEndpoint
		if marked != (tc.status == http.StatusOK) {
			t.Fatalf("%s %s: profile marker present = %v", tc.method, tc.path, marked)
		}
		if marked && (w.Header().Get("Content-Type") != "application/octet-stream" || !bytes.HasPrefix(w.Body.Bytes(), []byte{0x1f, 0x8b})) {
			t.Fatalf("%s: expected a binary gzip profile", tc.path)
		}
	}
}

func TestPprofServerRejectsOccupiedAddress(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve address: %v", err)
	}
	t.Cleanup(func() { _ = listener.Close() })

	if err := startPprofHTTPServer(listener.Addr().String()); err == nil {
		t.Fatal("startPprofHTTPServer() error = nil, want occupied-address error")
	}
}
