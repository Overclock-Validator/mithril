package snapshotbuild

import (
	"net/http"
	"net/url"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"golang.org/x/time/rate"

	"github.com/Overclock-Validator/mithril/pkg/directio"
)

const (
	fullPath        = "/snapshot.tar.zst"
	incrementalPath = "/incremental-snapshot.tar.zst"
	// stalledDownload is how long a client may take to accept one buffer.
	stalledDownload = time.Minute
)

// Server offers the archives in one directory over HTTP, at the paths an
// Agave RPC node uses: /snapshot.tar.zst and /incremental-snapshot.tar.zst
// redirect to the newest archive, whose name tells its slot. The second one
// also takes ?base=<slot> to ask for a given full snapshot's newest addition.
type Server struct {
	dir   string
	slots chan struct{}
	rate  *rate.Limiter
}

// NewServer serves at most downloads files at once, at bytesPerSecond in
// total (0 = no limit).
func NewServer(dir string, downloads int, bytesPerSecond int64) *Server {
	return &Server{dir: dir, slots: make(chan struct{}, max(downloads, 1)), rate: newLimiter(bytesPerSecond, 8<<20)}
}

// Serve answers r if it asks for a snapshot, and reports whether it did.
func (s *Server) Serve(w http.ResponseWriter, r *http.Request) bool {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		return false
	}
	switch r.URL.Path {
	case fullPath, incrementalPath:
		s.redirect(w, r)
		return true
	}
	a, ok := ParseName(strings.TrimPrefix(r.URL.Path, "/"))
	if ok {
		s.file(w, r, a)
	}
	return ok
}

func (s *Server) redirect(w http.ResponseWriter, r *http.Request) {
	list, err := List(s.dir)
	if err != nil {
		http.Error(w, "snapshots are not available", http.StatusInternalServerError)
		return
	}
	found := newestFull(list)
	if r.URL.Path == incrementalPath {
		var base uint64
		if text := r.URL.Query().Get("base"); text != "" {
			if base, err = strconv.ParseUint(text, 10, 64); err != nil {
				http.Error(w, "invalid base slot", http.StatusBadRequest)
				return
			}
		} else if found != nil {
			base = found.Slot
		}
		found = newestIncremental(list, base)
	}
	if found == nil {
		http.NotFound(w, r)
		return
	}
	http.Redirect(w, r, (&url.URL{Path: "/" + found.fileName()}).String(), http.StatusTemporaryRedirect)
}

func (s *Server) file(w http.ResponseWriter, r *http.Request, a Archive) {
	if r.Method == http.MethodGet {
		select {
		case s.slots <- struct{}{}:
			defer func() { <-s.slots }()
		default:
			w.Header().Set("Retry-After", "30")
			http.Error(w, "too many snapshot downloads", http.StatusServiceUnavailable)
			return
		}
	}
	// Not through the page cache: one download of a large archive would push
	// out the accounts replay is reading.
	f, err := directio.Open(filepath.Join(s.dir, a.fileName()), directio.DefaultBuffer, nil)
	if err != nil {
		http.NotFound(w, r)
		return
	}
	defer f.Close()
	control := http.NewResponseController(w)
	defer control.SetWriteDeadline(time.Time{}) // the connection may be reused
	f.OnLoad = func(n int) error {
		if err := s.rate.WaitN(r.Context(), n); err != nil {
			return err
		}
		_ = control.SetWriteDeadline(time.Now().Add(stalledDownload))
		return nil
	}
	w.Header().Set("Content-Type", "application/zstd")
	http.ServeContent(w, r, "", time.Time{}, f)
}
