package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestAffinityRetryRequiresDurablePin(t *testing.T) {
	resetGlobals()
	dir := filepath.Join(t.TempDir(), "missing")
	path := filepath.Join(dir, "state.json")
	withAffinity(t, func(c *affinityConfig) { c.stateFile = path })
	stub := &stubWorker{}
	srv, _ := startStub(t, stub)
	body := taskBody(t, "first", plexArgs(plexA, "00000000-0000-0000-0000-000000000001", 0), nil)
	for i := 0; i < 2; i++ {
		rec := postTask(t, body)
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("attempt %d: status=%d, body=%q", i+1, rec.Code, rec.Body.String())
		}
	}
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	if rec := postTask(t, body); rec.Code != http.StatusOK {
		t.Fatalf("after storage recovery: status=%d body=%q", rec.Code, rec.Body.String())
	}
	restored := newAffinityTable(aff.cfg)
	if err := restored.load(); err != nil {
		t.Fatal(err)
	}
	d := followOnce(restored, affinityKeyFor(plexArgs(plexA, "x", 0), nil))
	if d.mode != pinFollow || d.workerURL != srv.URL {
		t.Fatalf("recovered playback lost its pin: %+v", d)
	}
}

func TestAffinityConcurrentRequestsRequireDurablePin(t *testing.T) {
	resetGlobals()
	withAffinity(t, func(c *affinityConfig) {
		c.stateFile = filepath.Join(t.TempDir(), "missing", "state.json")
	})
	started := make(chan struct{})
	allow := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/task" {
			select {
			case <-started:
			default:
				close(started)
				<-allow
			}
			_, _ = io.WriteString(w, "worker output")
			return
		}
		_, _ = io.WriteString(w, `{"ffmpeg_ok":true}`)
	}))
	defer server.Close()
	addWorker(t, server.URL, 0, 0, true)
	body := taskBody(t, "first", plexArgs(plexA, "00000000-0000-0000-0000-000000000001", 0), nil)
	results := make(chan int, 2)
	go func() { results <- postTask(t, body).Code }()
	<-started
	go func() { results <- postTask(t, body).Code }()
	time.Sleep(20 * time.Millisecond)
	close(allow)
	for i := 0; i < 2; i++ {
		if code := <-results; code != http.StatusServiceUnavailable {
			t.Fatalf("request %d: status=%d, want 503", i+1, code)
		}
	}
}
