package main

// Regression tests for playback-session worker affinity
// (docs/SESSION_AFFINITY.md). A seek makes Plex spawn a new ffmpeg job with a
// new job UUID but the SAME transcode-session UUID; the new job must land on
// the worker that produced the client's initialization segment.

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const (
	plexA = "aaaaaaaa-1111-2222-3333-444444444444"
	plexB = "bbbbbbbb-1111-2222-3333-444444444444"
)

// plexArgs builds a Plex-shaped argv: input seek, input, progress URL
// carrying <plexSession>/<jobUUID>. The token in the query string must never
// be logged.
func plexArgs(plexSession, jobUUID string, seek int) []string {
	return []string{
		"-ss", fmt.Sprint(seek),
		"-i", "/media/Movie (2020)/movie.mkv",
		"-c:v", "h264_nvenc",
		"-progressurl", "http://127.0.0.1:32400/video/:/transcode/session/" + plexSession + "/" + jobUUID + "/progress?X-Plex-Token=SECRET",
	}
}

func taskBody(t *testing.T, jobID string, args []string, env map[string]string) string {
	t.Helper()
	b, err := json.Marshal(taskRequest{SessionID: jobID, Args: args, Env: env})
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func postTask(t *testing.T, body string) *httptest.ResponseRecorder {
	t.Helper()
	rec := httptest.NewRecorder()
	handleTask(rec, httptest.NewRequest(http.MethodPost, "/task", strings.NewReader(body)))
	return rec
}

// withAffinity installs a fresh affinity table with short test timings.
func withAffinity(t *testing.T, mut func(*affinityConfig)) *affinityTable {
	t.Helper()
	cfg := defaultAffinityConfig()
	cfg.wait = 400 * time.Millisecond
	if mut != nil {
		mut(&cfg)
	}
	prevPoll := affinityPoll
	affinityPoll = 10 * time.Millisecond
	aff = newAffinityTable(cfg)
	t.Cleanup(func() { affinityPoll = prevPoll })
	return aff
}

// startStub starts a stub worker and registers it as healthy.
func startStub(t *testing.T, sw *stubWorker) (*httptest.Server, *worker) {
	t.Helper()
	if !sw.capability.FFmpegOK {
		sw.capability.FFmpegOK = true
	}
	srv := httptest.NewServer(sw.handler())
	t.Cleanup(srv.Close)
	return srv, addWorker(t, srv.URL, 0, 0, true)
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("condition not met within 5s")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func roundRobin(t *testing.T) {
	t.Helper()
	pl.strategy = lbRoundRobin
}

// ---------------------------------------------------------------------------
// Identity

func TestAffinityKey_UsesScopedPlexSession(t *testing.T) {
	env1 := map[string]string{"SCALEPLEX_PMS_INSTANCE_ID": "server-one"}
	env2 := map[string]string{"SCALEPLEX_PMS_INSTANCE_ID": "server-two"}

	k1 := affinityKeyFor(plexArgs(plexA, "11111111-0000-0000-0000-000000000001", 0), env1)
	k2 := affinityKeyFor(plexArgs(plexA, "22222222-0000-0000-0000-000000000002", 600), env1)
	if k1 == "" || k1 != k2 {
		t.Fatalf("same plex session, different job UUID/seek must share a key: %q vs %q", k1, k2)
	}
	if k3 := affinityKeyFor(plexArgs(plexA, "11111111-0000-0000-0000-000000000001", 0), env2); k3 == k1 {
		t.Fatalf("same UUID on a different Plex server must not collide: %q", k3)
	}
	if k4 := affinityKeyFor(plexArgs(plexB, "11111111-0000-0000-0000-000000000001", 0), env1); k4 == k1 {
		t.Fatalf("different plex sessions must differ")
	}
	// Uppercase UUID normalises.
	if k5 := affinityKeyFor(plexArgs(strings.ToUpper(plexA), "x", 0), env1); k5 != k1 {
		t.Fatalf("UUID case must not matter: %q vs %q", k5, k1)
	}
	// Fallback scope: PMS base URL (older shims).
	b1 := affinityKeyFor(plexArgs(plexA, "j", 0), map[string]string{"SCALEPLEX_PMS_BASE_URL": "http://pms-a:32499"})
	b2 := affinityKeyFor(plexArgs(plexA, "j", 0), map[string]string{"SCALEPLEX_PMS_BASE_URL": "http://pms-b:32499"})
	if b1 == "" || b1 == b2 {
		t.Fatalf("base-url scope must distinguish servers: %q %q", b1, b2)
	}
	// Key must not embed the raw token or input path.
	if strings.Contains(k1, "SECRET") || strings.Contains(k1, "movie") {
		t.Fatalf("key leaks argv content: %q", k1)
	}
}

func TestAffinityKey_MissingOrMalformed(t *testing.T) {
	cases := map[string][]string{
		"no progressurl":  {"-i", "/m.mkv"},
		"encoded segment": {"-i", "/m.mkv", "-progressurl", "http://x/transcode/session/a%2Fb/job/progress"},
		"empty segment":   {"-i", "/m.mkv", "-progressurl", "http://x/transcode/session//job/progress"},
		"overlong":        {"-i", "/m.mkv", "-progressurl", "http://x/transcode/session/" + strings.Repeat("a", 129) + "/job/progress"},
		"not progress":    {"-i", "/m.mkv", "-progressurl", "http://x/transcode/session/sid/job/manifest"},
		"dangling flag":   {"-i", "/m.mkv", "-progressurl"},
		"empty":           {},
		"filename only":   {"-i", "/transcode/session/" + plexA + "/x.mkv"},
	}
	for name, args := range cases {
		if k := affinityKeyFor(args, nil); k != "" {
			t.Errorf("%s: want no key, got %q", name, k)
		}
	}
}

// ---------------------------------------------------------------------------
// Dispatch behaviour

// The core regression: seeking makes a new job (new shim session_id, new Plex
// job UUID, new -ss) — with round-robin it used to land on the other worker.
func TestAffinity_SeekFollowsOriginalWorker(t *testing.T) {
	resetGlobals()
	withAffinity(t, nil)
	roundRobin(t)
	w1, w2 := &stubWorker{}, &stubWorker{}
	startStub(t, w1)
	startStub(t, w2)
	env := map[string]string{"SCALEPLEX_PMS_INSTANCE_ID": "srv"}

	for i := 0; i < 6; i++ {
		job := fmt.Sprintf("movie-%d-deadbeef", i)
		args := plexArgs(plexA, fmt.Sprintf("%08d-0000-0000-0000-000000000000", i), i*300)
		if rec := postTask(t, taskBody(t, job, args, env)); rec.Code != http.StatusOK {
			t.Fatalf("seek %d: status=%d body=%q", i, rec.Code, rec.Body.String())
		}
	}
	c1, c2 := atomic.LoadInt32(&w1.taskCallCount), atomic.LoadInt32(&w2.taskCallCount)
	if !(c1 == 6 && c2 == 0) && !(c1 == 0 && c2 == 6) {
		t.Fatalf("seek jobs split across workers: w1=%d w2=%d (want all on one)", c1, c2)
	}
}

func TestAffinity_DifferentSessionsStillBalance(t *testing.T) {
	resetGlobals()
	withAffinity(t, nil)
	roundRobin(t)
	w1, w2 := &stubWorker{}, &stubWorker{}
	startStub(t, w1)
	startStub(t, w2)
	env := map[string]string{"SCALEPLEX_PMS_INSTANCE_ID": "srv"}

	for i, p := range []string{plexA, plexB} {
		if rec := postTask(t, taskBody(t, fmt.Sprintf("j%d", i), plexArgs(p, "00000000-0000-0000-0000-000000000000", 0), env)); rec.Code != 200 {
			t.Fatalf("status=%d", rec.Code)
		}
	}
	if atomic.LoadInt32(&w1.taskCallCount) != 1 || atomic.LoadInt32(&w2.taskCallCount) != 1 {
		t.Fatalf("different playbacks should spread: w1=%d w2=%d", w1.taskCallCount, w2.taskCallCount)
	}
}

// Jobs with no extractable Plex session keep the old per-job scheduling.
func TestAffinity_NoKeyKeepsOldScheduling(t *testing.T) {
	resetGlobals()
	withAffinity(t, nil)
	roundRobin(t)
	w1, w2 := &stubWorker{}, &stubWorker{}
	startStub(t, w1)
	startStub(t, w2)
	for i := 0; i < 4; i++ {
		if rec := runTask(t, fmt.Sprintf("nokey-%d", i)); rec.Code != 200 {
			t.Fatalf("status=%d", rec.Code)
		}
	}
	if atomic.LoadInt32(&w1.taskCallCount) != 2 || atomic.LoadInt32(&w2.taskCallCount) != 2 {
		t.Fatalf("no-key jobs should round-robin: w1=%d w2=%d", w1.taskCallCount, w2.taskCallCount)
	}
	if aff.len() != 0 {
		t.Fatalf("no-key jobs must not create affinity entries")
	}
}

func TestAffinity_DisabledKeepsOldScheduling(t *testing.T) {
	resetGlobals()
	withAffinity(t, func(c *affinityConfig) { c.enabled = false })
	roundRobin(t)
	w1, w2 := &stubWorker{}, &stubWorker{}
	startStub(t, w1)
	startStub(t, w2)
	for i := 0; i < 2; i++ {
		postTask(t, taskBody(t, fmt.Sprintf("j%d", i), plexArgs(plexA, "00000000-0000-0000-0000-000000000000", i*60), nil))
	}
	if atomic.LoadInt32(&w1.taskCallCount) != 1 || atomic.LoadInt32(&w2.taskCallCount) != 1 {
		t.Fatalf("disabled affinity should behave as before: w1=%d w2=%d", w1.taskCallCount, w2.taskCallCount)
	}
}

// blockingWorker accepts /task, writes a line, and holds the stream open until
// release is closed — an in-progress transcode.
type blockingWorker struct {
	calls   int32
	release chan struct{}
	started chan string
}

func newBlockingWorker() *blockingWorker {
	return &blockingWorker{release: make(chan struct{}), started: make(chan string, 64)}
}

func (b *blockingWorker) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/capability", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(capabilityResponse{FFmpegOK: true})
	})
	mux.HandleFunc("/task/", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusAccepted) })
	mux.HandleFunc("/task", func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&b.calls, 1)
		var req taskRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "[stderr] started\n")
		w.(http.Flusher).Flush()
		b.started <- req.SessionID
		select {
		case <-b.release:
		case <-r.Context().Done():
		}
		_, _ = io.WriteString(w, "[scaleplex] ffmpeg exit: success\n")
	})
	return mux
}

// Simultaneous first requests for one playback must not race onto different
// workers; overlapping old/new seek jobs share the pin; kill routing still
// finds each job.
func TestAffinity_ConcurrentRequestsShareOnePin(t *testing.T) {
	resetGlobals()
	withAffinity(t, func(c *affinityConfig) { c.wait = 3 * time.Second })
	roundRobin(t)
	b1, b2 := newBlockingWorker(), newBlockingWorker()
	s1 := httptest.NewServer(b1.handler())
	s2 := httptest.NewServer(b2.handler())
	defer s1.Close()
	defer s2.Close()
	addWorker(t, s1.URL, 0, 0, true)
	addWorker(t, s2.URL, 0, 0, true)
	var once sync.Once
	unblock := func() { once.Do(func() { close(b1.release); close(b2.release) }) }
	t.Cleanup(unblock) // never leave handlers blocked on a failed assertion

	const n = 6
	var wg sync.WaitGroup
	codes := make([]int, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			codes[i] = postTask(t, taskBody(t, fmt.Sprintf("conc-%d", i),
				plexArgs(plexA, fmt.Sprintf("%08d-0000-0000-0000-000000000000", i), i*10), nil)).Code
		}(i)
	}
	// All n jobs are now running concurrently on the same worker.
	deadline := time.After(5 * time.Second)
	for got := 0; got < n; got++ {
		select {
		case <-b1.started:
		case <-b2.started:
		case <-deadline:
			t.Fatalf("only %d/%d jobs started", got, n)
		}
	}
	c1, c2 := atomic.LoadInt32(&b1.calls), atomic.LoadInt32(&b2.calls)
	if !(c1 == n && c2 == 0) && !(c1 == 0 && c2 == n) {
		t.Fatalf("concurrent jobs split: w1=%d w2=%d", c1, c2)
	}
	pinned := s1.URL
	if c2 == n {
		pinned = s2.URL
	}
	// The worker signals "started" right after flushing its headers; the
	// orchestrator records the lease/kill route as it reads them. Poll.
	key := affinityKeyFor(plexArgs(plexA, "x", 0), nil)
	waitFor(t, func() bool { return aff.activeJobs(key) == n && sessions.get("conc-3") != "" })
	if got := sessions.get("conc-3"); got != pinned {
		t.Fatalf("kill routing: sessions[conc-3]=%q want %q", got, pinned)
	}
	unblock()
	wg.Wait()
	for i, c := range codes {
		if c != 200 {
			t.Fatalf("job %d status=%d", i, c)
		}
	}
	if a := aff.activeJobs(affinityKeyFor(plexArgs(plexA, "x", 0), nil)); a != 0 {
		t.Fatalf("leases not released: %d", a)
	}
}

// A seek while the old job still holds the pinned worker's only slot: the
// worker 503s, the orchestrator waits and retries the SAME worker instead of
// migrating to the idle one.
func TestAffinity_CapacityPressureWaitsInsteadOfMigrating(t *testing.T) {
	resetGlobals()
	withAffinity(t, nil)
	w1, w2 := &stubWorker{}, &stubWorker{}
	startStub(t, w1)
	_, wk2 := startStub(t, w2)
	_ = wk2
	pl.strategy = lbRoundRobin

	if rec := postTask(t, taskBody(t, "first", plexArgs(plexA, "00000000-0000-0000-0000-000000000001", 0), nil)); rec.Code != 200 {
		t.Fatalf("first: %d", rec.Code)
	}
	pinned, other := w1, w2
	if atomic.LoadInt32(&w2.taskCallCount) == 1 {
		pinned, other = w2, w1
	}
	atomic.StoreInt32(&pinned.rejectN, 3) // old job still occupies the slot
	if rec := postTask(t, taskBody(t, "seek", plexArgs(plexA, "00000000-0000-0000-0000-000000000002", 900), nil)); rec.Code != 200 {
		t.Fatalf("seek: %d %q", rec.Code, rec.Body.String())
	}
	if atomic.LoadInt32(&other.taskCallCount) != 0 {
		t.Fatalf("seek migrated to the other worker under capacity pressure")
	}
	if got := atomic.LoadInt32(&pinned.rejectedCallCount); got != 3 {
		t.Fatalf("pinned worker should have been retried past its 503s, rejected=%d", got)
	}
}

func TestAffinity_PinnedWorkerFullPastDeadline503KeepsPin(t *testing.T) {
	resetGlobals()
	withAffinity(t, func(c *affinityConfig) { c.wait = 150 * time.Millisecond })
	w1, w2 := &stubWorker{}, &stubWorker{}
	startStub(t, w1)
	postTask(t, taskBody(t, "first", plexArgs(plexA, "00000000-0000-0000-0000-000000000001", 0), nil))
	startStub(t, w2) // second worker appears afterwards, idle
	atomic.StoreInt32(&w1.rejectN, 1<<20)

	rec := postTask(t, taskBody(t, "seek", plexArgs(plexA, "00000000-0000-0000-0000-000000000002", 60), nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status=%d want 503", rec.Code)
	}
	if atomic.LoadInt32(&w2.taskCallCount) != 0 {
		t.Fatalf("must not migrate to idle worker")
	}
	// Capacity is not a failure: once the slot frees, the pin still works.
	atomic.StoreInt32(&w1.rejectN, 0)
	if rec := postTask(t, taskBody(t, "seek2", plexArgs(plexA, "00000000-0000-0000-0000-000000000003", 90), nil)); rec.Code != 200 {
		t.Fatalf("after capacity frees: %d", rec.Code)
	}
	if atomic.LoadInt32(&w2.taskCallCount) != 0 {
		t.Fatalf("must not migrate")
	}
}

func removeWorker(url string) {
	pl.mu.Lock()
	delete(pl.workers, url)
	pl.mu.Unlock()
}

func TestAffinity_PinnedWorkerRemovedRejectsAndTombstones(t *testing.T) {
	resetGlobals()
	withAffinity(t, func(c *affinityConfig) { c.wait = 100 * time.Millisecond })
	w1, w2 := &stubWorker{}, &stubWorker{}
	s1, _ := startStub(t, w1)
	postTask(t, taskBody(t, "first", plexArgs(plexA, "00000000-0000-0000-0000-000000000001", 0), nil))
	startStub(t, w2)
	removeWorker(s1.URL)

	rec := postTask(t, taskBody(t, "seek", plexArgs(plexA, "00000000-0000-0000-0000-000000000002", 60), nil))
	if rec.Code != http.StatusConflict {
		t.Fatalf("status=%d want 409", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), "restart playback") {
		t.Fatalf("409 body should tell the user what to do: %q", rec.Body.String())
	}
	if atomic.LoadInt32(&w2.taskCallCount) != 0 {
		t.Fatalf("must not serve the playback from an incompatible worker")
	}
	// Plex retries with the same UUID: still refused, quickly (tombstone).
	start := time.Now()
	rec = postTask(t, taskBody(t, "retry", plexArgs(plexA, "00000000-0000-0000-0000-000000000003", 60), nil))
	if rec.Code != http.StatusConflict {
		t.Fatalf("retry status=%d want 409", rec.Code)
	}
	if time.Since(start) > 80*time.Millisecond {
		t.Fatalf("tombstoned retry should fail fast, took %s", time.Since(start))
	}
	// A fresh playback (new UUID) works on the surviving worker.
	if rec := postTask(t, taskBody(t, "fresh", plexArgs(plexB, "00000000-0000-0000-0000-000000000001", 60), nil)); rec.Code != 200 {
		t.Fatalf("fresh playback: %d", rec.Code)
	}
}

func TestAffinity_PinnedWorkerDrainingRejects(t *testing.T) {
	resetGlobals()
	withAffinity(t, func(c *affinityConfig) { c.wait = 100 * time.Millisecond })
	w1, w2 := &stubWorker{}, &stubWorker{}
	_, wk1 := startStub(t, w1)
	postTask(t, taskBody(t, "first", plexArgs(plexA, "00000000-0000-0000-0000-000000000001", 0), nil))
	startStub(t, w2)
	// Worker got SIGTERM: probes say draining, /task 503s.
	w1.capability.Draining = true
	atomic.StoreInt32(&w1.rejectN, 1<<20)
	wk1.markDown("draining")

	rec := postTask(t, taskBody(t, "seek", plexArgs(plexA, "00000000-0000-0000-0000-000000000002", 60), nil))
	if rec.Code != http.StatusConflict {
		t.Fatalf("status=%d want 409", rec.Code)
	}
	if atomic.LoadInt32(&w2.taskCallCount) != 0 {
		t.Fatalf("must not migrate")
	}
}

// A worker that blips (marked down by a failed dispatch) and comes back at the
// same URL within the wait keeps serving its playback.
func TestAffinity_PinnedWorkerRecoversWithinWait(t *testing.T) {
	resetGlobals()
	withAffinity(t, func(c *affinityConfig) { c.wait = 2 * time.Second })
	w1, w2 := &stubWorker{}, &stubWorker{}
	_, wk1 := startStub(t, w1)
	postTask(t, taskBody(t, "first", plexArgs(plexA, "00000000-0000-0000-0000-000000000001", 0), nil))
	startStub(t, w2)
	wk1.markDown("blip")
	// /capability is fine, so the re-probe restores it.
	if rec := postTask(t, taskBody(t, "seek", plexArgs(plexA, "00000000-0000-0000-0000-000000000002", 60), nil)); rec.Code != 200 {
		t.Fatalf("status=%d", rec.Code)
	}
	if atomic.LoadInt32(&w1.taskCallCount) != 2 || atomic.LoadInt32(&w2.taskCallCount) != 0 {
		t.Fatalf("w1=%d w2=%d", w1.taskCallCount, w2.taskCallCount)
	}
}

// Mid-stream recovery must not move a pinned playback onto another worker.
func TestAffinity_MidStreamBreakDoesNotMigrate(t *testing.T) {
	resetGlobals()
	withAffinity(t, nil)
	withRecoveryWait(t, 200*time.Millisecond)
	dying := httptest.NewServer(dyingHandler(t, "[stderr] frame=1\n"))
	defer dying.Close()
	addWorker(t, dying.URL, 0, 0, true)
	good := &stubWorker{}
	goodSrv := httptest.NewServer(good.handler())
	defer goodSrv.Close()
	addWorker(t, goodSrv.URL, 5, 0, true) // ranks second

	rec := postTask(t, taskBody(t, "first", plexArgs(plexA, "00000000-0000-0000-0000-000000000001", 0), nil))
	if atomic.LoadInt32(&good.taskCallCount) != 0 {
		t.Fatalf("pinned playback was recovered onto another worker")
	}
	if strings.Contains(rec.Body.String(), "ffmpeg exit: success") {
		t.Fatalf("stream must end as a failure, got %q", rec.Body.String())
	}
	// Plex's retry with the same UUID must not land elsewhere either.
	rec = postTask(t, taskBody(t, "retry", plexArgs(plexA, "00000000-0000-0000-0000-000000000002", 0), nil))
	if rec.Code == 200 && atomic.LoadInt32(&good.taskCallCount) != 0 {
		t.Fatalf("retry migrated to another worker")
	}
}

// ---------------------------------------------------------------------------
// Table: leases, expiry, bounds, persistence

type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *fakeClock) now() time.Time      { c.mu.Lock(); defer c.mu.Unlock(); return c.t }
func (c *fakeClock) add(d time.Duration) { c.mu.Lock(); c.t = c.t.Add(d); c.mu.Unlock() }

func newTestTable(t *testing.T, mut func(*affinityConfig)) (*affinityTable, *fakeClock) {
	t.Helper()
	cfg := defaultAffinityConfig()
	cfg.idleTTL = time.Minute
	cfg.failedTTL = 30 * time.Second
	if mut != nil {
		mut(&cfg)
	}
	tab := newAffinityTable(cfg)
	clk := &fakeClock{t: time.Unix(1_700_000_000, 0)}
	tab.now = clk.now
	return tab, clk
}

// pinKey makes a new pinned key with one active lease.
func pinKey(t *testing.T, tab *affinityTable, key, url string) *affinityLease {
	t.Helper()
	d := tab.resolve(context.Background(), key)
	if d.mode != pinNew {
		t.Fatalf("resolve(%s) mode=%v want new", key, d.mode)
	}
	return tab.accepted(d.entry, url)
}

func TestAffinityTable_ActivePlaybackNeverExpires(t *testing.T) {
	tab, clk := newTestTable(t, nil)
	l := pinKey(t, tab, "k", "http://w1")
	clk.add(6 * time.Hour) // very long movie
	tab.sweep()
	d := followOnce(tab, "k")
	if d.mode != pinFollow || d.workerURL != "http://w1" {
		t.Fatalf("long-running playback lost its pin: %+v", d)
	}
	l.release()
	clk.add(59 * time.Second) // short gap between jobs
	if d := followOnce(tab, "k"); d.mode != pinFollow {
		t.Fatalf("pin lost during short idle gap: %v", d.mode)
	}
	clk.add(2 * time.Minute)
	tab.sweep()
	if tab.len() != 0 {
		t.Fatalf("idle entry not expired")
	}
	if d := tab.resolve(context.Background(), "k"); d.mode != pinNew {
		t.Fatalf("expired key should start fresh, got %v", d.mode)
	}
}

func TestAffinityTable_StaleReleaseIsHarmless(t *testing.T) {
	tab, clk := newTestTable(t, nil)
	oldJob := pinKey(t, tab, "k", "http://w1")
	d := tab.resolve(context.Background(), "k")
	newJob := tab.accepted(d.entry, "http://w1")
	tab.unreserve(d.entry) // dispatch finished; the lease keeps it live
	oldJob.release()
	oldJob.release() // delayed duplicate cleanup
	if a := tab.activeJobs("k"); a != 1 {
		t.Fatalf("active=%d want 1 (new job still running)", a)
	}
	clk.add(10 * time.Minute)
	tab.sweep()
	if d := followOnce(tab, "k"); d.mode != pinFollow {
		t.Fatalf("running new job's pin expired after stale release: %v", d.mode)
	}
	// Tombstoned while newJob still runs: the tombstone must outlive the job,
	// however long it runs, and only then start its refusal window.
	tab.fail(d.entry, "test")
	clk.add(time.Hour)
	tab.sweep()
	if d := tab.resolve(context.Background(), "k"); d.mode != pinRejected {
		t.Fatalf("tombstone expired under a running job: %v", d.mode)
	}
	newJob.release()
	clk.add(29 * time.Second)
	if d := tab.resolve(context.Background(), "k"); d.mode != pinRejected {
		t.Fatalf("refusal window must start when the last job ends: %v", d.mode)
	}
	clk.add(2 * time.Second)
	tab.sweep()
	// Entry replaced: late duplicate releases of old leases must not touch
	// the new entry.
	fresh := pinKey(t, tab, "k", "http://w2")
	newJob.release()
	oldJob.release()
	if a := tab.activeJobs("k"); a != 1 {
		t.Fatalf("stale lease from a replaced entry changed the new entry: active=%d", a)
	}
	fresh.release()
}

// followOnce resolves a follow decision and immediately ends its reservation,
// as dispatchPinned does when a dispatch finishes.
func followOnce(tab *affinityTable, key string) affinityDecision {
	d := tab.resolve(context.Background(), key)
	if d.mode == pinFollow {
		tab.unreserve(d.entry)
	}
	return d
}

func TestAffinityTable_AbandonUnblocksWaiters(t *testing.T) {
	tab, _ := newTestTable(t, nil)
	d := tab.resolve(context.Background(), "k")
	if d.mode != pinNew {
		t.Fatal("want new")
	}
	got := make(chan affinityDecision, 1)
	go func() { got <- tab.resolve(context.Background(), "k") }()
	time.Sleep(20 * time.Millisecond)
	tab.abandon(d.entry) // first request found no worker
	select {
	case d2 := <-got:
		if d2.mode != pinNew {
			t.Fatalf("waiter should take over assignment, got %v", d2.mode)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("waiter not released by abandon")
	}
}

func TestAffinityTable_TombstoneExpires(t *testing.T) {
	tab, clk := newTestTable(t, nil)
	l := pinKey(t, tab, "k", "http://w1")
	d := tab.resolve(context.Background(), "k")
	tab.fail(d.entry, "worker removed")
	tab.unreserve(d.entry)
	if d := tab.resolve(context.Background(), "k"); d.mode != pinRejected {
		t.Fatalf("want rejected, got %v", d.mode)
	}
	l.release()
	clk.add(31 * time.Second)
	if d := tab.resolve(context.Background(), "k"); d.mode != pinNew {
		t.Fatalf("tombstone should expire, got %v", d.mode)
	}
}

// A full table fails closed: no pin is evicted (its next seek could migrate)
// and no new identified playback runs unprotected. Space returns as idle pins
// expire.
func TestAffinityTable_BoundedFailsClosed(t *testing.T) {
	tab, clk := newTestTable(t, func(c *affinityConfig) { c.maxEntries = 2 })
	a := pinKey(t, tab, "a", "http://w")      // running
	pinKey(t, tab, "b", "http://w").release() // idle, within idle TTL
	if d := tab.resolve(context.Background(), "c"); d.mode != pinFull {
		t.Fatalf("full table: want full (refuse), got %v", d.mode)
	}
	if !tab.has("a") || !tab.has("b") {
		t.Fatalf("pins must not be evicted to make room")
	}
	if d := followOnce(tab, "b"); d.mode != pinFollow {
		t.Fatalf("existing idle pin must still be followed: %v", d.mode)
	}
	clk.add(2 * time.Minute) // b's idle TTL passes; a still running
	if d := tab.resolve(context.Background(), "c"); d.mode != pinNew {
		t.Fatalf("expired idle pin should free space: %v", d.mode)
	}
	if !tab.has("a") {
		t.Fatalf("running pin must never be dropped")
	}
	a.release()
}

// A follow decision reserves its entry until the dispatch ends, so it can't
// expire between resolve and the worker accepting.
func TestAffinityTable_FollowReservationBlocksExpiry(t *testing.T) {
	tab, clk := newTestTable(t, nil)
	pinKey(t, tab, "k", "http://w1").release()
	d := tab.resolve(context.Background(), "k")
	clk.add(10 * time.Minute) // long wait on a busy pinned worker
	tab.sweep()
	if !tab.has("k") {
		t.Fatalf("reserved entry expired mid-dispatch")
	}
	tab.accepted(d.entry, "http://w1").release()
	tab.unreserve(d.entry)
	tab.unreserve(d.entry) // extra unreserve is harmless
	clk.add(2 * time.Minute)
	tab.sweep()
	if tab.has("k") {
		t.Fatalf("entry should expire once idle")
	}
}

func TestAffinityTable_PersistsAcrossRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "affinity.json")
	tab, clk := newTestTable(t, func(c *affinityConfig) { c.stateFile = path })
	running := pinKey(t, tab, kRun, "http://w1")
	pinKey(t, tab, kIdle, "http://w2").release()
	followOnce(tab, kIdle)
	pinKey(t, tab, kDead, "http://w3").release()
	dd := tab.resolve(context.Background(), kDead)
	tab.fail(dd.entry, "gone")
	tab.unreserve(dd.entry)
	_ = running // orchestrator "crashes" with this job still running

	if _, err := os.Stat(path); err != nil {
		t.Fatalf("state file not written: %v", err)
	}
	if b, _ := os.ReadFile(path); strings.Contains(string(b), "SECRET") {
		t.Fatal("state file must not contain argv/tokens")
	}

	// "Restart": a new table loads the file.
	tab2, clk2 := newTestTable(t, func(c *affinityConfig) { c.stateFile = path })
	clk2.t = clk.now().Add(20 * time.Second) // within the 30s tombstone TTL
	if err := tab2.load(); err != nil {
		t.Fatalf("load: %v", err)
	}
	if d := tab2.resolve(context.Background(), kRun); d.mode != pinFollow || d.workerURL != "http://w1" {
		t.Fatalf("running playback lost pin across restart: %+v", d)
	}
	if d := tab2.resolve(context.Background(), kIdle); d.mode != pinFollow || d.workerURL != "http://w2" {
		t.Fatalf("idle pin lost across restart: %+v", d)
	}
	if d := tab2.resolve(context.Background(), kDead); d.mode != pinRejected {
		t.Fatalf("tombstone lost across restart: %v", d.mode)
	}
	// Previously-running entry gets a fresh idle window from load time.
	clk2.add(55 * time.Second)
	tab2.sweep()
	if !tab2.has(kRun) {
		t.Fatalf("restored running entry expired too early")
	}
	// Corrupt file → empty table, no crash.
	_ = os.WriteFile(path, []byte("{not json"), 0o600)
	tab3, _ := newTestTable(t, func(c *affinityConfig) { c.stateFile = path })
	if err := tab3.load(); err == nil {
		t.Fatalf("want error for corrupt state")
	}
	if tab3.len() != 0 {
		t.Fatalf("corrupt state should load nothing")
	}
}

func TestAffinityConfig_FromEnv(t *testing.T) {
	t.Setenv("SCALEPLEX_SESSION_AFFINITY", "0")
	t.Setenv("SCALEPLEX_AFFINITY_IDLE_TTL_SECONDS", "42")
	t.Setenv("SCALEPLEX_AFFINITY_WAIT_SECONDS", "7")
	t.Setenv("SCALEPLEX_AFFINITY_FAILED_TTL_SECONDS", "9")
	t.Setenv("SCALEPLEX_AFFINITY_MAX_ENTRIES", "11")
	t.Setenv("SCALEPLEX_AFFINITY_STATE_FILE", "/tmp/x.json")
	c := affinityConfigFromEnv()
	if c.enabled || c.idleTTL != 42*time.Second || c.wait != 7*time.Second ||
		c.failedTTL != 9*time.Second || c.maxEntries != 11 || c.stateFile != "/tmp/x.json" {
		t.Fatalf("bad config: %+v", c)
	}
	t.Setenv("SCALEPLEX_SESSION_AFFINITY", "")
	if !affinityConfigFromEnv().enabled {
		t.Fatalf("affinity should default on")
	}
}

// Logs carry a short non-secret form of the key only.
func TestAffinityLogLabel_NoSecrets(t *testing.T) {
	k := affinityKeyFor(plexArgs(plexA, "j", 0), map[string]string{"SCALEPLEX_PMS_INSTANCE_ID": "machine-xyz"})
	l := affinityLabel(k)
	if strings.Contains(l, "machine-xyz") || strings.Contains(l, plexA) || strings.Contains(l, "SECRET") {
		t.Fatalf("label leaks identifiers: %q", l)
	}
	if !strings.Contains(l, plexA[:8]) {
		t.Fatalf("label should include a short session prefix: %q", l)
	}
}

// Dispatch-level: a full table refuses the new playback (503) instead of
// scheduling it without protection; existing pins keep working.
func TestAffinity_FullTableRefusesNewPlayback(t *testing.T) {
	resetGlobals()
	withAffinity(t, func(c *affinityConfig) { c.maxEntries = 1 })
	w1 := &stubWorker{}
	startStub(t, w1)
	if rec := postTask(t, taskBody(t, "a1", plexArgs(plexA, "00000000-0000-0000-0000-000000000001", 0), nil)); rec.Code != 200 {
		t.Fatalf("first playback: %d", rec.Code)
	}
	rec := postTask(t, taskBody(t, "b1", plexArgs(plexB, "00000000-0000-0000-0000-000000000001", 0), nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("full table: status=%d want 503", rec.Code)
	}
	if got := atomic.LoadInt32(&w1.taskCallCount); got != 1 {
		t.Fatalf("refused playback reached a worker: calls=%d", got)
	}
	if rec := postTask(t, taskBody(t, "a2", plexArgs(plexA, "00000000-0000-0000-0000-000000000002", 60), nil)); rec.Code != 200 {
		t.Fatalf("existing playback seek: %d", rec.Code)
	}
	if a := aff.activeJobs(affinityKeyFor(plexArgs(plexA, "x", 0), nil)); a != 0 {
		t.Fatalf("leases leaked: %d", a)
	}
	aff.mu.Lock()
	e := aff.m[affinityKeyFor(plexArgs(plexA, "x", 0), nil)]
	pending := e.pending
	aff.mu.Unlock()
	if pending != 0 {
		t.Fatalf("follow reservation leaked: pending=%d", pending)
	}
}

// silentHandler reads the /task request, then drops the connection without
// answering — the worker may have started ffmpeg, but the orchestrator never
// sees response headers.
func silentHandler(t *testing.T, calls *int32) http.Handler {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("/capability", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"ffmpeg_ok":true}`))
	})
	mux.HandleFunc("/task/", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusAccepted) })
	mux.HandleFunc("/task", func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(calls, 1)
		_, _ = io.Copy(io.Discard, r.Body)
		conn, _, err := w.(http.Hijacker).Hijack()
		if err != nil {
			t.Errorf("hijack: %v", err)
			return
		}
		conn.Close()
	})
	return mux
}

// A lost response is ambiguous — the first worker may already be
// encoding. A new identified playback must not fall through to another worker.
func TestAffinity_LostResponseDoesNotFallThrough(t *testing.T) {
	resetGlobals()
	withAffinity(t, nil)
	var silentCalls int32
	silent := httptest.NewServer(silentHandler(t, &silentCalls))
	defer silent.Close()
	addWorker(t, silent.URL, 0, 0, true) // ranks first
	good := &stubWorker{capability: capabilityResponse{FFmpegOK: true}}
	goodSrv := httptest.NewServer(good.handler())
	defer goodSrv.Close()
	addWorker(t, goodSrv.URL, 5, 0, true)

	rec := postTask(t, taskBody(t, "first", plexArgs(plexA, "00000000-0000-0000-0000-000000000001", 0), nil))
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("status=%d want 502", rec.Code)
	}
	if atomic.LoadInt32(&good.taskCallCount) != 0 {
		t.Fatalf("ambiguous first job fell through to a second worker")
	}
	d := followOnce(aff, affinityKeyFor(plexArgs(plexA, "x", 0), nil))
	if d.mode != pinFollow || d.workerURL != silent.URL {
		t.Fatalf("playback should be pinned to the worker that may be encoding: %+v", d)
	}
}

// A refused dial proves the worker never saw the job: falling through is safe.
func TestAffinity_DialFailureStillFallsThrough(t *testing.T) {
	resetGlobals()
	withAffinity(t, nil)
	addWorker(t, deadURL(t), 0, 0, true) // ranks first
	good := &stubWorker{capability: capabilityResponse{FFmpegOK: true}}
	goodSrv := httptest.NewServer(good.handler())
	defer goodSrv.Close()
	addWorker(t, goodSrv.URL, 5, 0, true)

	if rec := postTask(t, taskBody(t, "first", plexArgs(plexA, "00000000-0000-0000-0000-000000000001", 0), nil)); rec.Code != 200 {
		t.Fatalf("status=%d", rec.Code)
	}
	d := followOnce(aff, affinityKeyFor(plexArgs(plexA, "x", 0), nil))
	if d.workerURL != goodSrv.URL {
		t.Fatalf("pin=%q want %q", d.workerURL, goodSrv.URL)
	}
}

// Jobs without a Plex identity keep the old fall-through on a lost response.
func TestAffinity_LostResponseNoKeyKeepsOldBehaviour(t *testing.T) {
	resetGlobals()
	withAffinity(t, nil)
	var silentCalls int32
	silent := httptest.NewServer(silentHandler(t, &silentCalls))
	defer silent.Close()
	addWorker(t, silent.URL, 0, 0, true)
	good := &stubWorker{capability: capabilityResponse{FFmpegOK: true}}
	goodSrv := httptest.NewServer(good.handler())
	defer goodSrv.Close()
	addWorker(t, goodSrv.URL, 5, 0, true)
	if rec := runTask(t, "nokey"); rec.Code != 200 || atomic.LoadInt32(&good.taskCallCount) != 1 {
		t.Fatalf("no-key job: status=%d good calls=%d", rec.Code, good.taskCallCount)
	}
}

// A seek already waiting on its pinned worker must stop once
// another request tombstones the playback.
func TestAffinity_WaitingSeekStopsWhenTombstoned(t *testing.T) {
	resetGlobals()
	withAffinity(t, func(c *affinityConfig) { c.wait = 5 * time.Second })
	w1 := &stubWorker{}
	startStub(t, w1)
	postTask(t, taskBody(t, "first", plexArgs(plexA, "00000000-0000-0000-0000-000000000001", 0), nil))
	atomic.StoreInt32(&w1.rejectN, 1<<20) // pinned worker full: the seek waits

	done := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		done <- postTask(t, taskBody(t, "seek", plexArgs(plexA, "00000000-0000-0000-0000-000000000002", 60), nil))
	}()
	key := affinityKeyFor(plexArgs(plexA, "x", 0), nil)
	waitFor(t, func() bool { return atomic.LoadInt32(&w1.rejectedCallCount) >= 2 })
	aff.mu.Lock()
	e := aff.m[key]
	aff.mu.Unlock()
	aff.fail(e, "test: worker lost")
	atomic.StoreInt32(&w1.rejectN, 0) // worker frees up — must still not start
	select {
	case rec := <-done:
		if rec.Code != http.StatusConflict {
			t.Fatalf("status=%d want 409", rec.Code)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("waiting seek did not stop after tombstone")
	}
	if got := atomic.LoadInt32(&w1.taskCallCount) - atomic.LoadInt32(&w1.rejectedCallCount); got != 1 {
		t.Fatalf("tombstoned seek started on the worker: accepted=%d", got)
	}
}

// A tombstone saved while a job was running must not lapse on
// reload just because the restart took longer than failedTTL.
func TestAffinityTable_RestoredActiveTombstoneRestartsWindow(t *testing.T) {
	path := filepath.Join(t.TempDir(), "affinity.json")
	tab, clk := newTestTable(t, func(c *affinityConfig) { c.stateFile = path })
	l := pinKey(t, tab, kRun, "http://w1") // job running
	d := tab.resolve(context.Background(), kRun)
	tab.fail(d.entry, "gone")
	tab.unreserve(d.entry)
	_ = l // orchestrator dies with the job still running

	tab2, clk2 := newTestTable(t, func(c *affinityConfig) { c.stateFile = path })
	clk2.t = clk.now().Add(10 * time.Minute) // well past failedTTL (30s)
	if err := tab2.load(); err != nil {
		t.Fatal(err)
	}
	if d := tab2.resolve(context.Background(), kRun); d.mode != pinRejected {
		t.Fatalf("restored tombstone of a running playback lapsed: %v", d.mode)
	}
	clk2.add(31 * time.Second)
	if d := tab2.resolve(context.Background(), kRun); d.mode != pinNew {
		t.Fatalf("restored tombstone should lapse failedTTL after load: %v", d.mode)
	}
}

// Long pause: Plex may stop the transcode while paused; resuming 20+
// minutes later must still reach the same worker with default settings.
func TestAffinityConfig_DefaultCoversLongPause(t *testing.T) {
	if got := defaultAffinityConfig().idleTTL; got < time.Hour {
		t.Fatalf("default idle TTL %s too short for a paused playback", got)
	}
}

// Realistic persisted keys: 16-hex scope hash + ":" + Plex UUID.
const (
	kRun  = "0123456789abcdef:aaaaaaaa-0000-0000-0000-000000000001"
	kIdle = "0123456789abcdef:aaaaaaaa-0000-0000-0000-000000000002"
	kDead = "0123456789abcdef:aaaaaaaa-0000-0000-0000-000000000003"
)

// Incompatible or invalid state must refuse to load, not load empty.
func TestAffinityTable_LoadRejectsIncompatibleState(t *testing.T) {
	ts := `"2026-01-01T00:00:00Z"`
	cases := map[string]string{
		"null":            `null`,
		"empty object":    `{}`,
		"wrong version":   `{"version":2,"entries":[]}`,
		"missing entries": `{"version":1}`,
		"unknown field":   `{"version":1,"entries":[],"extra":true}`,
		"bad key":         `{"version":1,"entries":[{"key":"k","worker":"http://w","last_seen":` + ts + `}]}`,
		"no worker":       `{"version":1,"entries":[{"key":"` + kRun + `","last_seen":` + ts + `}]}`,
		"failed no until": `{"version":1,"entries":[{"key":"` + kRun + `","failed":true,"last_seen":` + ts + `}]}`,
		"trailing":        `{"version":1,"entries":[]}{}`,
	}
	for name, body := range cases {
		path := filepath.Join(t.TempDir(), "s.json")
		_ = os.WriteFile(path, []byte(body), 0o600)
		tab, _ := newTestTable(t, func(c *affinityConfig) { c.stateFile = path })
		if err := tab.load(); err == nil {
			t.Errorf("%s: load accepted incompatible state", name)
		}
		if tab.len() != 0 {
			t.Errorf("%s: partial load", name)
		}
	}
	// A valid empty state is fine.
	path := filepath.Join(t.TempDir(), "s.json")
	_ = os.WriteFile(path, []byte(`{"version":1,"entries":[]}`), 0o600)
	tab, _ := newTestTable(t, func(c *affinityConfig) { c.stateFile = path })
	if err := tab.load(); err != nil {
		t.Fatalf("valid empty state: %v", err)
	}
}

// Failed state writes: new playbacks are refused until a write succeeds, so
// no pin exists only in memory; existing pins keep working.
func TestAffinityTable_PersistFailureFailsClosed(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "sub", "s.json") // parent missing → writes fail
	tab, _ := newTestTable(t, func(c *affinityConfig) { c.stateFile = path })
	l := pinKey(t, tab, kRun, "http://w1") // this write fails
	if !tab.persistFailing() {
		t.Fatal("write failure not detected")
	}
	if d := tab.resolve(context.Background(), kIdle); d.mode != pinUnsafe {
		t.Fatalf("new playback during persist failure: want unsafe, got %v", d.mode)
	}
	if d := followOnce(tab, kRun); d.mode != pinFollow {
		t.Fatalf("existing pin must keep working: %v", d.mode)
	}
	if err := os.MkdirAll(filepath.Join(dir, "sub"), 0o700); err != nil {
		t.Fatal(err)
	}
	tab.save() // janitor retry
	if tab.persistFailing() {
		t.Fatal("recovery not detected")
	}
	if d := tab.resolve(context.Background(), kIdle); d.mode != pinNew {
		t.Fatalf("after recovery: want new, got %v", d.mode)
	}
	// The earlier in-memory pin is now on disk.
	tab2, _ := newTestTable(t, func(c *affinityConfig) { c.stateFile = path })
	if err := tab2.load(); err != nil {
		t.Fatal(err)
	}
	if d := followOnce(tab2, kRun); d.mode != pinFollow || d.workerURL != "http://w1" {
		t.Fatalf("pin lost across restart: %+v", d)
	}
	l.release()
}

// failingHandler answers /task with 500 (spawn failure): nothing started.
func failingHandler(calls *int32) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/capability", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"ffmpeg_ok":true}`))
	})
	mux.HandleFunc("/task/", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusNotFound) })
	mux.HandleFunc("/task", func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(calls, 1)
		http.Error(w, "spawn: exec format error", http.StatusInternalServerError)
	})
	return mux
}

// A worker's HTTP 500 counted as accepted and could pin a playback to
// a worker that never started it.
func TestAffinity_Worker500IsNotAccepted(t *testing.T) {
	resetGlobals()
	withAffinity(t, nil)
	var failCalls int32
	bad := httptest.NewServer(failingHandler(&failCalls))
	defer bad.Close()
	addWorker(t, bad.URL, 0, 0, true) // ranks first
	good := &stubWorker{capability: capabilityResponse{FFmpegOK: true}}
	goodSrv := httptest.NewServer(good.handler())
	defer goodSrv.Close()
	addWorker(t, goodSrv.URL, 5, 0, true)

	if rec := postTask(t, taskBody(t, "first", plexArgs(plexA, "00000000-0000-0000-0000-000000000001", 0), nil)); rec.Code != 200 {
		t.Fatalf("status=%d body=%q", rec.Code, rec.Body.String())
	}
	key := affinityKeyFor(plexArgs(plexA, "x", 0), nil)
	if d := followOnce(aff, key); d.workerURL != goodSrv.URL {
		t.Fatalf("pinned to %q, want the worker that actually started the job %q", d.workerURL, goodSrv.URL)
	}
	if sessions.get("first") != "" {
		t.Fatalf("kill route left behind")
	}
}

// A pinned worker's 500 is reported (no tombstone, no migration).
func TestAffinity_PinnedWorker500RelaysAndKeepsPin(t *testing.T) {
	resetGlobals()
	withAffinity(t, nil)
	var failCalls int32
	flaky := &stubWorker{}
	srv, _ := startStub(t, flaky)
	postTask(t, taskBody(t, "first", plexArgs(plexA, "00000000-0000-0000-0000-000000000001", 0), nil))
	other := &stubWorker{}
	startStub(t, other)
	// Swap the pinned worker's handler to a failing one at the same URL.
	srv.Config.Handler = failingHandler(&failCalls)

	rec := postTask(t, taskBody(t, "seek", plexArgs(plexA, "00000000-0000-0000-0000-000000000002", 60), nil))
	if rec.Code != http.StatusInternalServerError || !strings.Contains(rec.Body.String(), "spawn") {
		t.Fatalf("status=%d body=%q, want relayed 500", rec.Code, rec.Body.String())
	}
	if atomic.LoadInt32(&other.taskCallCount) != 0 {
		t.Fatalf("migrated after a 500")
	}
	if d := followOnce(aff, affinityKeyFor(plexArgs(plexA, "x", 0), nil)); d.mode != pinFollow || d.workerURL != srv.URL {
		t.Fatalf("pin lost or tombstoned after a 500: %+v", d)
	}
}

// A probe that started before a dispatch failure must not mark the
// worker healthy again.
func TestProbe_StaleResultDoesNotResurrect(t *testing.T) {
	resetGlobals()
	release := make(chan struct{})
	entered := make(chan struct{})
	var first sync.Once
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		first.Do(func() { // only the first (stale) probe blocks
			close(entered)
			<-release
		})
		_, _ = w.Write([]byte(`{"ffmpeg_ok":true}`))
	}))
	defer srv.Close()
	wk := addWorker(t, srv.URL, 0, 0, true)
	done := make(chan struct{})
	go func() { probeWorker(&http.Client{Timeout: 5 * time.Second}, wk); close(done) }()
	<-entered
	time.Sleep(5 * time.Millisecond)
	wk.markDown("dispatch: connection reset") // newer evidence
	close(release)
	<-done
	if _, _, _, healthy := wk.snapshot(); healthy {
		t.Fatalf("stale probe resurrected a worker that failed after the probe started")
	}
	probeWorker(&http.Client{Timeout: 5 * time.Second}, wk) // a fresh probe decides
	if _, _, _, healthy := wk.snapshot(); !healthy {
		t.Fatalf("fresh probe should restore the worker")
	}
}

// With affinity off, a second failover re-derived resume flags from
// the already-resumed body, dropped the checkpoint and restarted at a stale
// position.
func TestRecover_SecondMoveUsesCurrentCheckpoint(t *testing.T) {
	resetGlobals()
	withAffinity(t, func(c *affinityConfig) { c.enabled = false })
	withRecoveryWait(t, time.Second)
	prev := cpCache
	cpCache = newCheckpointCache(time.Minute)
	t.Cleanup(func() { cpCache = prev })
	const plexID = "cccccccc-1111-2222-3333-444444444444"
	d1mux := dyingHandler(t, "[stderr] a\n")
	d1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/task" {
			// Worker 1 reached segment 10 before dying (checkpoint poll).
			cpCache.put(plexID, &resumeHint{OriginalSeek: 0, SegmentTime: 1, LastSeq: 10, UpdatedAt: time.Now()})
		}
		d1mux.ServeHTTP(w, r)
	}))
	defer d1.Close()
	var bodies []taskRequest
	var mu sync.Mutex
	d2mux := dyingHandler(t, "[stderr] b\n")
	d2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/task" {
			var req taskRequest
			b, _ := io.ReadAll(r.Body)
			_ = json.Unmarshal(b, &req)
			mu.Lock()
			bodies = append(bodies, req)
			mu.Unlock()
			// Worker 2 got further before dying.
			cpCache.put(plexID, &resumeHint{OriginalSeek: 0, SegmentTime: 1, LastSeq: 25, UpdatedAt: time.Now()})
			r.Body = io.NopCloser(strings.NewReader(string(b)))
		}
		d2mux.ServeHTTP(w, r)
	}))
	defer d2.Close()
	var finalArgs []string
	good := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/task" {
			_, _ = w.Write([]byte(`{"ffmpeg_ok":true}`))
			return
		}
		var req taskRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		mu.Lock()
		finalArgs = req.Args
		mu.Unlock()
		_, _ = io.WriteString(w, "[scaleplex] ffmpeg exit: success\n")
	}))
	defer good.Close()
	addWorker(t, d1.URL, 0, 0, true)
	addWorker(t, d2.URL, 1, 0, true)
	addWorker(t, good.URL, 2, 0, true)

	args := []string{"-ss", "0", "-i", "/m.mkv", "-progressurl",
		"http://127.0.0.1:32400/video/:/transcode/session/" + plexID + "/job/progress"}
	rec := postTask(t, taskBody(t, "mv", args, nil))
	if !strings.Contains(rec.Body.String(), "ffmpeg exit: success") {
		t.Fatalf("did not reach the third worker: %q", rec.Body.String())
	}
	mu.Lock()
	defer mu.Unlock()
	if got := argAfter(finalArgs, "-ss"); got != "25.000" {
		t.Fatalf("second move resumed at -ss %q, want 25.000 (args=%v)", got, finalArgs)
	}
	if got := argAfter(finalArgs, "-segment_start_number"); got != "26" {
		t.Fatalf("second move segment start %q, want 26", got)
	}
}

func argAfter(args []string, flag string) string {
	for i := 0; i < len(args)-1; i++ {
		if args[i] == flag {
			return args[i+1]
		}
	}
	return ""
}

// A new playback whose pin can't be saved must not be served: a restart
// would forget the pin while the client holds that worker's init.
func TestAffinity_UnsavedFirstAssignmentIsNotServed(t *testing.T) {
	resetGlobals()
	dir := t.TempDir()
	path := filepath.Join(dir, "missing", "state.json") // parent absent → writes fail
	withAffinity(t, func(c *affinityConfig) { c.stateFile = path })
	w1 := &stubWorker{}
	srv1, _ := startStub(t, w1)

	rec := postTask(t, taskBody(t, "first", plexArgs(plexA, "00000000-0000-0000-0000-000000000001", 0), nil))
	if rec.Code == http.StatusOK {
		t.Fatalf("first assignment served although its pin was not saved")
	}
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status=%d want 503", rec.Code)
	}
	if strings.Contains(rec.Body.String(), "ffmpeg exit") {
		t.Fatalf("worker output reached PMS: %q", rec.Body.String())
	}
	// Further new playbacks are refused while writes fail.
	if rec := postTask(t, taskBody(t, "other", plexArgs(plexB, "00000000-0000-0000-0000-000000000001", 0), nil)); rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("new playback during persist failure: %d", rec.Code)
	}
	// Storage recovers; the janitor's retry persists the in-memory pin.
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := aff.save(); err != nil {
		t.Fatalf("save after recovery: %v", err)
	}
	if rec := postTask(t, taskBody(t, "retry", plexArgs(plexA, "00000000-0000-0000-0000-000000000002", 0), nil)); rec.Code != 200 {
		t.Fatalf("retry after recovery: %d", rec.Code)
	}
	// "Restart": the saved file keeps the pin.
	tab2 := newAffinityTable(aff.cfg)
	if err := tab2.load(); err != nil {
		t.Fatal(err)
	}
	if d := followOnce(tab2, affinityKeyFor(plexArgs(plexA, "x", 0), nil)); d.mode != pinFollow || d.workerURL != srv1.URL {
		t.Fatalf("pin not durable after recovery: %+v", d)
	}
}

func TestAffinityTable_LoadRejectsDuplicatesAndTrailingJSON(t *testing.T) {
	ts := `"2026-01-01T00:00:00Z"`
	entry := func(worker string) string {
		return `{"key":"` + kRun + `","worker":"` + worker + `","last_seen":` + ts + `}`
	}
	cases := map[string]string{
		"duplicate key":    `{"version":1,"entries":[` + entry("http://w1") + `,` + entry("http://w2") + `]}`,
		"trailing bracket": `{"version":1,"entries":[]}]`,
		"trailing brace":   `{"version":1,"entries":[]}}`,
		"second object":    `{"version":1,"entries":[]} {"version":1,"entries":[]}`,
	}
	for name, body := range cases {
		path := filepath.Join(t.TempDir(), "s.json")
		_ = os.WriteFile(path, []byte(body), 0o600)
		tab, _ := newTestTable(t, func(c *affinityConfig) { c.stateFile = path })
		if err := tab.load(); err == nil {
			t.Errorf("%s: accepted", name)
		}
		if tab.len() != 0 {
			t.Errorf("%s: partial load", name)
		}
	}
	// Trailing whitespace is fine.
	path := filepath.Join(t.TempDir(), "s.json")
	_ = os.WriteFile(path, []byte(`{"version":1,"entries":[`+entry("http://w1")+`]}`+"\n\n"), 0o600)
	tab, _ := newTestTable(t, func(c *affinityConfig) { c.stateFile = path })
	if err := tab.load(); err != nil {
		t.Fatalf("valid state with trailing newline: %v", err)
	}
}

// Real Plex progress URL with a non-UUID transcode-session id, from the
// repository's argv corpus (test/corpus/nvenc/persistent).
const realNonUUIDProgressURL = "http://127.0.0.1:32400/video/:/transcode/session/rm-15-1606-510193158/3196a5c5-5174-4ee6-a24b-536efe361601/progress"

func TestPlaybackID_NonUUIDFromRealProgressURL(t *testing.T) {
	args := []string{"-i", "/m.mkv", "-progressurl", realNonUUIDProgressURL}
	if got := playbackIDFromArgs(args); got != "rm-15-1606-510193158" {
		t.Fatalf("id=%q", got)
	}
	// Same playback, next job (seek): new job UUID, same session id.
	seek := []string{"-ss", "600", "-i", "/m.mkv", "-progressurl",
		"http://127.0.0.1:32400/video/:/transcode/session/rm-15-1606-510193158/9905b5e9-c7ba-4b89-9e60-dfd23ffbef6d/progress"}
	env := map[string]string{"SCALEPLEX_PMS_INSTANCE_ID": "srv"}
	if k1, k2 := affinityKeyFor(args, env), affinityKeyFor(seek, env); k1 == "" || k1 != k2 {
		t.Fatalf("non-UUID playback keys differ across jobs: %q vs %q", k1, k2)
	}
	// A different id is a different playback.
	other := []string{"-progressurl", "http://127.0.0.1:32400/video/:/transcode/session/rm-15-1606-491584888/x/progress"}
	if affinityKeyFor(other, env) == affinityKeyFor(args, env) {
		t.Fatal("different session ids must not share a key")
	}
	// Non-UUID ids keep their case; UUIDs normalise.
	if got := playbackIDFromArgs([]string{"-progressurl", "http://x/transcode/session/AbC-1/j/progress?x=1"}); got != "AbC-1" {
		t.Fatalf("id=%q", got)
	}
	// The checkpoint cache's parser is unchanged (UUID only).
	if got := plexSessionFromArgs(args); got != "" {
		t.Fatalf("checkpoint parser should still ignore non-UUID ids, got %q", got)
	}
	if l := affinityLabel(affinityKeyFor(args, env)); !strings.Contains(l, "plex=rm-15-16") {
		t.Fatalf("label=%q", l)
	}
	if l := affinityLabel("0123456789abcdef:ab"); l != "plex=ab srv=01234567" {
		t.Fatalf("short-id label=%q", l)
	}
}

// End to end: seeks of a non-UUID playback stay on one worker.
func TestAffinity_NonUUIDSeekFollowsPin(t *testing.T) {
	resetGlobals()
	withAffinity(t, nil)
	roundRobin(t)
	w1, w2 := &stubWorker{}, &stubWorker{}
	startStub(t, w1)
	startStub(t, w2)
	for i := 0; i < 4; i++ {
		args := []string{"-ss", fmt.Sprint(i * 300), "-i", "/m.mkv", "-progressurl",
			fmt.Sprintf("http://127.0.0.1:32400/video/:/transcode/session/rm-15-1606-510193158/%08d-0000-0000-0000-000000000000/progress", i)}
		if rec := postTask(t, taskBody(t, fmt.Sprintf("j%d", i), args, nil)); rec.Code != 200 {
			t.Fatalf("seek %d: %d", i, rec.Code)
		}
	}
	c1, c2 := atomic.LoadInt32(&w1.taskCallCount), atomic.LoadInt32(&w2.taskCallCount)
	if !(c1 == 4 && c2 == 0) && !(c1 == 0 && c2 == 4) {
		t.Fatalf("non-UUID playback split across workers: w1=%d w2=%d", c1, c2)
	}
}

// Persisted non-UUID keys load; keys with bad characters do not.
func TestAffinityTable_PersistsNonUUIDKeys(t *testing.T) {
	path := filepath.Join(t.TempDir(), "s.json")
	tab, _ := newTestTable(t, func(c *affinityConfig) { c.stateFile = path })
	key := "0123456789abcdef:rm-15-1606-510193158"
	pinKey(t, tab, key, "http://w1").release()
	tab2, _ := newTestTable(t, func(c *affinityConfig) { c.stateFile = path })
	if err := tab2.load(); err != nil {
		t.Fatalf("load: %v", err)
	}
	if d := followOnce(tab2, key); d.mode != pinFollow || d.workerURL != "http://w1" {
		t.Fatalf("non-UUID pin lost: %+v", d)
	}
	bad := `{"version":1,"entries":[{"key":"0123456789abcdef:has space","worker":"http://w","last_seen":"2026-01-01T00:00:00Z"}]}`
	_ = os.WriteFile(path, []byte(bad), 0o600)
	tab3, _ := newTestTable(t, func(c *affinityConfig) { c.stateFile = path })
	if err := tab3.load(); err == nil {
		t.Fatal("key with invalid characters accepted")
	}
}

// Plex Web sends a 24-character alphanumeric transcode-session id. The value
// below is synthetic (same shape); the job ids differ per spawn as Plex's do.
func TestAffinity_SiloCapturedSeekURLs(t *testing.T) {
	before := "http://127.0.0.1:32400/video/:/transcode/session/mvs18t1cbh8zqste2lvrn3ez/565f590f-0a26-45dc-8f11-5218a21dd87c/progress"
	after := "http://127.0.0.1:32400/video/:/transcode/session/mvs18t1cbh8zqste2lvrn3ez/ea4cca57-cdd6-4c20-b361-efa59edef9d6/progress"
	for _, args := range [][]string{
		{"-progressurl", before, "-progressurl"},
		{"-progressurl", strings.Replace(before, "127.0.0.1", "", 1)},
	} {
		if got := playbackIDFromArgs(args); got != "" {
			t.Errorf("malformed progress arguments yielded %q", got)
		}
	}
	k1 := affinityKeyFor([]string{"-progressurl", before}, nil)
	k2 := affinityKeyFor([]string{"-progressurl", after}, nil)
	if k1 == "" || k1 != k2 {
		t.Fatalf("captured seek URLs must share a nonempty affinity key: %q, %q", k1, k2)
	}
	if got := playbackIDFromArgs([]string{"-progressurl", "not-a-url/transcode/session/mvs18t1cbh8zqste2lvrn3ez/job/progress"}); got != "" {
		t.Fatalf("malformed URL accepted: %q", got)
	}
}

func TestAffinity_PlexWebStyleIDFollowsPin(t *testing.T) {
	const webID = "kfays9vp7aqz0b1c2d3e4f5g"
	if len(webID) != 24 {
		t.Fatal("fixture must be 24 chars")
	}
	url := func(job string) string {
		return "http://127.0.0.1:32400/video/:/transcode/session/" + webID + "/" + job + "/progress"
	}
	if got := playbackIDFromArgs([]string{"-progressurl", url("3196a5c5-5174-4ee6-a24b-536efe361601")}); got != webID {
		t.Fatalf("id=%q want %q", got, webID)
	}
	resetGlobals()
	withAffinity(t, nil)
	roundRobin(t)
	w1, w2 := &stubWorker{}, &stubWorker{}
	startStub(t, w1)
	startStub(t, w2)
	for i := 0; i < 4; i++ {
		args := []string{"-ss", fmt.Sprint(i * 450), "-i", "/m.mkv", "-progressurl",
			url(fmt.Sprintf("%08d-0000-0000-0000-000000000000", i))}
		if rec := postTask(t, taskBody(t, fmt.Sprintf("web%d", i), args, nil)); rec.Code != 200 {
			t.Fatalf("seek %d: %d", i, rec.Code)
		}
	}
	c1, c2 := atomic.LoadInt32(&w1.taskCallCount), atomic.LoadInt32(&w2.taskCallCount)
	if !(c1 == 4 && c2 == 0) && !(c1 == 0 && c2 == 4) {
		t.Fatalf("Plex Web playback split across workers: w1=%d w2=%d", c1, c2)
	}
}
