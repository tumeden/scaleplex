package main

// Dispatch, streaming and mid-stream recovery (#219, #242).
//
// A task is one long-lived POST from the PMS-side shim. The orchestrator picks
// a worker, streams its output back, and — if that worker dies after output
// has started flowing — resumes the session on another worker over the same
// PMS-facing connection.
//
// Failure handling, per attempt:
//   - worker refuses before accepting (503 at cap/draining, or connection
//     refused/reset): nothing reached PMS, so try the next candidate. A
//     connection failure also marks the worker down at once, so it stops
//     attracting sessions before the next /capability probe (#219).
//   - worker accepted, then the stream broke: recover onto another worker.
//     Recovery re-resolves DNS and re-probes the fleet, waiting up to
//     SCALEPLEX_RECOVERY_WAIT_SECONDS for a healthy candidate (#242): during
//     a rolling restart every cached address can be stale at once.
//   - PMS went away (write error / request context cancelled): stop. Not a
//     worker failure, not a recovery.

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"strings"
	"time"
)

const (
	// maxTaskBody bounds the /task envelope read (argv + env; KBs in practice).
	maxTaskBody = 8 << 20
	// defaultRecoveryWait is how long one recovery may wait for a healthy
	// worker to appear (SCALEPLEX_RECOVERY_WAIT_SECONDS). Covers a worker
	// rollout: new pod scheduled, pre-warmed, and probed.
	defaultRecoveryWait = 30 * time.Second
	// maxRecoveries caps how many times one session may be moved after its
	// stream broke mid-flight.
	maxRecoveries = 3
)

var recoveryWait = defaultRecoveryWait

// dispatchTicket tracks one dispatch attempt's contribution to a worker's
// in-flight load: pending until the worker answers, then accepted until the
// stream ends (counted only until a probe reflects it — see worker.inFlight).
type dispatchTicket struct {
	w        *worker
	accepted bool
	ended    bool
}

func (w *worker) begin() *dispatchTicket {
	w.dispatchBegin()
	return &dispatchTicket{w: w}
}

func (t *dispatchTicket) accept() {
	if t.accepted || t.ended {
		return
	}
	t.accepted = true
	t.w.dispatchEnd()
	t.w.mu.Lock()
	if t.w.accepted == nil {
		t.w.accepted = make(map[*dispatchTicket]time.Time)
	}
	t.w.accepted[t] = time.Now()
	t.w.mu.Unlock()
}

func (t *dispatchTicket) end() {
	if t.ended {
		return
	}
	t.ended = true
	if !t.accepted {
		t.w.dispatchEnd()
		return
	}
	t.w.mu.Lock()
	delete(t.w.accepted, t)
	t.w.mu.Unlock()
}

// pendingAndAcceptedLocked is inFlight for callers already holding w.mu.
func (w *worker) pendingAndAcceptedLocked() int {
	n := int(w.pending)
	for _, at := range w.accepted {
		if !at.Before(w.lastProbeStart) {
			n++
		}
	}
	return n
}

type outcome int

const (
	outDone       outcome = iota // upstream finished cleanly
	outRefused                   // worker never accepted; nothing reached PMS from this attempt
	outBroken                    // worker accepted, then the stream failed
	outClientGone                // PMS side went away
	outFailed                    // worker answered non-200 (not 503): job not started (see failStatus)
	outVetoed                    // worker accepted but onAccept vetoed serving it (see failStatus)
)

// relayFailure passes a worker's start failure to PMS (headers not yet sent).
func (ps *pmsStream) relayFailure() {
	code := ps.failStatus
	if code == 0 {
		code = http.StatusBadGateway
	}
	msg := strings.TrimSpace(string(ps.failBody))
	if msg == "" {
		msg = http.StatusText(code)
	}
	http.Error(ps.w, "scaleplex: worker failed to start job: "+msg, code)
}

// pmsStream is the PMS-facing side of one task, shared across upstream swaps.
type pmsStream struct {
	w              http.ResponseWriter
	r              *http.Request
	flusher        http.Flusher
	sessionID      string
	args           []string
	headersWritten bool
	wroteAny       bool
	lastByte       byte
	refusedBy503   bool   // last refusal was a 503 (vs. unreachable) — metrics only
	failStatus     int    // last outFailed status from a worker
	failBody       []byte // last outFailed body (bounded)

	// affKey is the playback-session affinity key ("" = none; see affinity.go).
	affKey string
	// pinned: this playback is bound to one worker, so mid-stream recovery
	// onto another worker is not allowed.
	pinned bool
	// onAccept, when set, runs once a worker accepts an attempt. A non-nil veto
	// aborts the attempt before anything reaches PMS (outVetoed). The returned
	// func (if any) runs when that attempt's stream ends.
	onAccept func(wk *worker) (release func(), veto error)
	// ambiguous: the last outRefused came from a transport error after the
	// request may have reached the worker (not a dial failure or a 503).
	ambiguous bool
	// onAmbiguous, when set, decides what to do with an ambiguous refusal:
	// return true to stop falling through to other workers.
	onAmbiguous func(wk *worker) (stop bool)
}

// isDialError reports whether err is a failure to connect, i.e. the request
// can't have reached the worker.
func isDialError(err error) bool {
	var op *net.OpError
	return errors.As(err, &op) && op.Op == "dial"
}

func newPMSStream(w http.ResponseWriter, r *http.Request, sessionID string, body []byte) *pmsStream {
	ps := &pmsStream{w: w, r: r, sessionID: sessionID}
	ps.flusher, _ = w.(http.Flusher)
	var req taskRequest
	if json.Unmarshal(body, &req) == nil {
		ps.args = req.Args
		ps.affKey = affinityKeyFor(req.Args, req.Env)
	}
	return ps
}

func (ps *pmsStream) write(p []byte) error {
	if _, err := ps.w.Write(p); err != nil {
		return err
	}
	ps.wroteAny = true
	ps.lastByte = p[len(p)-1]
	if ps.flusher != nil {
		ps.flusher.Flush()
	}
	return nil
}

// streamFrom runs one upstream attempt against wk.
func (ps *pmsStream) streamFrom(wk *worker, body []byte) outcome {
	ps.ambiguous = false
	ticket := wk.begin()
	defer ticket.end()

	ctx, cancel := context.WithCancel(ps.r.Context())
	defer cancel()

	preq, err := http.NewRequestWithContext(ctx, http.MethodPost, wk.url+"/task", strings.NewReader(string(body)))
	if err != nil {
		log.Printf("session %s: build request for %s: %v", ps.sessionID, wk.url, err)
		return outRefused
	}
	preq.Header.Set("Content-Type", "application/json")
	resp, err := proxyClient.Do(preq)
	if err != nil {
		if ps.r.Context().Err() != nil {
			// The worker may already have received the request even though the
			// client disconnected before its response arrived.
			if !isDialError(err) && ps.onAmbiguous != nil {
				ps.onAmbiguous(wk)
			}
			return outClientGone
		}
		log.Printf("session %s: worker %s unreachable: %v", ps.sessionID, wk.url, err)
		wk.markDown("dispatch: " + err.Error())
		ps.refusedBy503 = false
		// Only a failed dial proves the worker never saw the request. Any
		// other error (reset, EOF or timeout while awaiting headers) means it
		// may already be encoding this job.
		ps.ambiguous = !isDialError(err)
		return outRefused
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusServiceUnavailable {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
		log.Printf("session %s: worker %s refused (503: at capacity or draining), falling through", ps.sessionID, wk.url)
		ps.refusedBy503 = true
		return outRefused
	}
	if resp.StatusCode != http.StatusOK {
		// The worker answered but did not start the job (bad request, spawn
		// or pipe failure). Not accepted: no pin, no lease, no kill route.
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<10))
		log.Printf("session %s: worker %s failed to start job (HTTP %d)", ps.sessionID, wk.url, resp.StatusCode)
		ps.failStatus, ps.failBody = resp.StatusCode, b
		return outFailed
	}

	ticket.accept()
	if ps.onAccept != nil {
		release, veto := ps.onAccept(wk)
		if release != nil {
			defer release()
		}
		if veto != nil {
			// Nothing has reached PMS yet. Returning cancels the upstream
			// request, so the worker stops the job.
			log.Printf("session %s: not serving job from %s: %v", ps.sessionID, wk.url, veto)
			ps.failStatus, ps.failBody = http.StatusServiceUnavailable, []byte(veto.Error())
			return outVetoed
		}
	}
	sessions.set(ps.sessionID, wk.url)
	defer sessions.del(ps.sessionID)

	// Checkpoint poller follows the CURRENT upstream (#219: it used to keep
	// polling the dead first worker after a recovery swap).
	go pollCheckpoint(ctx, wk.url, ps.sessionID, ps.args)

	if !ps.headersWritten {
		for k, v := range resp.Header {
			ps.w.Header()[k] = v
		}
		ps.w.WriteHeader(resp.StatusCode)
		ps.headersWritten = true
		if ps.flusher != nil {
			ps.flusher.Flush()
		}
	} else if ps.wroteAny && ps.lastByte != '\n' {
		// The previous worker died mid-line. Terminate it so its fragment
		// doesn't merge with the new worker's first line (#219).
		if err := ps.write([]byte("\n")); err != nil {
			return outClientGone
		}
	}

	buf := make([]byte, 4096)
	for {
		n, rerr := resp.Body.Read(buf)
		if n > 0 {
			if err := ps.write(buf[:n]); err != nil {
				return outClientGone // PMS gone — no recovery
			}
		}
		if rerr == nil {
			continue
		}
		if rerr == io.EOF {
			return outDone
		}
		if ps.r.Context().Err() != nil {
			return outClientGone
		}
		log.Printf("session %s: stream from %s broke: %v", ps.sessionID, wk.url, rerr)
		wk.markDown("stream: " + rerr.Error())
		return outBroken
	}
}

// dispatchTask sends the task to the best worker, falling through refusals,
// and recovers mid-stream failures.
func dispatchTask(w http.ResponseWriter, r *http.Request, body []byte, sessionID string) {
	ps := newPMSStream(w, r, sessionID, body)
	if !aff.enabled() {
		dispatchScheduled(ps, body)
		return
	}
	if ps.affKey == "" {
		// No Plex session identity: previous per-job behaviour (documented
		// limitation — such jobs can still move between workers on a seek).
		metricAffinityTotal.WithLabelValues("no_key").Inc()
		dispatchScheduled(ps, body)
		return
	}
	dispatchAffinity(ps, body)
}

// dispatchAffinity places a job that carries a Plex playback identity.
func dispatchAffinity(ps *pmsStream, body []byte) {
	label := affinityLabel(ps.affKey)
	d := aff.resolve(ps.r.Context(), ps.affKey)
	switch d.mode {
	case pinNew:
		// First job of this playback: normal scheduling; whichever worker
		// accepts becomes the pin (and wakes concurrent requests waiting on it).
		metricAffinityTotal.WithLabelValues("new").Inc()
		ps.onAccept = func(wk *worker) (func(), error) {
			ps.pinned = true
			lease, durable := aff.acceptedDurable(d.entry, wk.url)
			if !durable {
				// The pin couldn't be saved: a restart would forget it while
				// the client holds this worker's init. Don't serve the job;
				// the pin stays in memory (conservative) and the janitor
				// retries the write.
				metricAffinityTotal.WithLabelValues("persist_refused").Inc()
				return lease.release, errors.New("playback session state not durable; try again shortly")
			}
			return lease.release, nil
		}
		ps.onAmbiguous = func(wk *worker) bool {
			// wk may already be encoding this playback, so trying another
			// worker could put two encoders behind one playback. Pin to wk and
			// stop; Plex's retry follows the pin (or gets 409 if wk is gone).
			aff.assign(d.entry, wk.url)
			metricAffinityTotal.WithLabelValues("ambiguous_pinned").Inc()
			log.Printf("affinity: %s job %s: no response from %s after sending; pinned there, not falling through",
				label, ps.sessionID, wk.url)
			return true
		}
		dispatchScheduled(ps, body)
		aff.abandon(d.entry) // no-op once a worker accepted
	case pinFollow:
		dispatchPinned(ps, body, d)
	case pinRejected:
		metricAffinityTotal.WithLabelValues("reject_tombstone").Inc()
		log.Printf("affinity: %s REJECT job %s: playback previously failed (%s); restart playback", label, ps.sessionID, d.reason)
		http.Error(ps.w, rejectMsg, http.StatusConflict)
	case pinTimeout:
		metricAffinityTotal.WithLabelValues("pending_timeout").Inc()
		log.Printf("affinity: %s job %s: concurrent first request still assigning a worker", label, ps.sessionID)
		http.Error(ps.w, "scaleplex: playback session worker assignment pending", http.StatusServiceUnavailable)
	case pinFull:
		// Fail closed: an identified playback is never run without protection.
		metricAffinityTotal.WithLabelValues("table_full").Inc()
		log.Printf("affinity: %s REFUSE job %s: affinity table full (%d live entries)", label, ps.sessionID, aff.cfg.maxEntries)
		http.Error(ps.w, "scaleplex: playback session table full; try again shortly", http.StatusServiceUnavailable)
	case pinUnsafe:
		metricAffinityTotal.WithLabelValues("persist_refused").Inc()
		log.Printf("affinity: %s REFUSE job %s: affinity state file not writable; a new pin could be lost on restart", label, ps.sessionID)
		http.Error(ps.w, "scaleplex: playback session state not durable; try again shortly", http.StatusServiceUnavailable)
	default:
		// Unknown decision: refuse rather than schedule unprotected.
		http.Error(ps.w, "scaleplex: playback session affinity unavailable", http.StatusServiceUnavailable)
	}
}

const rejectMsg = "scaleplex: playback session is pinned to an unavailable worker; restart playback"

// dispatchPinned sends a job only to the playback's pinned worker. It never
// migrates: if the worker is busy it waits (the worker's own max_sessions
// still applies), if it is gone or unhealthy past the wait the playback is
// tombstoned and refused with 409 rather than served from another encoder.
func dispatchPinned(ps *pmsStream, body []byte, d affinityDecision) {
	label := affinityLabel(ps.affKey)
	url := d.workerURL
	defer aff.unreserve(d.entry) // release the follow reservation taken in resolve
	ps.pinned = true
	ps.onAccept = func(wk *worker) (func(), error) {
		lease, durable := aff.acceptedDurable(d.entry, wk.url)
		if !durable {
			metricAffinityTotal.WithLabelValues("persist_refused").Inc()
			return lease.release, errors.New("playback session state not durable; try again shortly")
		}
		return lease.release, nil
	}
	deadline := time.Now().Add(aff.cfg.wait)
	var lastRediscover time.Time
	busy, logged := false, false
	for attempt := 1; ; attempt++ {
		if ps.r.Context().Err() != nil {
			return
		}
		if failed, reason := aff.failedReason(d.entry); failed {
			// Another request tombstoned this playback while we waited.
			metricAffinityTotal.WithLabelValues("reject_tombstone").Inc()
			log.Printf("affinity: %s REJECT job %s: playback failed while waiting (%s); restart playback", label, ps.sessionID, reason)
			http.Error(ps.w, rejectMsg, http.StatusConflict)
			return
		}
		wk := pl.get(url)
		if wk == nil && time.Since(lastRediscover) >= time.Second {
			// Not (yet) in the pool — e.g. right after an orchestrator restart,
			// or a pod mid-reschedule. Re-resolve before giving up.
			lastRediscover = time.Now()
			pl.rediscover()
			wk = pl.get(url)
		}
		healthy := false
		if wk != nil {
			if _, _, _, ok := wk.snapshot(); !ok {
				probeWorker(probeClient, wk)
			}
			_, _, _, healthy = wk.snapshot()
		}
		if healthy {
			if !logged {
				log.Printf("affinity: %s follow pin %s (job=%s)", label, url, ps.sessionID)
				logged = true
			}
			switch ps.streamFrom(wk, body) {
			case outDone, outClientGone:
				metricAffinityTotal.WithLabelValues("follow").Inc()
				return
			case outBroken:
				metricAffinityTotal.WithLabelValues("follow").Inc()
				ps.blockRecovery(wk)
				return
			case outRefused:
				busy = ps.refusedBy503
				if busy && attempt == 1 {
					log.Printf("affinity: %s pinned worker %s at capacity, waiting", label, url)
				}
				// Learn promptly whether a 503 meant draining (worker going
				// away) rather than a full slot.
				probeWorker(probeClient, wk)
				_, _, _, healthy = wk.snapshot()
			case outFailed, outVetoed:
				// The pinned worker answered but couldn't start the job. Report
				// it; keep the pin (no other worker is compatible).
				metricAffinityTotal.WithLabelValues("follow_failed").Inc()
				ps.relayFailure()
				return
			}
		}
		if !time.Now().Before(deadline) {
			switch {
			case wk != nil && healthy && busy:
				metricAffinityTotal.WithLabelValues("busy").Inc()
				log.Printf("affinity: %s pinned worker %s still at capacity after %s; not migrating", label, url, aff.cfg.wait)
				http.Error(ps.w, "scaleplex: pinned worker at capacity", http.StatusServiceUnavailable)
			default:
				reason := "pinned worker unhealthy or draining"
				if wk == nil {
					reason = "pinned worker removed"
				}
				aff.fail(d.entry, reason)
				metricAffinityTotal.WithLabelValues("reject_unavailable").Inc()
				log.Printf("affinity: %s REJECT job %s: %s (%s); restart playback", label, ps.sessionID, reason, url)
				http.Error(ps.w, rejectMsg, http.StatusConflict)
			}
			return
		}
		select {
		case <-ps.r.Context().Done():
			return
		case <-time.After(affinityPoll):
		}
	}
}

// blockRecovery ends a pinned playback whose worker broke mid-stream. Moving
// it to another worker would feed the client media that doesn't match the
// initialization it already decoded. The stream ends without a success exit
// line, so PMS sees a failed transcoder; its retry (same UUID) comes back via
// dispatchPinned and reaches the same worker only if it recovers.
func (ps *pmsStream) blockRecovery(failed *worker) {
	metricAffinityTotal.WithLabelValues("recovery_blocked").Inc()
	metricDispatchTotal.WithLabelValues("recovery_failed").Inc()
	log.Printf("affinity: %s mid-stream failure on pinned worker %s; not migrating (job=%s)",
		affinityLabel(ps.affKey), failed.url, ps.sessionID)
	msg := "[scaleplex] affinity: pinned worker failed mid-stream; not migrating playback\n"
	if ps.wroteAny && ps.lastByte != '\n' {
		msg = "\n" + msg
	}
	_ = ps.write([]byte(msg))
}

// dispatchScheduled is the per-job path: schedule, fall through refusals, and
// recover mid-stream failures (unless the playback became pinned).
func dispatchScheduled(ps *pmsStream, body []byte) {
	w, sessionID := ps.w, ps.sessionID
	// Candidate order computed ONCE (round-robin needs a stable rotation).
	order := pl.schedule()
	if len(order) == 0 {
		metricDispatchTotal.WithLabelValues("no_workers").Inc()
		http.Error(w, "all workers at capacity", http.StatusServiceUnavailable)
		return
	}
	for i, wk := range order {
		log.Printf("session %s: try worker %s (load=%.3f, backend=%s, attempt=%d/%d)",
			sessionID, wk.url, wk.load(), wk.backendStr(), i+1, len(order))
		switch ps.streamFrom(wk, body) {
		case outRefused:
			if ps.ambiguous && ps.onAmbiguous != nil && ps.onAmbiguous(wk) {
				metricDispatchTotal.WithLabelValues("ambiguous_stop").Inc()
				http.Error(w, "scaleplex: worker did not answer; retry", http.StatusBadGateway)
				return
			}
			if ps.refusedBy503 {
				metricDispatchTotal.WithLabelValues("fallthrough_503").Inc()
			} else {
				metricDispatchTotal.WithLabelValues("fallthrough_unreachable").Inc()
			}
			continue
		case outVetoed:
			// A worker accepted but serving it was refused (pin not durable).
			// Never fall through: the pin now names this worker.
			ps.relayFailure()
			return
		case outFailed:
			// Definitive answer, nothing started: safe to try the next worker
			// for a server-side failure; a 4xx would fail everywhere.
			metricDispatchTotal.WithLabelValues("worker_failed").Inc()
			if ps.failStatus >= 500 {
				continue
			}
			ps.relayFailure()
			return
		case outDone:
			metricDispatchAttempts.Observe(float64(i + 1))
			metricDispatchTotal.WithLabelValues("success").Inc()
			return
		case outClientGone:
			metricDispatchAttempts.Observe(float64(i + 1))
			metricDispatchTotal.WithLabelValues("success").Inc()
			return
		case outBroken:
			metricDispatchAttempts.Observe(float64(i + 1))
			metricDispatchTotal.WithLabelValues("success").Inc()
			if ps.pinned {
				ps.blockRecovery(wk)
				return
			}
			ps.recover(wk, body)
			return
		}
	}
	metricDispatchAttempts.Observe(float64(len(order)))
	if ps.failStatus != 0 {
		ps.relayFailure()
		return
	}
	metricDispatchTotal.WithLabelValues("all_at_cap").Inc()
	http.Error(w, "all workers at capacity", http.StatusServiceUnavailable)
}

// recover moves a session whose stream broke onto another worker, resuming
// from the checkpoint cache. The PMS-facing connection stays open.
func (ps *pmsStream) recover(failed *worker, body []byte) {
	// broken: workers whose stream broke for this session — never reused for
	// it (a worker whose ffmpeg crashed can still pass /capability probes).
	// refused: workers that refused the connection — eligible again once a
	// newer probe shows them healthy (e.g. a pod that finished restarting).
	broken := map[string]bool{failed.url: true}
	refused := map[string]time.Time{}
	from := failed.url
	// Resume flags are always derived from the ORIGINAL request. Re-deriving
	// from an already-resumed body made the second move compare its injected
	// -ss against the original seek, drop the checkpoint and restart from a
	// stale position.
	orig := body
	for moves := 1; moves <= maxRecoveries; moves++ {
		deadline := time.Now().Add(recoveryWait)
		for {
			if ps.r.Context().Err() != nil {
				log.Printf("session %s: client gone during recovery", ps.sessionID)
				return
			}
			next := waitForRecoveryWorker(ps.r.Context(), broken, refused, deadline)
			if next == nil {
				log.Printf("session %s: mid-stream failure on %s, no healthy worker within %s", ps.sessionID, from, recoveryWait)
				metricDispatchTotal.WithLabelValues("recovery_failed").Inc()
				return
			}
			log.Printf("session %s: mid-stream failure on %s, recovering to %s (move=%d)", ps.sessionID, from, next.url, moves)
			body = withResume(orig)
			switch ps.streamFrom(next, body) {
			case outDone:
				metricDispatchTotal.WithLabelValues("recovered").Inc()
				return
			case outClientGone, outVetoed:
				return
			case outRefused, outFailed:
				refused[next.url] = time.Now() // try another candidate, same deadline
				continue
			case outBroken:
				metricDispatchTotal.WithLabelValues("recovered").Inc()
				broken[next.url] = true
				from = next.url
			}
			break // broke again → next move with a fresh deadline
		}
	}
	log.Printf("session %s: recovery exhausted after %d moves", ps.sessionID, maxRecoveries)
	metricDispatchTotal.WithLabelValues("recovery_failed").Inc()
}

// waitForRecoveryWorker returns the best healthy worker this session hasn't
// broken on (a refused one only once a newer probe shows it healthy),
// re-resolving DNS and re-probing the fleet until one shows up or the deadline
// passes.
func waitForRecoveryWorker(ctx context.Context, broken map[string]bool, refused map[string]time.Time, deadline time.Time) *worker {
	pick := func() *worker {
		for _, w := range pl.schedule() {
			if broken[w.url] {
				continue
			}
			if t, ok := refused[w.url]; ok && !w.healthySince(t) {
				continue
			}
			return w
		}
		return nil
	}
	for {
		if w := pick(); w != nil {
			return w
		}
		if !time.Now().Before(deadline) || ctx.Err() != nil {
			return nil
		}
		pl.rediscover()
		if w := pick(); w != nil {
			return w
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(time.Second):
		}
	}
}

// withResume injects resume flags from the checkpoint cache (idempotent).
func withResume(body []byte) []byte {
	var req taskRequest
	if err := json.Unmarshal(body, &req); err != nil {
		return body
	}
	newArgs, resumed := resumeIfApplicable(req.Args)
	if !resumed {
		return body
	}
	req.Args = newArgs
	nb, err := json.Marshal(req)
	if err != nil {
		return body
	}
	return nb
}
