package main

// Playback-session worker affinity — see docs/SESSION_AFFINITY.md.
//
// A Plex seek kills the running ffmpeg and spawns a new one under the SAME
// transcode-session UUID. The client may keep decoding the new job's media
// with the first job's initialization segment, and encoders on different
// workers can produce different initialization data.
// So every job of one playback runs on the worker that served its first job.
// If that worker is gone, the playback fails cleanly (409) instead of being
// served corrupted video from another worker.

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	envPMSInstanceID = "SCALEPLEX_PMS_INSTANCE_ID"
	envPMSBaseURL    = "SCALEPLEX_PMS_BASE_URL"
)

type affinityConfig struct {
	enabled    bool
	idleTTL    time.Duration // keep a pin this long after its last job ended
	wait       time.Duration // how long a pinned job waits for its worker
	failedTTL  time.Duration // how long a tombstoned playback is refused
	maxEntries int
	stateFile  string // optional persistence across orchestrator restarts
}

func defaultAffinityConfig() affinityConfig {
	return affinityConfig{
		enabled: true,
		// Long enough to cover a paused playback whose transcode Plex stopped:
		// resuming must reach the same worker. Entries are tiny.
		idleTTL:    2 * time.Hour,
		wait:       15 * time.Second,
		failedTTL:  120 * time.Second,
		maxEntries: 4096,
	}
}

func affinityConfigFromEnv() affinityConfig {
	c := defaultAffinityConfig()
	switch strings.ToLower(strings.TrimSpace(os.Getenv("SCALEPLEX_SESSION_AFFINITY"))) {
	case "0", "false", "off", "no":
		c.enabled = false
	}
	c.idleTTL = time.Duration(envSecondsOr("SCALEPLEX_AFFINITY_IDLE_TTL_SECONDS", int(c.idleTTL/time.Second))) * time.Second
	c.wait = time.Duration(envSecondsOr("SCALEPLEX_AFFINITY_WAIT_SECONDS", int(c.wait/time.Second))) * time.Second
	c.failedTTL = time.Duration(envSecondsOr("SCALEPLEX_AFFINITY_FAILED_TTL_SECONDS", int(c.failedTTL/time.Second))) * time.Second
	if n, err := strconv.Atoi(os.Getenv("SCALEPLEX_AFFINITY_MAX_ENTRIES")); err == nil && n > 0 {
		c.maxEntries = n
	}
	c.stateFile = strings.TrimSpace(os.Getenv("SCALEPLEX_AFFINITY_STATE_FILE"))
	return c
}

// affinityPoll is the retry interval while a pinned job waits for its worker.
var affinityPoll = 250 * time.Millisecond

// aff is the process-wide affinity table (replaced in main from env).
var aff = newAffinityTable(defaultAffinityConfig())

// affinityKeyFor returns "<scope-hash>:<plex-transcode-session-uuid>", or ""
// when the job carries no Plex session identity (no/malformed -progressurl).
// The scope separates Plex servers sharing one orchestrator; the shim sends
// SCALEPLEX_PMS_INSTANCE_ID, older shims only SCALEPLEX_PMS_BASE_URL.
func affinityKeyFor(args []string, env map[string]string) string {
	id := playbackIDFromArgs(args)
	if id == "" {
		return ""
	}
	scope := strings.TrimSpace(env[envPMSInstanceID])
	if scope == "" {
		scope = strings.TrimSpace(env[envPMSBaseURL])
	}
	h := sha256.Sum256([]byte(scope))
	return hex.EncodeToString(h[:8]) + ":" + id
}

// progressPathRE matches the Plex progress path
// /transcode/session/<transcode-session-id>/<job-id>/progress. The session
// id is not always a UUID: some clients send their own token (e.g.
// "rm-15-1606-510193158"), so any single path segment is captured and then
// checked by validPlaybackID.
var progressPathRE = regexp.MustCompile(`^(?:/video/:)?/transcode/session/([^/]+)/([^/]+)/progress$`)

// validPlaybackID bounds what may become part of an affinity key: a short
// token of URL-safe characters. Anything else (empty, encoded, overlong)
// yields no identity, so the job keeps the previous unpinned behaviour.
var validPlaybackID = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._~-]{0,127}$`)

var uuidRE = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)

// playbackIDFromArgs returns the Plex transcode-session id from -progressurl,
// UUID or not ("" when absent or unusable). UUIDs are lowercased; other ids
// are kept exactly (they may be case-sensitive). Affinity only helps when the
// client reuses the id across the jobs of one playback; an id that changes
// per job behaves like no id. The checkpoint cache keeps its own UUID-only
// parser (plexSessionFromArgs).
func playbackIDFromArgs(args []string) string {
	var id string
	seen := false
	for i := 0; i < len(args); i++ {
		if args[i] != "-progressurl" {
			continue
		}
		if seen || i+1 == len(args) {
			return ""
		}
		seen = true
		u, err := url.Parse(args[i+1])
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" || u.User != nil || u.Fragment != "" || u.RawPath != "" {
			return ""
		}
		m := progressPathRE.FindStringSubmatch(u.Path)
		if m == nil || !validPlaybackID.MatchString(m[1]) {
			return ""
		}
		id = m[1]
		if uuidRE.MatchString(m[1]) {
			id = strings.ToLower(m[1])
		}
	}
	return id
}

// affinityLabel is the log-safe form of a key: short prefixes only.
func affinityLabel(key string) string {
	scope, id, ok := strings.Cut(key, ":")
	if !ok || len(scope) < 8 || id == "" {
		return "plex=?"
	}
	if len(id) > 8 {
		id = id[:8]
	}
	return "plex=" + id + " srv=" + scope[:8]
}

type pinMode int

const (
	pinNew      pinMode = iota // caller owns the assignment: schedule normally, then accepted() or abandon()
	pinFollow                  // dispatch only to workerURL
	pinRejected                // tombstoned: playback must be restarted
	pinUnpinned                // no longer returned: a full table fails closed (pinFull)
	pinTimeout                 // another request is still assigning this key
	pinFull                    // table full of live entries: refuse the new playback (fail closed)
	pinUnsafe                  // state file not durable: refuse the new playback (fail closed)
)

func (m pinMode) String() string {
	return [...]string{"new", "follow", "rejected", "unpinned", "timeout", "full", "unsafe"}[m]
}

type affinityEntry struct {
	key         string
	workerURL   string
	assigning   bool
	assigned    chan struct{} // closed when the assignment resolves
	active      int           // running jobs (leases)
	pending     int           // follow decisions not yet finished (see unreserve)
	lastSeen    time.Time
	failed      bool
	failedUntil time.Time
	failReason  string
}

type affinityDecision struct {
	mode      pinMode
	workerURL string
	entry     *affinityEntry
	reason    string
}

type affinityTable struct {
	cfg    affinityConfig
	now    func() time.Time
	mu     sync.Mutex
	m      map[string]*affinityEntry
	saveMu sync.Mutex
	// persistErr is the last state-file write error (nil = durable). Guarded by mu.
	persistErr error
}

func newAffinityTable(cfg affinityConfig) *affinityTable {
	return &affinityTable{cfg: cfg, now: time.Now, m: make(map[string]*affinityEntry)}
}

func (t *affinityTable) enabled() bool { return t.cfg.enabled }

func (t *affinityTable) expiredLocked(e *affinityEntry, now time.Time) bool {
	switch {
	case e.assigning || e.active > 0 || e.pending > 0:
		// Live: an active playback never expires however long it runs, and a
		// tombstone holds while any of its jobs is still running or in flight.
		return false
	case e.failed:
		return !now.Before(e.failedUntil)
	default:
		return now.Sub(e.lastSeen) > t.cfg.idleTTL
	}
}

// resolve decides placement for key. When another request is assigning the
// same key it waits (up to cfg.wait) and then follows that assignment.
func (t *affinityTable) resolve(ctx context.Context, key string) affinityDecision {
	timer := time.NewTimer(t.cfg.wait)
	defer timer.Stop()
	for {
		t.mu.Lock()
		now := t.now()
		e := t.m[key]
		if e != nil && t.expiredLocked(e, now) {
			delete(t.m, key)
			e = nil
		}
		if e == nil {
			if t.persistErr != nil {
				// A pin made now might not survive a restart: refuse.
				t.mu.Unlock()
				return affinityDecision{mode: pinUnsafe}
			}
			if len(t.m) >= t.cfg.maxEntries {
				t.sweepLocked(now)
				if len(t.m) >= t.cfg.maxEntries {
					// Fail closed: never evict a pin (a later seek of that
					// playback could then migrate) and never run an identified
					// playback unprotected. Idle pins free up after idleTTL.
					t.mu.Unlock()
					return affinityDecision{mode: pinFull}
				}
			}
			e = &affinityEntry{key: key, assigning: true, assigned: make(chan struct{}), lastSeen: now}
			t.m[key] = e
			t.mu.Unlock()
			return affinityDecision{mode: pinNew, entry: e}
		}
		if e.failed {
			reason := e.failReason
			t.mu.Unlock()
			return affinityDecision{mode: pinRejected, entry: e, reason: reason}
		}
		if e.assigning {
			ch := e.assigned
			t.mu.Unlock()
			select {
			case <-ch:
				continue
			case <-ctx.Done():
				return affinityDecision{mode: pinTimeout}
			case <-timer.C:
				return affinityDecision{mode: pinTimeout}
			}
		}
		e.lastSeen = now
		e.pending++ // held until unreserve: the pin can't expire mid-dispatch
		url := e.workerURL
		t.mu.Unlock()
		return affinityDecision{mode: pinFollow, workerURL: url, entry: e}
	}
}

// affinityLease is one running job's hold on its entry. release is idempotent
// and only ever touches the entry it was taken on, so a late cleanup from an
// old seek job can't disturb a newer entry for the same key.
type affinityLease struct {
	t    *affinityTable
	e    *affinityEntry
	done bool
}

// accepted records that workerURL accepted a job for e. For a new entry this
// sets the pin and wakes waiting requests.
func (t *affinityTable) accepted(e *affinityEntry, workerURL string) *affinityLease {
	l, _ := t.acceptedDurable(e, workerURL)
	return l
}

// acceptedDurable reports whether the pin was saved before serving this job.
// A follow-up may reference an assignment whose earlier save failed, so it
// must also wait for a successful save.
func (t *affinityTable) acceptedDurable(e *affinityEntry, workerURL string) (*affinityLease, bool) {
	t.mu.Lock()
	if e.assigning {
		e.workerURL = workerURL
		e.assigning = false
		close(e.assigned)
		log.Printf("affinity: %s pinned to %s", affinityLabel(e.key), workerURL)
	}
	e.active++
	e.lastSeen = t.now()
	t.mu.Unlock()
	err := t.save()
	return &affinityLease{t: t, e: e}, err == nil
}

func (l *affinityLease) release() {
	if l == nil {
		return
	}
	l.t.mu.Lock()
	if l.done {
		l.t.mu.Unlock()
		return
	}
	l.done = true
	l.e.active--
	l.t.touchLocked(l.e)
	l.t.mu.Unlock()
	l.t.save()
}

// assign pins a still-assigning entry to workerURL without taking a lease —
// used when the worker may have started the job but never answered.
func (t *affinityTable) assign(e *affinityEntry, workerURL string) {
	t.mu.Lock()
	if !e.assigning {
		t.mu.Unlock()
		return
	}
	e.workerURL = workerURL
	e.assigning = false
	close(e.assigned)
	e.lastSeen = t.now()
	t.mu.Unlock()
	log.Printf("affinity: %s pinned to %s (unconfirmed)", affinityLabel(e.key), workerURL)
	t.save()
}

func (t *affinityTable) failedReason(e *affinityEntry) (bool, string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	return e.failed, e.failReason
}

// unreserve ends a pinFollow decision's reservation. Call exactly once per
// follow decision, after its dispatch finishes; running jobs stay protected
// by their leases.
func (t *affinityTable) unreserve(e *affinityEntry) {
	t.mu.Lock()
	if e.pending > 0 {
		e.pending--
	}
	t.touchLocked(e)
	t.mu.Unlock()
}

// touchLocked refreshes lastSeen and, once a tombstoned playback has no job
// running or in flight, starts its refusal window from now.
func (t *affinityTable) touchLocked(e *affinityEntry) {
	now := t.now()
	e.lastSeen = now
	if e.failed && e.active == 0 && e.pending == 0 {
		if until := now.Add(t.cfg.failedTTL); until.After(e.failedUntil) {
			e.failedUntil = until
		}
	}
}

// abandon releases a pinNew reservation that never got a worker. No-op once
// the entry is assigned.
func (t *affinityTable) abandon(e *affinityEntry) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if !e.assigning {
		return
	}
	e.assigning = false
	close(e.assigned)
	if t.m[e.key] == e {
		delete(t.m, e.key)
	}
}

// fail tombstones a playback whose pinned worker can't serve it: further jobs
// for the key are refused until failedTTL passes.
func (t *affinityTable) fail(e *affinityEntry, reason string) {
	t.mu.Lock()
	e.failed = true
	e.failReason = reason
	e.failedUntil = t.now().Add(t.cfg.failedTTL)
	if e.assigning {
		e.assigning = false
		close(e.assigned)
	}
	t.mu.Unlock()
	t.save()
}

func (t *affinityTable) sweep() {
	t.mu.Lock()
	n := t.sweepLocked(t.now())
	t.mu.Unlock()
	if n > 0 {
		t.save()
	}
}

func (t *affinityTable) sweepLocked(now time.Time) int {
	n := 0
	for k, e := range t.m {
		if t.expiredLocked(e, now) {
			delete(t.m, k)
			n++
		}
	}
	return n
}

func (t *affinityTable) janitor(every time.Duration) {
	tk := time.NewTicker(every)
	defer tk.Stop()
	for range tk.C {
		t.sweep()
		if t.persistFailing() {
			t.save() // retry so new playbacks are accepted again once it works
		}
	}
}

func (t *affinityTable) len() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.m)
}

func (t *affinityTable) has(key string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	_, ok := t.m[key]
	return ok
}

func (t *affinityTable) activeJobs(key string) int {
	t.mu.Lock()
	defer t.mu.Unlock()
	if e := t.m[key]; e != nil {
		return e.active
	}
	return 0
}

// ---------------------------------------------------------------------------
// Persistence (SCALEPLEX_AFFINITY_STATE_FILE). Holds keys (hashed scope +
// Plex UUID), worker URLs and timestamps — no argv, URLs or tokens.

const affinityStateVersion = 1

type affinityStateEntry struct {
	Key         string    `json:"key"`
	Worker      string    `json:"worker,omitempty"`
	Active      bool      `json:"active,omitempty"`
	LastSeen    time.Time `json:"last_seen"`
	Failed      bool      `json:"failed,omitempty"`
	FailedUntil time.Time `json:"failed_until,omitempty"`
}

type affinityState struct {
	Version int                  `json:"version"`
	Entries []affinityStateEntry `json:"entries"`
}

// save writes the table to the state file. A failure is remembered: while
// the file is stale, a restart would forget pins, so new playbacks are
// refused (pinUnsafe) until a save succeeds again. The janitor retries.
//
// It returns this write's own error, so a caller can tell whether the state
// it just changed is durable.
func (t *affinityTable) save() error {
	if t.cfg.stateFile == "" {
		return nil
	}
	t.saveMu.Lock()
	defer t.saveMu.Unlock()
	t.mu.Lock()
	st := affinityState{Version: affinityStateVersion, Entries: make([]affinityStateEntry, 0, len(t.m))}
	for _, e := range t.m {
		if e.assigning {
			continue
		}
		st.Entries = append(st.Entries, affinityStateEntry{
			Key: e.key, Worker: e.workerURL, Active: e.active > 0 || e.pending > 0, LastSeen: e.lastSeen,
			Failed: e.failed, FailedUntil: e.failedUntil,
		})
	}
	t.mu.Unlock()
	err := writeStateFile(t.cfg.stateFile, st)
	t.mu.Lock()
	was := t.persistErr
	t.persistErr = err
	t.mu.Unlock()
	switch {
	case err != nil && was == nil:
		metricAffinityTotal.WithLabelValues("persist_failed").Inc()
		log.Printf("affinity: write state failed, refusing NEW playbacks until it succeeds: %v", err)
	case err == nil && was != nil:
		log.Printf("affinity: state file writable again; accepting new playbacks")
	}
	return err
}

func writeStateFile(path string, st affinityState) error {
	b, err := json.Marshal(st)
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".affinity-*.tmp")
	if err != nil {
		return err
	}
	_, werr := tmp.Write(b)
	serr := tmp.Sync() // durable before rename: no truncated state after a crash
	cerr := tmp.Close()
	if err := errors.Join(werr, serr, cerr); err != nil {
		os.Remove(tmp.Name())
		return err
	}
	if err := os.Rename(tmp.Name(), path); err != nil {
		os.Remove(tmp.Name())
		return err
	}
	return nil
}

// persistFailing reports whether the last state write failed.
func (t *affinityTable) persistFailing() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.persistErr != nil
}

// load restores the table from the state file. A missing file is not an
// error (first start). Anything unreadable, unparsable, of another version or
// with an invalid entry IS an error: the caller refuses to start rather than
// run with pins silently lost. Pins that had running jobs get a fresh idle
// window from now, so a playback running when the orchestrator stopped keeps
// its worker.
func (t *affinityTable) load() error {
	if t.cfg.stateFile == "" {
		return nil
	}
	b, err := os.ReadFile(t.cfg.stateFile)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	var st affinityState
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&st); err != nil {
		return fmt.Errorf("parse: %w", err)
	}
	// Exactly one JSON value: anything after it (even a stray ']' or '}')
	// means the file is not what we wrote.
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return errors.New("parse: trailing data after state object")
	}
	if st.Version != affinityStateVersion {
		return fmt.Errorf("unsupported state version %d (want %d)", st.Version, affinityStateVersion)
	}
	if st.Entries == nil {
		return errors.New("missing entries")
	}
	seen := make(map[string]int, len(st.Entries))
	for i, se := range st.Entries {
		if err := se.validate(); err != nil {
			return fmt.Errorf("entry %d: %w", i, err)
		}
		// Duplicates mean conflicting assignments for one playback; picking
		// one would silently guess. Refuse.
		if j, dup := seen[se.Key]; dup {
			return fmt.Errorf("entry %d: duplicate key (also entry %d)", i, j)
		}
		seen[se.Key] = i
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	now := t.now()
	for _, se := range st.Entries {
		e := &affinityEntry{key: se.Key, workerURL: se.Worker, lastSeen: se.LastSeen,
			failed: se.Failed, failedUntil: se.FailedUntil}
		if se.Active {
			// Its jobs died with the old process: the idle window, and for a
			// tombstone the refusal window, start now (as when the last job
			// of a live entry ends).
			e.lastSeen = now
			if e.failed {
				if until := now.Add(t.cfg.failedTTL); until.After(e.failedUntil) {
					e.failedUntil = until
				}
			}
		}
		if !t.expiredLocked(e, now) {
			t.m[se.Key] = e
		}
	}
	return nil
}

func (se affinityStateEntry) validate() error {
	scope, id, ok := strings.Cut(se.Key, ":")
	if _, herr := hex.DecodeString(scope); !ok || len(scope) != 16 || herr != nil || !validPlaybackID.MatchString(id) {
		return errors.New("malformed key")
	}
	if se.LastSeen.IsZero() {
		return errors.New("missing last_seen")
	}
	if se.Failed {
		if se.FailedUntil.IsZero() {
			return errors.New("failed entry without failed_until")
		}
		return nil
	}
	if !strings.HasPrefix(se.Worker, "http://") && !strings.HasPrefix(se.Worker, "https://") {
		return errors.New("missing or malformed worker URL")
	}
	return nil
}
