package main

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestAffinitySafety_CanceledFirstRequestKeepsAffinity(t *testing.T) {
	resetGlobals()
	withAffinity(t, nil)
	received := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		close(received)
		<-r.Context().Done()
	}))
	defer server.Close()
	addWorker(t, server.URL, 0, 0, true)
	body := taskBody(t, "first", plexArgs(plexA, "00000000-0000-0000-0000-000000000001", 0), nil)
	ctx, cancel := context.WithCancel(context.Background())
	req := httptest.NewRequest(http.MethodPost, "/task", strings.NewReader(body)).WithContext(ctx)
	done := make(chan struct{})
	go func() {
		handleTask(httptest.NewRecorder(), req)
		close(done)
	}()
	<-received
	cancel()
	<-done
	d := followOnce(aff, affinityKeyFor(plexArgs(plexA, "x", 0), nil))
	if d.mode != pinFollow || d.workerURL != server.URL {
		t.Fatalf("canceled request lost its worker pin: %+v", d)
	}
}

// Fail-closed safety properties of the affinity table: identified playback
// is never left unprotected or reassigned while a job may still be running.
func TestAffinitySafety_FullTableMustFailClosed(t *testing.T) {
	cfg := defaultAffinityConfig()
	cfg.maxEntries = 1
	tab := newAffinityTable(cfg)
	a := tab.resolve(context.Background(), "server:playback-a")
	lease := tab.accepted(a.entry, "http://worker-a:3501")
	defer lease.release()
	b := tab.resolve(context.Background(), "server:playback-b")
	if b.mode == pinUnpinned {
		t.Fatal("SAFETY: table exhaustion schedules identified playback without affinity")
	}
}

func TestAffinitySafety_PendingFollowMustKeepReservation(t *testing.T) {
	cfg := defaultAffinityConfig()
	cfg.maxEntries = 1
	tab := newAffinityTable(cfg)
	a := tab.resolve(context.Background(), "server:playback-a")
	tab.accepted(a.entry, "http://worker-a:3501").release()
	follow := tab.resolve(context.Background(), "server:playback-a")
	if follow.mode != pinFollow {
		t.Fatalf("want follow, got %v", follow.mode)
	}
	b := tab.resolve(context.Background(), "server:playback-b")
	if b.mode == pinNew {
		tab.abandon(b.entry)
	}
	lease := tab.accepted(follow.entry, "http://worker-a:3501")
	defer lease.release()
	next := tab.resolve(context.Background(), "server:playback-a")
	if next.mode != pinFollow || next.workerURL != "http://worker-a:3501" {
		t.Fatalf("SAFETY: in-flight follow lost its pin; next mode=%v worker=%q", next.mode, next.workerURL)
	}
}

func TestAffinitySafety_TombstoneMustNotExpireActivePlayback(t *testing.T) {
	cfg := defaultAffinityConfig()
	tab := newAffinityTable(cfg)
	now := time.Now()
	tab.now = func() time.Time { return now }
	a := tab.resolve(context.Background(), "server:playback-a")
	lease := tab.accepted(a.entry, "http://worker-a:3501")
	defer lease.release()
	tab.fail(a.entry, "temporarily unavailable")
	now = now.Add(cfg.failedTTL + time.Second)
	next := tab.resolve(context.Background(), "server:playback-a")
	if next.mode != pinRejected {
		t.Fatalf("SAFETY: active failed playback became reschedulable; mode=%v", next.mode)
	}
}
