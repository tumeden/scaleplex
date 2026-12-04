package main

import (
	"sync"
	"sync/atomic"
	"testing"
)

func TestAdmissionReservesCapacityAtomically(t *testing.T) {
	r := &taskRegistry{tasks: make(map[string]*runningTask)}
	var admitted atomic.Int32
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if r.reserve(1) {
				admitted.Add(1)
			}
		}()
	}
	close(start)
	wg.Wait()
	if got := admitted.Load(); got != 1 {
		t.Fatalf("admitted %d jobs with capacity 1", got)
	}
	r.release()
	if !r.reserve(1) {
		t.Fatal("capacity was not released")
	}
	r.release()
}

func TestUnregisterKeepsReplacement(t *testing.T) {
	old := &runningTask{}
	replacement := &runningTask{}
	r := &taskRegistry{tasks: map[string]*runningTask{"session": replacement}}
	r.unregister("session", old)
	if r.get("session") != replacement {
		t.Fatal("old task removed its replacement")
	}
	r.unregister("session", replacement)
	if r.get("session") != nil {
		t.Fatal("replacement was not removed")
	}
}
