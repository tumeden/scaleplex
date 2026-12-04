package main

import (
	"bytes"
	"strings"
	"testing"
)

// decodeFrames mimics the shim: split on '\n'/'\r', strip known prefixes, and
// drop the framing '\n' of -noeol frames. Returns (stdout, stderr, untagged).
func decodeFrames(t *testing.T, stream []byte) (string, string, string) {
	t.Helper()
	var out, errb, untagged strings.Builder
	for len(stream) > 0 {
		i := indexEOL(stream)
		var line []byte
		if i < 0 {
			line, stream = stream, nil
		} else {
			line, stream = stream[:i+1], stream[i+1:]
		}
		switch {
		case bytes.HasPrefix(line, []byte("[stdout] ")):
			out.Write(line[len("[stdout] "):])
		case bytes.HasPrefix(line, []byte("[stderr] ")):
			errb.Write(line[len("[stderr] "):])
		case bytes.HasPrefix(line, []byte("[stdout-noeol] ")):
			out.Write(bytes.TrimSuffix(line[len("[stdout-noeol] "):], []byte("\n")))
		case bytes.HasPrefix(line, []byte("[stderr-noeol] ")):
			errb.Write(bytes.TrimSuffix(line[len("[stderr-noeol] "):], []byte("\n")))
		default:
			untagged.Write(line)
		}
	}
	return out.String(), errb.String(), untagged.String()
}

func TestLineFramer_OnePrefixPerLine(t *testing.T) {
	fr := newLineFramer("[stdout] ")
	var stream []byte
	// Several lines in one read, a line split across reads, CR progress.
	for _, chunk := range []string{"a\nb\nc", "ont", "inued\rframe=1\rframe=2\n", "tail"} {
		stream = append(stream, fr.feed([]byte(chunk))...)
	}
	stream = append(stream, fr.flush()...)
	want := "a\nb\ncontinued\rframe=1\rframe=2\ntail"
	out, errb, untagged := decodeFrames(t, stream)
	if out != want || errb != "" || untagged != "" {
		t.Fatalf("stdout=%q stderr=%q untagged=%q\nwant stdout=%q", out, errb, untagged, want)
	}
}

// Interleaving two streams frame by frame must never mix their bytes.
func TestLineFramer_InterleavedStreams(t *testing.T) {
	so, se := newLineFramer("[stdout] "), newLineFramer("[stderr] ")
	var stream []byte
	stream = append(stream, so.feed([]byte("out-1 part"))...)
	stream = append(stream, se.feed([]byte("err-1\nerr-2 par"))...)
	stream = append(stream, so.feed([]byte("ial\nout-2\n"))...)
	stream = append(stream, se.feed([]byte("tial\n"))...)
	stream = append(stream, so.flush()...)
	stream = append(stream, se.flush()...)
	out, errb, untagged := decodeFrames(t, stream)
	if out != "out-1 partial\nout-2\n" || errb != "err-1\nerr-2 partial\n" || untagged != "" {
		t.Fatalf("stdout=%q stderr=%q untagged=%q", out, errb, untagged)
	}
}

func TestLineFramer_LongLineIsBoundedAndExact(t *testing.T) {
	fr := newLineFramer("[stdout] ")
	fr.max = 16
	var stream []byte
	long := strings.Repeat("x", 40)
	for i := 0; i < len(long); i += 7 {
		end := i + 7
		if end > len(long) {
			end = len(long)
		}
		stream = append(stream, fr.feed([]byte(long[i:end]))...)
		if len(fr.buf) >= fr.max {
			t.Fatalf("buffer exceeded bound: %d", len(fr.buf))
		}
	}
	stream = append(stream, fr.feed([]byte("\n"))...)
	stream = append(stream, fr.flush()...)
	if out, _, untagged := decodeFrames(t, stream); out != long+"\n" || untagged != "" {
		t.Fatalf("stdout=%q untagged=%q", out, untagged)
	}
}
