package main

// Worker→shim output framing.
//
// The shim splits the response stream on '\n' or '\r' and routes each line by
// its prefix ("[stdout] ", "[stderr] ", "[scaleplex] "). Prefixing each raw
// pipe read instead of each line broke that contract: a read holding several
// lines prefixed only the first (the rest were misrouted to stderr), and a
// line split across reads got a prefix inserted in the middle of it.
//
// lineFramer emits exactly one prefix per line. Bytes that can't end a line
// — the unterminated tail at EOF, or a line longer than maxLine — go out as a
// "-noeol" frame: "[stdout-noeol] <bytes>\n", where the '\n' is framing only
// and the shim drops it. So the shim reproduces ffmpeg's output byte for byte.

const maxFramedLine = 64 << 10

type lineFramer struct {
	prefix      string // e.g. "[stdout] "
	noeolPrefix string // e.g. "[stdout-noeol] "
	max         int
	buf         []byte // pending bytes of the current, unterminated line
}

func newLineFramer(prefix string) *lineFramer {
	noeol := prefix
	if len(prefix) >= 2 && prefix[len(prefix)-2:] == "] " {
		noeol = prefix[:len(prefix)-2] + "-noeol] "
	}
	return &lineFramer{prefix: prefix, noeolPrefix: noeol, max: maxFramedLine}
}

// feed consumes p and returns the complete frames it produced (possibly
// none). Frames are whole lines, so they can be written atomically and never
// interleave mid-line with another stream's output.
func (f *lineFramer) feed(p []byte) []byte {
	var out []byte
	for len(p) > 0 {
		i := indexEOL(p)
		if i < 0 {
			f.buf = append(f.buf, p...)
			if len(f.buf) >= f.max {
				out = f.appendNoEOL(out)
			}
			return out
		}
		out = append(out, f.prefix...)
		out = append(out, f.buf...)
		out = append(out, p[:i+1]...)
		f.buf = f.buf[:0]
		p = p[i+1:]
	}
	return out
}

// flush returns the frame for any unterminated tail (call at EOF).
func (f *lineFramer) flush() []byte {
	if len(f.buf) == 0 {
		return nil
	}
	return f.appendNoEOL(nil)
}

func (f *lineFramer) appendNoEOL(out []byte) []byte {
	out = append(out, f.noeolPrefix...)
	out = append(out, f.buf...)
	out = append(out, '\n')
	f.buf = f.buf[:0]
	return out
}

func indexEOL(p []byte) int {
	for i, c := range p {
		if c == '\n' || c == '\r' {
			return i
		}
	}
	return -1
}
