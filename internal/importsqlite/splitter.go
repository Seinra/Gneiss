package importsqlite

import (
	"bufio"
	"fmt"
	"io"
	"strings"
)

// Statement is one SQL statement: text without the trailing semicolon,
// trimmed, plus the 1-based line where the statement starts.
type Statement struct {
	Text string
	Line int
}

// Scanner splits SQL text on semicolons outside strings, quoted
// identifiers and comments (D7: bufio scan + split on ';' outside
// quotes). It is streaming: only the current statement is buffered,
// so multi-GB dumps never sit in RAM.
type Scanner struct {
	r    *bufio.Reader
	line int
	done bool
}

// NewScanner returns a statement scanner over r.
func NewScanner(r io.Reader) *Scanner {
	return &Scanner{r: bufio.NewReader(r), line: 1}
}

const (
	stNormal = iota
	stSingle
	stDouble
	stBacktick
	stLineComment
	stBlockComment
)

// Next returns the next non-empty statement, or io.EOF when done.
// Malformed input (unterminated string/identifier/comment) fails closed
// with the offending line number.
func (s *Scanner) Next() (Statement, error) {
	var b strings.Builder
	startLine := 0
	state := stNormal
	bracketDepth := 0 // inside [...] quoted identifiers

	commit := func() (Statement, bool) {
		text := strings.TrimSpace(b.String())
		if text == "" {
			return Statement{}, false
		}
		return Statement{Text: text, Line: startLine}, true
	}
	begin := func() {
		if startLine == 0 {
			startLine = s.line
		}
	}

	for {
		ch, _, err := s.r.ReadRune()
		if err == io.EOF {
			if state == stSingle || state == stDouble || state == stBacktick {
				return Statement{}, fmt.Errorf("importsqlite: line %d: unterminated string or identifier", startLine)
			}
			if state == stBlockComment {
				return Statement{}, fmt.Errorf("importsqlite: line %d: unterminated block comment", startLine)
			}
			if stmt, ok := commit(); ok {
				s.done = true
				return stmt, nil
			}
			return Statement{}, io.EOF
		}
		if err != nil {
			return Statement{}, err
		}

		switch state {
		case stSingle:
			begin()
			b.WriteRune(ch)
			if ch == '\'' {
				if nxt, _, rerr := s.r.ReadRune(); rerr == nil && nxt == '\'' {
					b.WriteRune(nxt) // '' escape stays inside the string
				} else if rerr == nil {
					_ = s.r.UnreadRune()
					state = stNormal
				} else {
					state = stNormal
				}
			}
		case stDouble:
			begin()
			b.WriteRune(ch)
			if ch == '"' {
				if nxt, _, rerr := s.r.ReadRune(); rerr == nil && nxt == '"' {
					b.WriteRune(nxt)
				} else if rerr == nil {
					_ = s.r.UnreadRune()
					state = stNormal
				} else {
					state = stNormal
				}
			}
		case stBacktick:
			begin()
			b.WriteRune(ch)
			if ch == '`' {
				state = stNormal
			}
		case stLineComment:
			if ch == '\n' {
				s.line++
				state = stNormal
			}
		case stBlockComment:
			if ch == '*' {
				if nxt, _, rerr := s.r.ReadRune(); rerr == nil && nxt == '/' {
					state = stNormal
					if startLine != 0 {
						b.WriteRune(' ') // keep tokens separated across comments
					}
				} else if rerr == nil {
					_ = s.r.UnreadRune()
				}
			} else if ch == '\n' {
				s.line++
			}
		default: // stNormal
			switch ch {
			case '\'':
				begin()
				b.WriteRune(ch)
				state = stSingle
			case '"':
				begin()
				b.WriteRune(ch)
				state = stDouble
			case '`':
				begin()
				b.WriteRune(ch)
				state = stBacktick
			case '[':
				begin()
				b.WriteRune(ch)
				bracketDepth++
			case ']':
				begin()
				b.WriteRune(ch)
				if bracketDepth > 0 {
					bracketDepth--
				}
			case ';':
				if bracketDepth == 0 {
					if stmt, ok := commit(); ok {
						return stmt, nil
					}
					startLine = 0
				} else {
					begin()
					b.WriteRune(ch)
				}
			case '\n':
				s.line++
				if startLine != 0 {
					b.WriteRune(ch)
				}
			case '-', '/':
				peek, _, rerr := s.r.ReadRune()
				if rerr == nil && ((ch == '-' && peek == '-') || (ch == '/' && peek == '*')) {
					if ch == '-' {
						state = stLineComment
					} else {
						state = stBlockComment
					}
				} else {
					if rerr == nil {
						_ = s.r.UnreadRune()
					}
					if !isSpace(ch) {
						begin()
					}
					b.WriteRune(ch)
				}
			default:
				if !isSpace(ch) {
					begin()
				}
				b.WriteRune(ch)
			}
		}
	}
}

// SplitAll is the test/small-input convenience over Scanner.
func SplitAll(r io.Reader) ([]Statement, error) {
	sc := NewScanner(r)
	var out []Statement
	for {
		st, err := sc.Next()
		if err == io.EOF {
			return out, nil
		}
		if err != nil {
			return nil, err
		}
		out = append(out, st)
	}
}

func isSpace(ch rune) bool {
	return ch == ' ' || ch == '\t' || ch == '\r' || ch == '\n' || ch == '\f' || ch == '\v'
}
