package index

const (
	minTokenLen = 2
	maxTokenLen = 64
)

// Tokenize splits text into lowercase ASCII alphanumeric tokens.
//
// Tokens are separated by whitespace, punctuation, slashes, colons, dots,
// underscores, hyphens, and any other non-alphanumeric byte. Empty and
// single-character tokens are dropped, tokens longer than 64 bytes are
// truncated, and the result is de-duplicated in first-seen order.
func Tokenize(text string) []string {
	if text == "" {
		return nil
	}

	seen := make(map[string]struct{})
	var out []string
	start := -1

	flush := func(end int) {
		if start < 0 {
			return
		}
		tok := text[start:end]
		start = -1
		if len(tok) < minTokenLen {
			return
		}
		if len(tok) > maxTokenLen {
			tok = tok[:maxTokenLen]
		}
		tok = asciiLower(tok)
		if _, ok := seen[tok]; ok {
			return
		}
		seen[tok] = struct{}{}
		out = append(out, tok)
	}

	for i := 0; i < len(text); i++ {
		if isTokenByte(text[i]) {
			if start < 0 {
				start = i
			}
			continue
		}
		flush(i)
	}
	flush(len(text))
	return out
}

func isTokenByte(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || (b >= '0' && b <= '9')
}

func asciiLower(s string) string {
	needs := false
	for i := 0; i < len(s); i++ {
		if s[i] >= 'A' && s[i] <= 'Z' {
			needs = true
			break
		}
	}
	if !needs {
		return s
	}
	buf := make([]byte, len(s))
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		buf[i] = c
	}
	return string(buf)
}
