package query

import "github.com/suhr25/chronicle/internal/index"

func tokenizeASCII(text string) []string {
	return index.Tokenize(text)
}
