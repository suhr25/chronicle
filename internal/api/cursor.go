package api

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
)

type pageCursor struct {
	Version int    `json:"v"`
	Offset  int    `json:"o"`
	Hash    string `json:"h"`
	Start   int64  `json:"s"`
	End     int64  `json:"e"`
}

func queryHash(query, target string) string {
	sum := sha256.Sum256([]byte(query + "\n" + target))
	return hex.EncodeToString(sum[:8])
}

func encodeCursor(offset int, hash string, start, end int64) (string, error) {
	payload, err := json.Marshal(pageCursor{
		Version: 1,
		Offset:  offset,
		Hash:    hash,
		Start:   start,
		End:     end,
	})
	if err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(payload), nil
}

func decodeCursor(raw, hash string) (pageCursor, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return pageCursor{}, nil
	}
	decoded, err := base64.RawURLEncoding.DecodeString(raw)
	if err != nil {
		decoded, err = base64.URLEncoding.DecodeString(raw)
		if err != nil {
			return pageCursor{}, fmt.Errorf("invalid cursor")
		}
	}
	var cur pageCursor
	if err := json.Unmarshal(decoded, &cur); err != nil {
		return pageCursor{}, fmt.Errorf("invalid cursor")
	}
	if cur.Version != 1 || cur.Offset < 0 || cur.Hash == "" || cur.Start <= 0 || cur.End <= 0 {
		return pageCursor{}, fmt.Errorf("invalid cursor")
	}
	if cur.Hash != hash {
		return pageCursor{}, fmt.Errorf("invalid cursor")
	}
	if cur.End < cur.Start {
		return pageCursor{}, fmt.Errorf("invalid cursor")
	}
	return cur, nil
}

func pageBounds(total, offset, limit int) (int, int, bool, error) {
	if offset < 0 {
		return 0, 0, false, fmt.Errorf("invalid cursor")
	}
	if offset > total {
		return 0, 0, false, fmt.Errorf("invalid cursor")
	}
	end := offset + limit
	if end > total {
		end = total
	}
	return offset, end, end < total, nil
}
