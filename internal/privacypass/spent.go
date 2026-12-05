package privacypass

import (
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
)

// SpentSet remembers every token nonce redeemed under one issuer key. It
// never forgets one while that key is pinned: a token is good until spent,
// so forgetting would let it be spent again. With a path it appends each
// nonce to that file before answering, so a restart refuses what was spent
// before it. A new issuer key starts a new set (and a new file).
type SpentSet struct {
	mu    sync.Mutex
	seen  map[[nonceSize]byte]struct{}
	file  *os.File
	limit int
}

// spentLimit bounds the nonces one set holds. Past it the set refuses every
// token instead of forgetting old ones; the issuer rotates its key long
// before then.
const spentLimit = 1 << 22

// OpenSpentSet loads the nonces saved at path, or starts an empty set in
// memory when path is empty.
func OpenSpentSet(path string) (*SpentSet, error) {
	set := &SpentSet{seen: make(map[[nonceSize]byte]struct{}), limit: spentLimit}
	if path == "" {
		return set, nil
	}
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_APPEND, 0o600)
	if err != nil {
		return nil, fmt.Errorf("open spent tokens: %w", err)
	}
	var nonce [nonceSize]byte
	for {
		_, err := io.ReadFull(file, nonce[:])
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			_ = file.Close()
			return nil, fmt.Errorf("read spent tokens: %w", err)
		}
		set.seen[nonce] = struct{}{}
	}
	set.file = file
	return set, nil
}

// Spend records nonce and reports whether it was new. A nonce that cannot
// be saved counts as spent: refusing a good token is safe, accepting a
// replay is not.
func (s *SpentSet) Spend(nonce [nonceSize]byte) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, spent := s.seen[nonce]; spent || len(s.seen) >= s.limit {
		return false
	}
	if s.file != nil {
		if _, err := s.file.Write(nonce[:]); err != nil || s.file.Sync() != nil {
			return false
		}
	}
	s.seen[nonce] = struct{}{}
	return true
}

// Close releases the file behind the set.
func (s *SpentSet) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.file == nil {
		return nil
	}
	return s.file.Close()
}

// Redeem verifies token against issuer and spends it: ErrInvalidToken for a
// token that is not the issuer's, ErrSpent for one redeemed before.
func (i *Issuer) Redeem(token []byte, spent *SpentSet) error {
	nonce, err := i.Verify(token)
	if err != nil {
		return err
	}
	if !spent.Spend(nonce) {
		return ErrSpent
	}
	return nil
}
