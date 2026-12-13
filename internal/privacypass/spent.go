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
	// saved is how many bytes of file hold whole nonces. broken is set
	// once a failed append could not be cut back to saved: the nonces
	// after the tear would read wrong, so the set refuses every token.
	saved  int64
	broken bool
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
	// Not O_APPEND: Windows then grants no right to truncate, which load
	// and save need to cut a torn nonce off. save writes at saved instead.
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, fmt.Errorf("open spent tokens: %w", err)
	}
	if err := set.load(file); err != nil {
		_ = file.Close()
		return nil, fmt.Errorf("read spent tokens: %w", err)
	}
	set.file = file
	return set, nil
}

// load reads the whole nonces in file. A shorter tail is an append a crash
// cut short, whose token was never accepted: it is cut off, so the next
// append starts on a whole nonce.
func (s *SpentSet) load(file *os.File) error {
	var nonce [nonceSize]byte
	for {
		_, err := io.ReadFull(file, nonce[:])
		switch {
		case errors.Is(err, io.EOF):
			return nil
		case errors.Is(err, io.ErrUnexpectedEOF):
			return file.Truncate(s.saved)
		case err != nil:
			return err
		}
		s.seen[nonce] = struct{}{}
		s.saved += nonceSize
	}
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
	if s.file != nil && !s.save(nonce) {
		return false
	}
	s.seen[nonce] = struct{}{}
	return true
}

// save writes nonce after the last whole one and syncs the file. A failed append is cut back
// to the last whole nonce, so a later one does not land after a torn one.
func (s *SpentSet) save(nonce [nonceSize]byte) bool {
	if s.broken {
		return false
	}
	_, err := s.file.WriteAt(nonce[:], s.saved)
	if err == nil {
		err = s.file.Sync()
	}
	if err != nil {
		s.broken = s.file.Truncate(s.saved) != nil
		return false
	}
	s.saved += nonceSize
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
