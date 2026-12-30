package taskstore

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"
)

// FileBoardClaimStore is a durable [BoardClaimStore] backed by a JSON file.
// Every operation takes an exclusive cross-process lock, reads the current
// state, applies the monotonic-epoch or matching-epoch rule, and atomically
// replaces the file (temp file + fsync + rename, mode 0o600) when it changes.
// Expired leases are pruned automatically whenever the store is read or
// updated.
type FileBoardClaimStore struct {
	path     string
	lockPath string
}

var _ BoardClaimStore = (*FileBoardClaimStore)(nil)

// NewFileBoardClaimStore opens or initializes the claim file at path. Parent
// directories are created as needed, and an existing file must contain a JSON
// object mapping task IDs to [BoardClaim] values.
func NewFileBoardClaimStore(path string) (*FileBoardClaimStore, error) {
	if path == "" {
		return nil, fmt.Errorf("%w: file board claim store path is empty", ErrInvalidConfig)
	}
	path = filepath.Clean(path)
	if info, err := os.Stat(path); err == nil {
		if info.IsDir() {
			return nil, fmt.Errorf("%w: file board claim store path %q is a directory", ErrInvalidConfig, path)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("stat file board claim store %q: %w", path, err)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, fmt.Errorf("create file board claim store directory: %w", err)
	}
	s := &FileBoardClaimStore{path: path, lockPath: path + ".lock"}
	if err := s.withLock(context.Background(), func() error {
		claims, exists, err := s.load()
		if err != nil {
			return err
		}
		if !exists {
			return s.save(claims)
		}
		return nil
	}); err != nil {
		return nil, err
	}
	return s, nil
}

// GetClaim returns the unexpired claim stored for taskID.
func (s *FileBoardClaimStore) GetClaim(ctx context.Context, taskID string) (BoardClaim, bool, error) {
	var claim BoardClaim
	var ok bool
	err := s.withLock(ctx, func() error {
		claims, _, err := s.load()
		if err != nil {
			return err
		}
		if pruneExpiredBoardClaims(claims, time.Now().UTC()) {
			if err := s.save(claims); err != nil {
				return err
			}
		}
		claim, ok = claims[taskID]
		return nil
	})
	if err != nil {
		return BoardClaim{}, false, err
	}
	return claim, ok, nil
}

// SetClaim stores claim for taskID unless a higher epoch is already stored.
func (s *FileBoardClaimStore) SetClaim(ctx context.Context, taskID string, claim BoardClaim) error {
	return s.withLock(ctx, func() error {
		claims, _, err := s.load()
		if err != nil {
			return err
		}
		now := time.Now().UTC()
		pruned := pruneExpiredBoardClaims(claims, now)
		if cur, ok := claims[taskID]; ok && claim.Epoch < cur.Epoch {
			if pruned {
				return s.save(claims)
			}
			return nil
		}
		claims[taskID] = claim
		pruneExpiredBoardClaims(claims, now)
		return s.save(claims)
	})
}

// DeleteClaim removes the claim stored for taskID when its epoch matches.
func (s *FileBoardClaimStore) DeleteClaim(ctx context.Context, taskID string, epoch int) error {
	return s.withLock(ctx, func() error {
		claims, _, err := s.load()
		if err != nil {
			return err
		}
		pruned := pruneExpiredBoardClaims(claims, time.Now().UTC())
		if cur, ok := claims[taskID]; ok && cur.Epoch == epoch {
			delete(claims, taskID)
			return s.save(claims)
		}
		if pruned {
			return s.save(claims)
		}
		return nil
	})
}

func (s *FileBoardClaimStore) withLock(ctx context.Context, fn func() error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	unlock, err := acquireBoardClaimLock(ctx, s.lockPath)
	if err != nil {
		return fmt.Errorf("lock file board claim store: %w", err)
	}
	defer unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	return fn()
}

func (s *FileBoardClaimStore) load() (map[string]BoardClaim, bool, error) {
	raw, err := os.ReadFile(s.path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return make(map[string]BoardClaim), false, nil
		}
		return nil, false, fmt.Errorf("read file board claim store %q: %w", s.path, err)
	}
	if len(bytes.TrimSpace(raw)) == 0 {
		return make(map[string]BoardClaim), true, nil
	}
	var claims map[string]BoardClaim
	if err := json.Unmarshal(raw, &claims); err != nil {
		return nil, true, fmt.Errorf("decode file board claim store %q: %w", s.path, err)
	}
	if claims == nil {
		claims = make(map[string]BoardClaim)
	}
	return claims, true, nil
}

func (s *FileBoardClaimStore) save(claims map[string]BoardClaim) error {
	data, err := json.Marshal(claims)
	if err != nil {
		return fmt.Errorf("encode file board claim store: %w", err)
	}
	dir := filepath.Dir(s.path)
	tmp, err := os.CreateTemp(dir, "."+filepath.Base(s.path)+".tmp-*")
	if err != nil {
		return fmt.Errorf("create temp file board claim store: %w", err)
	}
	tmpName := tmp.Name()
	cleanup := func() { _ = os.Remove(tmpName) }
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		cleanup()
		return fmt.Errorf("chmod temp file board claim store: %w", err)
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		cleanup()
		return fmt.Errorf("write temp file board claim store: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		cleanup()
		return fmt.Errorf("sync temp file board claim store: %w", err)
	}
	if err := tmp.Close(); err != nil {
		cleanup()
		return fmt.Errorf("close temp file board claim store: %w", err)
	}
	if err := os.Rename(tmpName, s.path); err != nil {
		cleanup()
		return fmt.Errorf("replace file board claim store: %w", err)
	}
	if d, err := os.Open(dir); err == nil {
		_ = d.Sync()
		_ = d.Close()
	}
	return nil
}

func pruneExpiredBoardClaims(claims map[string]BoardClaim, now time.Time) bool {
	changed := false
	for id, claim := range claims {
		if until := parseFlexibleTime(claim.Until); until != nil && !until.After(now) {
			delete(claims, id)
			changed = true
		}
	}
	return changed
}
