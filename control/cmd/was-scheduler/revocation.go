package main

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/spiffe/go-spiffe/v2/spiffeid"
	"github.com/spiffe/go-spiffe/v2/spiffetls/tlsconfig"
)

type fingerprint = [sha256.Size]byte

// Keep the leaf presented at handshake even if the agent later rotates it.
type session struct {
	id           spiffeid.ID
	leaf, server fingerprint
}

// Immutable after publication. A nil policy means no local restrictions.
type revocations struct {
	all    bool
	ids    map[spiffeid.ID]bool
	leaves map[fingerprint]bool
}

func (r *revocations) denies(c session) bool {
	return r != nil && (r.all || r.ids[c.id] || r.leaves[c.leaf] || r.leaves[c.server])
}

func readRevocations(path string, proxy spiffeid.ID) (*revocations, error) {
	if !filepath.IsAbs(path) {
		return nil, errors.New("revocations_file requires an absolute path")
	}
	// A FIFO in place of the file must not hang startup or subsequent reloads.
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Mode().Perm()&0022 != 0 {
		return nil, errors.New("revocations_file must be a regular file without group or public write access")
	}
	const limit = 1 << 20
	data, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil {
		return nil, err
	}
	var entries []string
	if len(data) > limit || json.Unmarshal(data, &entries) != nil || entries == nil {
		return nil, errors.New("expected a JSON array of revocations up to 1 MiB")
	}
	r := &revocations{ids: make(map[spiffeid.ID]bool), leaves: make(map[fingerprint]bool)}
	for i, entry := range entries {
		if raw, ok := strings.CutPrefix(entry, "sha256:"); ok {
			var fp fingerprint
			if len(raw) != hex.EncodedLen(len(fp)) {
				return nil, fmt.Errorf("invalid fingerprint length at entry %d", i)
			}
			if _, err := hex.Decode(fp[:], []byte(raw)); err != nil {
				return nil, fmt.Errorf("invalid fingerprint at entry %d", i)
			}
			r.leaves[fp] = true
		} else {
			id, err := spiffeid.FromString(entry)
			if err != nil {
				return nil, fmt.Errorf("invalid SPIFFE ID at entry %d", i)
			}
			r.ids[id] = true
		}
	}
	r.all = r.ids[proxy]
	return r, nil
}

func (s *scheduler) reloadRevocations(path string, proxy spiffeid.ID) error {
	r, err := readRevocations(path, proxy)
	if err != nil {
		r = &revocations{all: true}
	}
	// Serialize the policy transition with dispatch and lease renewal. Removal
	// of a block never resurrects a previously invalidated registration.
	s.mu.Lock()
	s.revoked.Store(r)
	for _, n := range s.nodes {
		if !n.WorkerID.IsZero() && r.denies(n.registration) {
			n.validUntil = time.Time{}
		}
	}
	s.mu.Unlock()
	return err
}

func (s *scheduler) watchRevocations(ctx context.Context, path string, proxy spiffeid.ID) error {
	changes := make(chan os.Signal, 1)
	signal.Notify(changes, syscall.SIGHUP)
	if err := s.reloadRevocations(path, proxy); err != nil {
		signal.Stop(changes)
		return fmt.Errorf("load SPIFFE revocations: %w", err)
	}
	go func() {
		defer signal.Stop(changes)
		for {
			select {
			case <-ctx.Done():
				return
			case <-changes:
				if err := s.reloadRevocations(path, proxy); err != nil {
					log.Printf("SPIFFE revocation reload failed, denying all workloads: %v", err)
				} else {
					log.Print("SPIFFE revocations reloaded")
				}
			}
		}
	}()
	return nil
}

// Layer local restrictions over go-spiffe's chain verification and ID grants.
func (s *scheduler) authorizePeer(allow tlsconfig.Authorizer) tlsconfig.Authorizer {
	return func(id spiffeid.ID, chains [][]*x509.Certificate) error {
		if err := allow(id, chains); err != nil {
			return err
		}
		r := s.revoked.Load()
		if r != nil && (r.all || r.ids[id] || r.leaves[sha256.Sum256(chains[0][0].Raw)]) {
			return errors.New("revoked workload")
		}
		return nil
	}
}

func (s *scheduler) bindServerLeaf(cfg *tls.Config) {
	get := cfg.GetCertificate
	cfg.GetCertificate = func(hello *tls.ClientHelloInfo) (*tls.Certificate, error) {
		cert, err := get(hello)
		if err != nil {
			return nil, err
		}
		p, _ := hello.Context().Value(peerKey{}).(*peer)
		if p == nil {
			return nil, errors.New("missing SPIFFE connection context")
		}
		p.server = sha256.Sum256(cert.Leaf.Raw)
		p.serverExpiry = cert.Leaf.NotAfter
		if r := s.revoked.Load(); r != nil && (r.all || r.leaves[p.server]) {
			return nil, errors.New("revoked proxy")
		}
		return cert, nil
	}
}
