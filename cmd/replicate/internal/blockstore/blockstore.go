// Package blockstore implements the 4 KiB blake3 content-addressed,
// age-encrypted block layer used by cmd/replicate on top of
// hanzo.ai/vfs/pkg/backend.
package blockstore

import (
	"bytes"
	"container/list"
	"context"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"sync"

	"github.com/zeebo/blake3"
	"hanzo.ai/vfs/pkg/backend"
	"lux.network/age"
)

// BlockSize is the canonical page size for replicated zapdb blocks.
const BlockSize = 4096

// BlockID is the lowercase hex blake3-256 digest of an encrypted block.
type BlockID string

// HashBlock returns the BlockID for the given ciphertext bytes.
func HashBlock(ciphertext []byte) BlockID {
	sum := blake3.Sum256(ciphertext)
	return BlockID(hex.EncodeToString(sum[:]))
}

// Verify checks that ciphertext hashes to id.
func (id BlockID) Verify(ciphertext []byte) error {
	got := HashBlock(ciphertext)
	if subtle.ConstantTimeCompare([]byte(id), []byte(got)) != 1 {
		return fmt.Errorf("block: hash mismatch: have %s, computed %s", id, got)
	}
	return nil
}

// Path returns the backend key for id: blocks/<2-hex>/<hash>.zap.age.
func (id BlockID) Path() string {
	if len(id) < 2 {
		return "blocks/" + string(id) + ".zap.age"
	}
	return "blocks/" + string(id[:2]) + "/" + string(id) + ".zap.age"
}

// Pad zero-pads or truncates plaintext to BlockSize.
func Pad(plaintext []byte) []byte {
	if len(plaintext) == BlockSize {
		return plaintext
	}
	out := make([]byte, BlockSize)
	if len(plaintext) < BlockSize {
		copy(out, plaintext)
		return out
	}
	copy(out, plaintext[:BlockSize])
	return out
}

// Crypto wraps age recipients and identities for per-block encryption.
type Crypto struct {
	recipients []age.Recipient
	identities []age.Identity
}

// NewCrypto constructs a Crypto with write recipients and/or read identities.
func NewCrypto(recipients []age.Recipient, identities []age.Identity) (*Crypto, error) {
	if len(recipients) == 0 && len(identities) == 0 {
		return nil, fmt.Errorf("crypto: at least one of recipients or identities required")
	}
	return &Crypto{recipients: recipients, identities: identities}, nil
}

// Encrypt encrypts plaintext to the configured recipients.
func (c *Crypto) Encrypt(plaintext []byte) ([]byte, error) {
	if len(c.recipients) == 0 {
		return nil, fmt.Errorf("crypto: encrypt called with no recipients")
	}
	var buf bytes.Buffer
	w, err := age.Encrypt(&buf, c.recipients...)
	if err != nil {
		return nil, fmt.Errorf("crypto: age.Encrypt: %w", err)
	}
	if _, err := w.Write(plaintext); err != nil {
		return nil, fmt.Errorf("crypto: write plaintext: %w", err)
	}
	if err := w.Close(); err != nil {
		return nil, fmt.Errorf("crypto: finalize: %w", err)
	}
	return buf.Bytes(), nil
}

// Decrypt decrypts ciphertext with the configured identities.
func (c *Crypto) Decrypt(ciphertext []byte) ([]byte, error) {
	if len(c.identities) == 0 {
		return nil, fmt.Errorf("crypto: decrypt called with no identities")
	}
	r, err := age.Decrypt(bytes.NewReader(ciphertext), c.identities...)
	if err != nil {
		return nil, fmt.Errorf("crypto: age.Decrypt: %w", err)
	}
	plaintext, err := io.ReadAll(r)
	if err != nil {
		return nil, fmt.Errorf("crypto: read plaintext: %w", err)
	}
	return plaintext, nil
}

// HasIdentities reports whether read decryption is possible.
func (c *Crypto) HasIdentities() bool { return len(c.identities) > 0 }

// HasRecipients reports whether write encryption is possible.
func (c *Crypto) HasRecipients() bool { return len(c.recipients) > 0 }

type cacheEntry struct {
	id  BlockID
	val []byte
}

type cache struct {
	mu       sync.Mutex
	items    map[BlockID]*list.Element
	order    *list.List
	bytesIn  int64
	maxBytes int64
}

func newCache(maxBytes int64) *cache {
	return &cache{
		items:    make(map[BlockID]*list.Element),
		order:    list.New(),
		maxBytes: maxBytes,
	}
}

func (c *cache) get(id BlockID) ([]byte, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	el, ok := c.items[id]
	if !ok {
		return nil, false
	}
	c.order.MoveToFront(el)
	return el.Value.(*cacheEntry).val, true
}

func (c *cache) put(id BlockID, val []byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.items[id]; ok {
		entry := el.Value.(*cacheEntry)
		c.bytesIn += int64(len(val) - len(entry.val))
		entry.val = val
		c.order.MoveToFront(el)
		return
	}
	el := c.order.PushFront(&cacheEntry{id: id, val: val})
	c.items[id] = el
	c.bytesIn += int64(len(val))
	for c.maxBytes > 0 && c.bytesIn > c.maxBytes && c.order.Len() > 0 {
		back := c.order.Back()
		entry := back.Value.(*cacheEntry)
		c.order.Remove(back)
		delete(c.items, entry.id)
		c.bytesIn -= int64(len(entry.val))
	}
}

func (c *cache) delete(id BlockID) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.items[id]; ok {
		c.bytesIn -= int64(len(el.Value.(*cacheEntry).val))
		c.order.Remove(el)
		delete(c.items, id)
	}
}

// Config holds construction parameters for VFS.
type Config struct {
	Backend  backend.Backend
	Crypto   *Crypto
	CacheMax int64
}

// VFS wraps a backend.Backend and per-block age Crypto with an LRU cache.
type VFS struct {
	be     backend.Backend
	crypto *Crypto
	cache  *cache
}

// New constructs a blockstore VFS.
func New(cfg Config) (*VFS, error) {
	if cfg.Backend == nil {
		return nil, fmt.Errorf("blockstore: backend required")
	}
	if cfg.Crypto == nil {
		return nil, fmt.Errorf("blockstore: crypto required")
	}
	return &VFS{
		be:     cfg.Backend,
		crypto: cfg.Crypto,
		cache:  newCache(cfg.CacheMax),
	}, nil
}

// PutBlock pads, encrypts, and stores a block, returning its BlockID.
func (v *VFS) PutBlock(ctx context.Context, plaintext []byte) (BlockID, error) {
	if !v.crypto.HasRecipients() {
		return "", fmt.Errorf("blockstore.PutBlock: crypto has no recipients (read-only mode)")
	}
	padded := Pad(plaintext)
	ct, err := v.crypto.Encrypt(padded)
	if err != nil {
		return "", fmt.Errorf("blockstore.PutBlock: encrypt: %w", err)
	}
	id := HashBlock(ct)
	if err := v.be.Put(ctx, id.Path(), ct); err != nil {
		return "", fmt.Errorf("blockstore.PutBlock: backend.Put: %w", err)
	}
	v.cache.put(id, padded)
	return id, nil
}

// GetBlock fetches, verifies, and decrypts a block by ID.
func (v *VFS) GetBlock(ctx context.Context, id BlockID) ([]byte, error) {
	if cached, ok := v.cache.get(id); ok {
		return cached, nil
	}
	if !v.crypto.HasIdentities() {
		return nil, fmt.Errorf("blockstore.GetBlock: crypto has no identities (write-only mode)")
	}
	ct, _, err := v.be.Get(ctx, id.Path(), backend.Unbounded)
	if err != nil {
		if errors.Is(err, backend.ErrNotFound) {
			return nil, err
		}
		return nil, fmt.Errorf("blockstore.GetBlock: backend.Get: %w", err)
	}
	if err := id.Verify(ct); err != nil {
		return nil, fmt.Errorf("blockstore.GetBlock: integrity: %w", err)
	}
	pt, err := v.crypto.Decrypt(ct)
	if err != nil {
		return nil, fmt.Errorf("blockstore.GetBlock: decrypt: %w", err)
	}
	v.cache.put(id, pt)
	return pt, nil
}

// Delete removes a block from the backend and cache.
func (v *VFS) Delete(ctx context.Context, id BlockID) error {
	v.cache.delete(id)
	return v.be.Delete(ctx, id.Path())
}

// Close releases the backend.
func (v *VFS) Close() error { return v.be.Close() }
