package store

import (
	"crypto/sha256"
	"encoding/hex"
	"sort"
	"sync"
	"time"
)

// ServedDocument is the document a sync source last had applied: the sha256 of
// its raw flag configuration, exactly as the sync payload carried it, and when
// it was last accepted.
type ServedDocument struct {
	Source     string    `json:"source"`
	SHA256     string    `json:"sha256"`
	AcceptedAt time.Time `json:"acceptedAt"`
}

// ServedDocuments tracks, per sync source, the document flagd is serving. It is
// written only after a payload was applied, so a payload that failed validation
// (and left the last good document in place) keeps the previous hash. A sync
// server can hash the exact string it sends and compare it with this one to
// tell whether a replica serves what it was sent (cosmos ENG-19649).
// The zero value is not usable; construct with NewServedDocuments.
type ServedDocuments struct {
	mu        sync.RWMutex
	documents map[string]ServedDocument
}

func NewServedDocuments() *ServedDocuments {
	return &ServedDocuments{documents: map[string]ServedDocument{}}
}

// Accepted records that the given source's flag data was applied at the given time.
func (s *ServedDocuments) Accepted(source string, flagData string, at time.Time) {
	if s == nil {
		return
	}
	sum := sha256.Sum256([]byte(flagData))
	s.mu.Lock()
	defer s.mu.Unlock()
	s.documents[source] = ServedDocument{Source: source, SHA256: hex.EncodeToString(sum[:]), AcceptedAt: at.UTC()}
}

// List returns every source's served document, ordered by source. A nil
// receiver returns none.
func (s *ServedDocuments) List() []ServedDocument {
	if s == nil {
		return []ServedDocument{}
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	documents := make([]ServedDocument, 0, len(s.documents))
	for _, document := range s.documents {
		documents = append(documents, document)
	}
	sort.Slice(documents, func(i, j int) bool { return documents[i].Source < documents[j].Source })
	return documents
}
