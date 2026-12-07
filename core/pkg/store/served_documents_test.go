package store

import (
	"testing"
	"time"
)

func TestServedDocuments_HashesTheRawFlagData(t *testing.T) {
	s := NewServedDocuments()
	at := time.Date(2026, 12, 7, 0, 0, 0, 0, time.UTC)

	s.Accepted("grpc://example:8015", `{"flags":{}}`, at)

	documents := s.List()
	if len(documents) != 1 {
		t.Fatalf("expected one served document, got %d", len(documents))
	}
	// sha256 of the exact bytes {"flags":{}}
	const want = "b0c7411faa13dd876ec5dc0ee0d37461b0346afcd63632f8d2619f55f4f6dc48"
	if got := documents[0].SHA256; got != want {
		t.Fatalf("expected sha256 %s, got %s", want, got)
	}
	if documents[0].AcceptedAt != at || documents[0].Source != "grpc://example:8015" {
		t.Fatalf("unexpected document %+v", documents[0])
	}
}

func TestServedDocuments_KeepsOnlyTheLatestPerSource(t *testing.T) {
	s := NewServedDocuments()
	at := time.Now()

	s.Accepted("b", `{"flags":{"a":1}}`, at)
	first := s.List()[0].SHA256
	s.Accepted("b", `{"flags":{"a":2}}`, at)
	s.Accepted("a", `{"flags":{}}`, at)

	documents := s.List()
	if len(documents) != 2 || documents[0].Source != "a" || documents[1].Source != "b" {
		t.Fatalf("expected sources a and b in order, got %+v", documents)
	}
	if documents[1].SHA256 == first {
		t.Fatal("a newer accepted document must replace the source's hash")
	}
}

func TestServedDocuments_NilIsEmpty(t *testing.T) {
	var s *ServedDocuments
	s.Accepted("a", "{}", time.Now())
	if len(s.List()) != 0 {
		t.Fatal("a nil ServedDocuments must list nothing")
	}
}
