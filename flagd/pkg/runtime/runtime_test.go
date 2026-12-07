package runtime

import (
	"context"
	"errors"
	"testing"

	evalmock "github.com/open-feature/flagd/core/pkg/evaluator/mock"
	"github.com/open-feature/flagd/core/pkg/logger"
	"github.com/open-feature/flagd/core/pkg/store"
	"github.com/open-feature/flagd/core/pkg/sync"
	"go.uber.org/mock/gomock"
)

type noopSyncService struct{ emitted []string }

func (n *noopSyncService) Start(context.Context) error { return nil }
func (n *noopSyncService) Emit(source string)          { n.emitted = append(n.emitted, source) }

// A payload that fails validation leaves the last good document in the store,
// so the served hash must stay the last good document's (ENG-19649).
func TestUpdateAndEmit_RejectedPayloadKeepsTheServedHash(t *testing.T) {
	ctrl := gomock.NewController(t)
	evaluator := evalmock.NewMockIEvaluator(ctrl)
	served := store.NewServedDocuments()
	r := &Runtime{
		Evaluator:       evaluator,
		Logger:          logger.NewLogger(nil, false),
		SyncService:     &noopSyncService{},
		SourceState:     store.NewSourceState(),
		ServedDocuments: served,
	}
	const source = "grpc://relay:8015"

	evaluator.EXPECT().SetState(gomock.Any()).Return(nil)
	r.updateAndEmit(sync.DataSync{Source: source, FlagData: `{"flags":{"a":{}}}`})
	good := served.List()
	if len(good) != 1 {
		t.Fatalf("expected the accepted document to be recorded, got %+v", good)
	}

	evaluator.EXPECT().SetState(gomock.Any()).Return(errors.New("invalid flag"))
	r.updateAndEmit(sync.DataSync{Source: source, FlagData: `{"flags":{"a":"broken"}}`})

	if after := served.List(); len(after) != 1 || after[0].SHA256 != good[0].SHA256 {
		t.Fatalf("a rejected payload must not change the served hash: before %+v, after %+v", good, after)
	}
}
