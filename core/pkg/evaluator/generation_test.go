package evaluator_test

import (
	"context"
	"fmt"
	"testing"

	flagdEvaluator "github.com/open-feature/flagd/core/pkg/evaluator"
	"github.com/open-feature/flagd/core/pkg/logger"
	"github.com/open-feature/flagd/core/pkg/store"
	"github.com/open-feature/flagd/core/pkg/sync"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// generationDocument is one source's document: a flag named key, with the
// emitter's generation in the document metadata when generation is not nil.
func generationDocument(key string, generation any) string {
	metadata := ""
	if generation != nil {
		metadata = fmt.Sprintf(`, "metadata": {"generation": %v}`, generation)
	}

	return fmt.Sprintf(`{
  "flags": {
    %q: {"state": "ENABLED", "defaultVariant": "on", "variants": {"on": true, "off": false}}
  }%s
}`, key, metadata)
}

func TestResolveAllValues_Generation(t *testing.T) {
	tests := []struct {
		name       string
		documents  map[string]string
		generation any
	}{
		{
			name:       "one source: its generation",
			documents:  map[string]string{"a": generationDocument("flag_a", 42)},
			generation: float64(42),
		},
		{
			name: "two sources: the older document's",
			documents: map[string]string{
				"a": generationDocument("flag_a", 42),
				"b": generationDocument("flag_b", 40),
			},
			generation: float64(40),
		},
		{
			name: "a source that stamps none: unknown, so none",
			documents: map[string]string{
				"a": generationDocument("flag_a", 42),
				"b": generationDocument("flag_b", nil),
			},
		},
		{
			name:      "an older emitter: none",
			documents: map[string]string{"a": generationDocument("flag_a", nil)},
		},
		{
			name:      "a generation that is not a number: none",
			documents: map[string]string{"a": generationDocument("flag_a", `"42"`)},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := flagdEvaluator.NewJSON(logger.NewLogger(nil, false), store.NewFlags())
			for source, document := range tt.documents {
				require.NoError(t, e.SetState(sync.DataSync{FlagData: document, Source: source}))
			}

			values, metadata, err := e.ResolveAllValues(context.TODO(), "req", map[string]any{})
			require.NoError(t, err)
			require.Len(t, values, len(tt.documents))

			generation, ok := metadata[flagdEvaluator.GenerationMetadataKey]
			if tt.generation == nil {
				assert.False(t, ok, "expected no generation, got %v", generation)
			} else {
				assert.Equal(t, tt.generation, generation)
			}

			// Reported once for the response, not repeated on every flag.
			for _, value := range values {
				assert.NotContains(t, value.Metadata, flagdEvaluator.GenerationMetadataKey, value.FlagKey)
			}
		})
	}
}

// A single flag's evaluation keeps the document metadata flagd has always
// copied onto it.
func TestResolveBooleanValue_KeepsGeneration(t *testing.T) {
	e := flagdEvaluator.NewJSON(logger.NewLogger(nil, false), store.NewFlags())
	require.NoError(t, e.SetState(sync.DataSync{FlagData: generationDocument("flag_a", 42), Source: "a"}))

	_, _, _, metadata, err := e.ResolveBooleanValue(context.TODO(), "req", "flag_a", map[string]any{})
	require.NoError(t, err)
	assert.Equal(t, float64(42), metadata[flagdEvaluator.GenerationMetadataKey])
}
