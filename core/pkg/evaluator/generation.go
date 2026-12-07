package evaluator

import "github.com/open-feature/flagd/core/pkg/model"

// GenerationMetadataKey names the flag set metadata in which the source stamps
// how new its document is (cosmos-agents' emitter, ENG-19650). flagd copies a
// document's metadata onto each of its flags.
const GenerationMetadataKey = "generation"

// lowestGeneration is the oldest document among the flags a bulk evaluation
// serves, so a client can refuse a response that is older than one it already
// applied. It is reported only when every flag carries a numeric generation: a
// flag from a source that stamps none (an older emitter, a file) makes the age
// of the whole response unknown.
func lowestGeneration(flags []model.Flag) (float64, bool) {
	if len(flags) == 0 {
		return 0, false
	}

	lowest := 0.0
	for i, flag := range flags {
		generation, ok := flag.Metadata[GenerationMetadataKey].(float64)
		if !ok {
			return 0, false
		}
		if i == 0 || generation < lowest {
			lowest = generation
		}
	}

	return lowest, true
}
