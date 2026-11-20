package pidurable

import "github.com/tsukisic/gopi/internal/chord"

const maxPiInteger = chord.MaxSafeInteger

func applyChordOps(root any, raw []byte) (any, error) {
	return chord.Apply(root, raw)
}

func decodeChordJSON(raw []byte) (any, error) {
	return chord.Decode(raw)
}
