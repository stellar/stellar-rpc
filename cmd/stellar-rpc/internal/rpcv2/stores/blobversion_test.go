package stores

import (
	"errors"
	"testing"
)

// Only an unknown version is an upgrade problem. An empty blob has no version
// byte, so it must not read as one: readers count it as a bad file.
func TestCheckBlobVersion_OnlyUnknownVersionIsUnsupported(t *testing.T) {
	if err := CheckBlobVersion([]byte{1, 2}, 1); err != nil {
		t.Fatalf("matching version: %v", err)
	}
	if err := CheckBlobVersion([]byte{2}, 1); !errors.Is(err, ErrUnsupportedVersion) {
		t.Errorf("unknown version error = %v, want it to wrap ErrUnsupportedVersion", err)
	}
	for _, blob := range [][]byte{nil, {}} {
		err := CheckBlobVersion(blob, 1)
		if err == nil || errors.Is(err, ErrUnsupportedVersion) {
			t.Errorf("empty blob error = %v, want an error that is not ErrUnsupportedVersion", err)
		}
	}
}
