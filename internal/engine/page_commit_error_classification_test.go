package engine

import (
	"errors"
	"fmt"
	"testing"

	"github.com/mrchypark/latticedb-go/internal/pagestore"
)

func TestPageCommitErrorClassificationWithReloadFailure(t *testing.T) {
	commitFailure := errors.New("commit failure")
	reloadFailure := errors.New("reload failure")
	for _, tt := range []struct {
		name     string
		commit   error
		resource bool
	}{
		{"ambiguous", commitFailure, false},
		{"snapshot growth", pagestore.ErrSnapshotGrowth, true},
		{"snapshot write limit", pagestore.ErrSnapshotWriteLimit, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			commitErr := fmt.Errorf("commit: %w", tt.commit)
			err := errors.Join(pageCommitError(commitErr), reloadFailure)
			if !errors.Is(err, tt.commit) || !errors.Is(err, reloadFailure) {
				t.Fatalf("error %v does not preserve both causes", err)
			}
			if errors.Is(err, ErrResourceLimit) != tt.resource || errors.Is(err, ErrCommitOutcomeUnknown) == tt.resource {
				t.Fatalf("error %v has incorrect commit classification", err)
			}
		})
	}
}
