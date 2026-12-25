package latticedb

import (
	"context"

	"github.com/mrchypark/latticedb-go/internal/engine"
)

// PropertyRangeOptions configures an ordered property index range or prefix scan.
type PropertyRangeOptions = engine.PropertyRangeOptions

func (db *DB) CreateNodeCompositePropertyIndex(label, partitionProperty, rangeProperty string) error {
	inner, err := db.requireOpen()
	if err != nil {
		return wrapError(err)
	}
	return wrapError(inner.CreateNodeCompositePropertyIndex(label, partitionProperty, rangeProperty))
}

func (db *DB) CreateNodeCompositePropertyIndexContext(ctx context.Context, label, partitionProperty, rangeProperty string) error {
	inner, err := db.requireOpen()
	if err != nil {
		return wrapError(err)
	}
	return wrapError(inner.CreateNodeCompositePropertyIndexContext(ctx, label, partitionProperty, rangeProperty))
}

func (db *DB) DropNodeCompositePropertyIndex(label, partitionProperty, rangeProperty string) error {
	inner, err := db.requireOpen()
	if err != nil {
		return wrapError(err)
	}
	return wrapError(inner.DropNodeCompositePropertyIndex(label, partitionProperty, rangeProperty))
}

func (db *DB) CreateEdgeCompositePropertyIndex(edgeType, partitionProperty, rangeProperty string) error {
	inner, err := db.requireOpen()
	if err != nil {
		return wrapError(err)
	}
	return wrapError(inner.CreateEdgeCompositePropertyIndex(edgeType, partitionProperty, rangeProperty))
}

func (db *DB) CreateEdgeCompositePropertyIndexContext(ctx context.Context, edgeType, partitionProperty, rangeProperty string) error {
	inner, err := db.requireOpen()
	if err != nil {
		return wrapError(err)
	}
	return wrapError(inner.CreateEdgeCompositePropertyIndexContext(ctx, edgeType, partitionProperty, rangeProperty))
}

func (db *DB) DropEdgeCompositePropertyIndex(edgeType, partitionProperty, rangeProperty string) error {
	inner, err := db.requireOpen()
	if err != nil {
		return wrapError(err)
	}
	return wrapError(inner.DropEdgeCompositePropertyIndex(edgeType, partitionProperty, rangeProperty))
}

func (tx *Tx) FindNodesByLabelPropertyRange(label, property string, opts PropertyRangeOptions) ([]NodeID, error) {
	if tx == nil || tx.inner == nil {
		return nil, wrapError(ErrInactiveTx)
	}
	ids, err := tx.inner.FindNodesByLabelPropertyRange(label, property, opts)
	return ids, wrapError(err)
}

func (tx *Tx) FindNodesByLabelPropertyRangeContext(ctx context.Context, label, property string, opts PropertyRangeOptions) ([]NodeID, error) {
	if tx == nil || tx.inner == nil {
		return nil, wrapError(ErrInactiveTx)
	}
	ids, err := tx.inner.FindNodesByLabelPropertyRangeContext(ctx, label, property, opts)
	return ids, wrapError(err)
}

func (tx *Tx) FindNodesByLabelCompositePropertyRange(label, partitionProperty string, partitionValue any, rangeProperty string, opts PropertyRangeOptions) ([]NodeID, error) {
	if tx == nil || tx.inner == nil {
		return nil, wrapError(ErrInactiveTx)
	}
	ids, err := tx.inner.FindNodesByLabelCompositePropertyRange(label, partitionProperty, partitionValue, rangeProperty, opts)
	return ids, wrapError(err)
}

func (tx *Tx) FindNodesByLabelCompositePropertyRangeContext(ctx context.Context, label, partitionProperty string, partitionValue any, rangeProperty string, opts PropertyRangeOptions) ([]NodeID, error) {
	if tx == nil || tx.inner == nil {
		return nil, wrapError(ErrInactiveTx)
	}
	ids, err := tx.inner.FindNodesByLabelCompositePropertyRangeContext(ctx, label, partitionProperty, partitionValue, rangeProperty, opts)
	return ids, wrapError(err)
}

func (tx *Tx) FindEdgesByTypePropertyRange(edgeType, property string, opts PropertyRangeOptions) ([]EdgeID, error) {
	if tx == nil || tx.inner == nil {
		return nil, wrapError(ErrInactiveTx)
	}
	ids, err := tx.inner.FindEdgesByTypePropertyRange(edgeType, property, opts)
	return ids, wrapError(err)
}

func (tx *Tx) FindEdgesByTypePropertyRangeContext(ctx context.Context, edgeType, property string, opts PropertyRangeOptions) ([]EdgeID, error) {
	if tx == nil || tx.inner == nil {
		return nil, wrapError(ErrInactiveTx)
	}
	ids, err := tx.inner.FindEdgesByTypePropertyRangeContext(ctx, edgeType, property, opts)
	return ids, wrapError(err)
}

func (tx *Tx) FindEdgesByTypeCompositePropertyRange(edgeType, partitionProperty string, partitionValue any, rangeProperty string, opts PropertyRangeOptions) ([]EdgeID, error) {
	if tx == nil || tx.inner == nil {
		return nil, wrapError(ErrInactiveTx)
	}
	ids, err := tx.inner.FindEdgesByTypeCompositePropertyRange(edgeType, partitionProperty, partitionValue, rangeProperty, opts)
	return ids, wrapError(err)
}

func (tx *Tx) FindEdgesByTypeCompositePropertyRangeContext(ctx context.Context, edgeType, partitionProperty string, partitionValue any, rangeProperty string, opts PropertyRangeOptions) ([]EdgeID, error) {
	if tx == nil || tx.inner == nil {
		return nil, wrapError(ErrInactiveTx)
	}
	ids, err := tx.inner.FindEdgesByTypeCompositePropertyRangeContext(ctx, edgeType, partitionProperty, partitionValue, rangeProperty, opts)
	return ids, wrapError(err)
}
