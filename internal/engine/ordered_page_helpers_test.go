package engine

import "context"

// commitOrderedPages adapts callback-based durability tests to the item runner.
func (tx *Tx) commitOrderedPages(ctx context.Context, callbacks []func(*Tx) error, savepointLimit uint64) ([]orderedPageResult, error) {
	items := make([]OrderedUpdateItem, len(callbacks))
	for i, callback := range callbacks {
		items[i].Apply = callback
	}
	return tx.commitOrderedPageItems(ctx, items, savepointLimit, false, false)
}
