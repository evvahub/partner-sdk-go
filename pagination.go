package evvapartner

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"strconv"
)

// Done is returned by Pager.Next and Pager.NextPage when there is nothing more to read.
var Done = errors.New("evvapartner: no more items")

// Page is one page of a cursor-paginated list.
type Page[T any] struct {
	Items []T
	// NextCursor continues the listing after this page; "" when HasMore is false.
	NextCursor string
	HasMore    bool
}

// Pager walks a cursor-paginated list page by page or item by item. Use All for a range-over-func loop:
//
//	for conv, err := range client.Conversations.List(ctx, creatorID, nil).All(ctx) {
//		if err != nil { return err }
//		...
//	}
//
// A Pager is not safe for concurrent use. Cursor reports where to resume later with a new Pager.
type Pager[T any] struct {
	fetch  func(ctx context.Context, cursor string) (*Page[T], error)
	cursor string
	done   bool
	buf    []T
	err    error
}

func newPager[T any](start string, fetch func(ctx context.Context, cursor string) (*Page[T], error)) *Pager[T] {
	return &Pager[T]{fetch: fetch, cursor: start}
}

// errPagerSetup is a pager that fails on first use (invalid arguments detected at construction).
func errPager[T any](err error) *Pager[T] { return &Pager[T]{err: err} }

// Cursor returns the cursor the next page will be requested with ("" before the first page of a fresh listing).
func (p *Pager[T]) Cursor() string { return p.cursor }

// NextPage fetches the next page. It returns Done when the listing is exhausted.
func (p *Pager[T]) NextPage(ctx context.Context) (*Page[T], error) {
	if p.err != nil {
		return nil, p.err
	}
	if p.done {
		return nil, Done
	}
	page, err := p.fetch(ctx, p.cursor)
	if err != nil {
		return nil, err
	}
	if !page.HasMore || page.NextCursor == "" {
		p.done = true
	} else if page.NextCursor == p.cursor {
		// A server that hands back the cursor it was given would loop forever; stop instead.
		p.done = true
		p.err = errors.New("evvapartner: pagination cursor did not advance")
	} else {
		p.cursor = page.NextCursor
	}
	return page, nil
}

// Next returns the next item, fetching pages as needed. It returns Done after the last item.
func (p *Pager[T]) Next(ctx context.Context) (T, error) {
	var zero T
	for len(p.buf) == 0 {
		page, err := p.NextPage(ctx)
		if err != nil {
			return zero, err
		}
		p.buf = page.Items
		if len(p.buf) == 0 && p.done {
			return zero, Done
		}
	}
	item := p.buf[0]
	p.buf = p.buf[1:]
	return item, nil
}

// All yields every remaining item. Iteration stops after yielding a non-nil error.
func (p *Pager[T]) All(ctx context.Context) iter.Seq2[T, error] {
	return func(yield func(T, error) bool) {
		for {
			item, err := p.Next(ctx)
			if errors.Is(err, Done) {
				return
			}
			if err != nil {
				var zero T
				yield(zero, err)
				return
			}
			if !yield(item, nil) {
				return
			}
		}
	}
}

// Collect reads up to max items (all of them when max <= 0).
func (p *Pager[T]) Collect(ctx context.Context, max int) ([]T, error) {
	var out []T
	for max <= 0 || len(out) < max {
		item, err := p.Next(ctx)
		if errors.Is(err, Done) {
			return out, nil
		}
		if err != nil {
			return out, err
		}
		out = append(out, item)
	}
	return out, nil
}

// ── the generated pagers' helpers (api_gen.go: <Op>Pager for every cursor- and offset-paged list operation) ────────

// cursorPage is one page of a cursor-paged list: more follows while hasMore says so — or, for a list without hasMore,
// while the page names a next cursor.
func cursorPage[T any](items []T, next string, hasMore *bool) *Page[T] {
	more := next != ""
	if hasMore != nil {
		more = *hasMore && next != ""
	}
	if !more {
		next = ""
	}
	return &Page[T]{Items: items, NextCursor: next, HasMore: more}
}

// offsetStart is the pager cursor of a first skip ("" for 0).
func offsetStart(skip int64) string {
	if skip <= 0 {
		return ""
	}
	return strconv.FormatInt(skip, 10)
}

// offsetSkip reads an offset pager's cursor (the decimal skip; "" = 0).
func offsetSkip(cursor string) (int64, error) {
	if cursor == "" {
		return 0, nil
	}
	n, err := strconv.ParseInt(cursor, 10, 64)
	if err != nil || n < 0 {
		return 0, fmt.Errorf("evvapartner: offset cursor %q is not a skip", cursor)
	}
	return n, nil
}

// offsetPageOf is one page of a skip/take list read at skip: more follows while the items read stay below total (when
// the page carries it), otherwise while a page comes back full (take items; any non-empty page when take is unset).
func offsetPageOf[T any](items []T, skip, take int64, total *int64) *Page[T] {
	next := skip + int64(len(items))
	more := len(items) > 0
	switch {
	case total != nil:
		more = more && next < *total
	case take > 0:
		more = more && int64(len(items)) >= take
	}
	out := &Page[T]{Items: items, HasMore: more}
	if more {
		out.NextCursor = strconv.FormatInt(next, 10)
	}
	return out
}

func stringOf[S ~string](p *S) string {
	if p == nil {
		return ""
	}
	return string(*p)
}

func int64Of[N ~int64 | ~int](p *N) int64 {
	if p == nil {
		return 0
	}
	return int64(*p)
}

func boolOf(p *bool) bool { return p != nil && *p }

func refOf[T any](v T) *T { return &v }
