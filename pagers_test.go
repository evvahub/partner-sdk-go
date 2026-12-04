package evvapartner

import (
	"fmt"
	"net/http"
	"sync"
	"testing"
	"time"

	"go.evvahub.com/partner/model"
)

// The generated <Op>Pager of every paged list operation (api_gen.go): cursor lists follow the page's next cursor,
// offset lists move skip by the items read and stop at total (or on a short page).

// pageServer answers GET path with pages[key], key = the request's cursorParam value ("" for none), and records each
// request's query string.
func pageServer(m *mockAPI, path, cursorParam string, pages map[string]map[string]any) func() []string {
	var mu sync.Mutex
	var seen []string
	m.handle("GET", path, func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		seen = append(seen, r.URL.RawQuery)
		mu.Unlock()
		page, ok := pages[r.URL.Query().Get(cursorParam)]
		if !ok {
			writeJSON(w, 400, map[string]any{"code": "VALIDATION_ERROR", "error": "unexpected page " + r.URL.RawQuery})
			return
		}
		writeJSON(w, 200, page)
	})
	return func() []string {
		mu.Lock()
		defer mu.Unlock()
		return append([]string(nil), seen...)
	}
}

func TestGeneratedCursorPagerFollowsTheNextCursor(t *testing.T) {
	m := newMockAPI(t)
	seen := pageServer(m, "/partner/v1/accounts/cr1/fans", "cursor", map[string]map[string]any{
		"":   {"items": []any{map[string]any{"nickname": "f1"}, map[string]any{"nickname": "f2"}}, "nextCursor": "c2"},
		"c2": {"items": []any{map[string]any{"nickname": "f3"}}, "nextCursor": nil},
	})
	c, _ := m.newTestClient(t, nil)
	ctx := ctxTimeout(t, 5*time.Second)
	var got []string
	for fan, err := range c.API.ListFansPager("cr1", &model.ListFansParams{Take: 2}).All(ctx) {
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, *fan.Nickname)
	}
	if fmt.Sprint(got) != "[f1 f2 f3]" {
		t.Fatalf("items = %v", got)
	}
	if q := fmt.Sprint(seen()); q != "[take=2 cursor=c2&take=2]" {
		t.Fatalf("requests = %s", q)
	}
	// A pager resumes from the cursor it is given.
	p := c.API.ListFansPager("cr1", &model.ListFansParams{Cursor: "c2"})
	if p.Cursor() != "c2" {
		t.Fatalf("Cursor() = %q", p.Cursor())
	}
	if items, err := p.Collect(ctx, 0); err != nil || len(items) != 1 || *items[0].Nickname != "f3" {
		t.Fatalf("resumed = %v, %v", items, err)
	}
}

func TestGeneratedPagerOfAUnionResponseReadsItsPageVariant(t *testing.T) {
	m := newMockAPI(t)
	pageServer(m, "/partner/v1/accounts/cr1/conversations", "cursor", map[string]map[string]any{
		"":   {"items": []any{map[string]any{"id": "cv1"}}, "nextCursor": "n2"},
		"n2": {"items": []any{map[string]any{"id": "cv2"}}, "nextCursor": nil},
	})
	c, _ := m.newTestClient(t, nil)
	rows, err := c.API.ListConversationsPager("cr1", nil).Collect(ctxTimeout(t, 5*time.Second), 0)
	if err != nil || len(rows) != 2 || rows[0].ID != "cv1" || rows[1].ID != "cv2" {
		t.Fatalf("rows = %+v, %v", rows, err)
	}
}

func TestGeneratedOffsetPagerMovesSkipAndStopsAtTotal(t *testing.T) {
	m := newMockAPI(t)
	order := func(id string) map[string]any { return map[string]any{"id": id} }
	seen := pageServer(m, "/partner/v1/accounts/cr1/orders", "skip", map[string]map[string]any{
		"":  {"orders": []any{order("o1"), order("o2")}, "total": 3, "skip": 0, "take": 2},
		"2": {"orders": []any{order("o3")}, "total": 3, "skip": 2, "take": 2},
	})
	c, _ := m.newTestClient(t, nil)
	p := c.API.ListCreatorOrdersPager("cr1", &model.ListCreatorOrdersParams{Take: 2})
	orders, err := p.Collect(ctxTimeout(t, 5*time.Second), 0)
	if err != nil || len(orders) != 3 {
		t.Fatalf("orders = %+v, %v", orders, err)
	}
	if q := fmt.Sprint(seen()); q != "[take=2 skip=2&take=2]" {
		t.Fatalf("requests = %s", q)
	}
}

func TestOffsetAndCursorPagesEndWhereTheyShould(t *testing.T) {
	total := int64(3)
	for _, tc := range []struct {
		name string
		page *Page[int]
		more bool
		next string
	}{
		{"below total", offsetPageOf([]int{1, 2}, 0, 2, &total), true, "2"},
		{"at total", offsetPageOf([]int{3}, 2, 2, &total), false, ""},
		{"no total, full page", offsetPageOf([]int{1, 2}, 0, 2, nil), true, "2"},
		{"no total, short page", offsetPageOf([]int{3}, 2, 2, nil), false, ""},
		{"empty page", offsetPageOf([]int{}, 4, 0, nil), false, ""},
		{"cursor without hasMore", cursorPage([]int{1}, "c2", nil), true, "c2"},
		{"cursor, hasMore false", cursorPage([]int{1}, "c2", refOf(false)), false, ""},
		{"cursor, null next", cursorPage([]int{1}, "", refOf(true)), false, ""},
	} {
		if tc.page.HasMore != tc.more || tc.page.NextCursor != tc.next {
			t.Errorf("%s: HasMore %v NextCursor %q, want %v %q", tc.name, tc.page.HasMore, tc.page.NextCursor, tc.more, tc.next)
		}
	}
	if _, err := offsetSkip("-1"); err == nil {
		t.Error("a negative skip cursor was accepted")
	}
}
