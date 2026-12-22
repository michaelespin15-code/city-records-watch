package socrata

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/michaelespin15-code/city-records-watch/internal/dataset"
)

// A stand in for the city with five rows, pages of two and one failed request.
func portal(fail int, status int) (*httptest.Server, *[]string) {
	queries := &[]string{}
	calls := 0
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if calls == fail {
			w.WriteHeader(status)
			return
		}
		q := r.URL.Query()
		switch {
		case strings.HasPrefix(r.URL.Path, "/api/views/"):
			fmt.Fprint(w, `{"rowsUpdatedAt":7}`)
		case q.Get("$select") == "count(*)":
			fmt.Fprint(w, `[{"count":"5"}]`)
		default:
			*queries = append(*queries, q.Get("$where"))
			after := 0
			if _, rest, ok := strings.Cut(q.Get("$where"), ":id > 'row-"); ok {
				fmt.Sscan(strings.TrimSuffix(rest, "'"), &after)
			}
			var rows []string
			for i := after + 1; i <= 5 && len(rows) < 2; i++ {
				rows = append(rows, fmt.Sprintf(`{":id":"row-%d","isn_dob_bis_viol":"%d"}`, i, i))
			}
			fmt.Fprintf(w, "[%s]", strings.Join(rows, ","))
		}
	})), queries
}

func client(s *httptest.Server) *Client {
	c := New()
	c.Base, c.PageSize, c.Interval, c.Backoff = s.URL, 2, 0, 1
	return c
}

func TestScanPagesByKeyAndRetries(t *testing.T) {
	server, queries := portal(3, http.StatusBadGateway)
	defer server.Close()
	d, _ := dataset.ByName("dob-violations")
	meta, records, err := client(server).Scan(context.Background(), d, "")
	if err != nil {
		t.Fatal(err)
	}
	if len(records) != 5 || !meta.Complete() {
		t.Fatalf("records %d meta %+v", len(records), meta)
	}
	if len(*queries) != 3 || !strings.Contains((*queries)[2], "boro='5' AND :id > 'row-4'") {
		t.Fatalf("queries %q", *queries)
	}
}

func TestARefusalIsNotRetried(t *testing.T) {
	server, queries := portal(1, http.StatusForbidden)
	defer server.Close()
	d, _ := dataset.ByName("dob-violations")
	_, _, err := client(server).Scan(context.Background(), d, "")
	if err == nil || len(*queries) != 0 {
		t.Fatalf("err %v after %d page requests", err, len(*queries))
	}
}
