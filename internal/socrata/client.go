// Package socrata reads NYC Open Data politely: one request a second, with
// timeouts, backoff and jitter.
package socrata

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/michaelespin15-code/city-records-watch/internal/capture"
	"github.com/michaelespin15-code/city-records-watch/internal/dataset"
)

const userAgent = "city-records client"

type Client struct {
	Base     string
	HTTP     *http.Client
	Interval time.Duration
	Retries  int
	PageSize int
	Backoff  time.Duration
	last     time.Time
}

func New() *Client {
	return &Client{
		Base: "https://data.cityofnewyork.us", HTTP: &http.Client{Timeout: 2 * time.Minute},
		Interval: time.Second, Retries: 6, PageSize: 50000, Backoff: time.Second,
	}
}

func (c *Client) wait(ctx context.Context, d time.Duration) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(d):
		return nil
	}
}

type permanent struct{ error }

func (c *Client) get(ctx context.Context, path string, params url.Values, into any) error {
	var err error
	for attempt := range c.Retries {
		if attempt > 0 {
			pause := c.Backoff << (attempt - 1)
			pause += time.Duration(rand.Int64N(int64(pause) + 1))
			if e := c.wait(ctx, pause); e != nil {
				return e
			}
		}
		if e := c.wait(ctx, time.Until(c.last.Add(c.Interval))); e != nil {
			return e
		}
		c.last = time.Now()
		err = c.once(ctx, c.Base+path+"?"+params.Encode(), into)
		var stop permanent
		if err == nil || errors.As(err, &stop) || ctx.Err() != nil {
			return err
		}
	}
	return fmt.Errorf("gave up after %d tries: %w", c.Retries, err)
}

func (c *Client) once(ctx context.Context, address string, into any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, address, nil)
	if err != nil {
		return permanent{err}
	}
	req.Header.Set("User-Agent", userAgent)
	res, err := c.HTTP.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		err = fmt.Errorf("status %d from %s", res.StatusCode, req.URL.Path)
		// A refusal or a bad query will not get better by asking again.
		if res.StatusCode < 500 && res.StatusCode != http.StatusTooManyRequests {
			return permanent{err}
		}
		return err
	}
	return json.NewDecoder(res.Body).Decode(into)
}

func (c *Client) Count(ctx context.Context, d dataset.Dataset) (int, error) {
	params := url.Values{"$select": {"count(*)"}}
	if d.Where != "" {
		params.Set("$where", d.Where)
	}
	var out []map[string]string
	if err := c.get(ctx, "/resource/"+d.ID+".json", params, &out); err != nil {
		return 0, err
	}
	if len(out) != 1 {
		return 0, fmt.Errorf("count of %s returned %d rows", d.Name, len(out))
	}
	return strconv.Atoi(out[0]["count"])
}

// Version is when the portal last wrote the dataset's rows, in unix seconds.
func (c *Client) Version(ctx context.Context, d dataset.Dataset) (int64, error) {
	var view struct {
		RowsUpdatedAt int64 `json:"rowsUpdatedAt"`
	}
	err := c.get(ctx, "/api/views/"+d.ID+".json", url.Values{}, &view)
	return view.RowsUpdatedAt, err
}

// Pages walks a dataset by keyset on :id. A non empty since limits it to rows
// the city marked as updated after that time.
func (c *Client) Pages(ctx context.Context, d dataset.Dataset, since string, each func(map[string]any) error) error {
	columns := append([]string{":id", ":updated_at"}, d.Columns...)
	columns = append(columns, d.Digested...)
	last := ""
	for {
		var where []string
		if d.Where != "" {
			where = append(where, d.Where)
		}
		if since != "" {
			where = append(where, ":updated_at > "+quote(since))
		}
		if last != "" {
			where = append(where, ":id > "+quote(last))
		}
		params := url.Values{
			"$select": {strings.Join(columns, ",")},
			"$order":  {":id"},
			"$limit":  {strconv.Itoa(c.PageSize)},
		}
		if len(where) > 0 {
			params.Set("$where", strings.Join(where, " AND "))
		}
		var page []map[string]any
		if err := c.get(ctx, "/resource/"+d.ID+".json", params, &page); err != nil {
			return err
		}
		for _, row := range page {
			if err := each(row); err != nil {
				return err
			}
		}
		if len(page) < c.PageSize {
			return nil
		}
		next, _ := page[len(page)-1][":id"].(string)
		if next <= "" || next == last {
			return fmt.Errorf("%s: paging did not advance past %q", d.Name, last)
		}
		last = next
	}
}

func quote(s string) string { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }

// Scan reads one whole slice (or the updated part of it) and groups it.
func (c *Client) Scan(ctx context.Context, d dataset.Dataset, since string) (capture.Meta, []capture.Record, error) {
	meta := capture.Meta{Dataset: d.Name, ID: d.ID, Where: d.Where, Mode: "full", Started: now()}
	if since != "" {
		meta.Mode = "incremental"
	}
	var err error
	if meta.VersionBefore, err = c.Version(ctx, d); err != nil {
		return meta, nil, err
	}
	if meta.ReportedBefore, err = c.Count(ctx, d); err != nil {
		return meta, nil, err
	}
	group := capture.NewGrouper(d)
	if err := c.Pages(ctx, d, since, group.Add); err != nil {
		return meta, nil, err
	}
	if meta.ReportedAfter, err = c.Count(ctx, d); err != nil {
		return meta, nil, err
	}
	if meta.VersionAfter, err = c.Version(ctx, d); err != nil {
		return meta, nil, err
	}
	meta.RowsRead, meta.Finished = group.Rows, now()
	return meta, group.Records(), nil
}

func now() string { return time.Now().UTC().Format(time.RFC3339) }
