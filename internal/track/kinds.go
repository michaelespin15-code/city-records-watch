package track

import (
	"strconv"
	"strings"
	"time"

	"github.com/michaelespin15-code/city-records-watch/internal/capture"
	"github.com/michaelespin15-code/city-records-watch/internal/dataset"
)

// Kinds, in the order the rules are tried. A change gets the first that fits.
const (
	FormattingOnly = "formatting only"
	Reopened       = "reopened"
	DateMoved      = "date moved"
	Routine        = "routine progress"
	OldCorrection  = "correction to an old record"
	Unknown        = "unknown"

	Added       = "added"
	Missing     = "missing"
	Reappeared  = "reappeared"
	GroupChange = "rows under a shared key changed"
)

// A record is old when what it describes happened this long before the scan.
const oldAfter = 365 * 24 * time.Hour

func classify(d dataset.Dataset, before capture.Row, column, was, is string, seen time.Time) string {
	if normalize(was) == normalize(is) {
		return FormattingOnly
	}
	status := state(d, before[d.StatusColumn])
	if column == d.StatusColumn && status == "closed" && state(d, is) == "open" {
		return Reopened
	}
	if contains(d.DateColumns, column) && was != "" && is != "" {
		return DateMoved
	}
	if contains(d.ProgressColumns, column) && progresses(d, status, column, was, is) {
		return Routine
	}
	if was != "" && (status == "closed" || old(before[d.EventDate], seen)) {
		return OldCorrection
	}
	return Unknown
}

// progresses is true when an empty field gets its first value on a record that
// is not closed, or an open record moves on.
func progresses(d dataset.Dataset, status, column, was, is string) bool {
	if status == "closed" {
		return false
	}
	if was == "" {
		return true
	}
	if column == d.StatusColumn {
		return state(d, is) == "closed"
	}
	return status == "open"
}

func state(d dataset.Dataset, wording string) string {
	lower := strings.ToLower(wording)
	for _, w := range d.ClosedWords {
		if strings.Contains(lower, w) {
			return "closed"
		}
	}
	for _, w := range d.OpenWords {
		if strings.Contains(lower, w) {
			return "open"
		}
	}
	return ""
}

var dateLayouts = []string{"2006-01-02T15:04:05.000", "2006-01-02T15:04:05", "2006-01-02", "20060102", "01/02/2006"}

func parseDate(s string) (time.Time, bool) {
	for _, layout := range dateLayouts {
		if t, err := time.Parse(layout, s); err == nil {
			return t, true
		}
	}
	return time.Time{}, false
}

func old(eventDate string, seen time.Time) bool {
	t, ok := parseDate(eventDate)
	return ok && seen.Sub(t) > oldAfter
}

// normalize removes differences of spacing, letter case, date layout and
// trailing decimal zeros. Leading zeros are kept: they can be part of an id.
func normalize(s string) string {
	s = strings.ToUpper(strings.Join(strings.Fields(s), " "))
	if t, ok := parseDate(s); ok {
		return t.Format(time.RFC3339)
	}
	if strings.Contains(s, ".") {
		if _, err := strconv.ParseFloat(s, 64); err == nil {
			return strings.TrimRight(strings.TrimRight(s, "0"), ".")
		}
	}
	return s
}

func contains(list []string, s string) bool {
	for _, item := range list {
		if item == s {
			return true
		}
	}
	return false
}
