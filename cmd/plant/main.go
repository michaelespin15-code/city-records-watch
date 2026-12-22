// Command plant makes copies of a saved scan with known edits, deletions,
// additions and a shuffled order, then scores what the recorder found.
//
//	plant -from DIR -out DIR2            write DIR2/scan1, scan2, scan3 and plant.json
//	plant -score DIR2/plant.json -events FILE
package main

import (
	"bufio"
	"encoding/json"
	"flag"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/michaelespin15-code/city-records-watch/internal/capture"
	"github.com/michaelespin15-code/city-records-watch/internal/dataset"
	"github.com/michaelespin15-code/city-records-watch/internal/track"
)

// Plant is one change put into the copy on purpose.
type Plant struct {
	Dataset string `json:"dataset"`
	Key     string `json:"key"`
	Column  string `json:"field"`
	What    string `json:"what"` // edit, formatting, delete, add
}

func main() {
	from := flag.String("from", "", "saved copy to start from")
	out := flag.String("out", "", "folder for the planted copies")
	score := flag.String("score", "", "plant.json to score against")
	events := flag.String("events", "", "event lines written by recorder -dump")
	each := flag.Int("each", 200, "plants of each sort per dataset")
	limit := flag.Int("limit", 40000, "records per dataset to start from, 0 for all")
	flag.Parse()
	var err error
	if *score != "" {
		err = runScore(*score, *events)
	} else {
		err = runMake(*from, *out, *each, *limit)
	}
	if err != nil {
		slog.Error("plant failed", "error", err)
		os.Exit(1)
	}
}

func runMake(from, out string, each, limit int) error {
	random := rand.New(rand.NewPCG(1, 2)) // fixed, so a run can be repeated
	var plants []Plant
	for _, d := range dataset.All {
		meta, records, err := capture.Load(from, d)
		if err != nil {
			return err
		}
		if limit > 0 && len(records) > limit {
			records = records[:limit]
		}
		meta.RowsRead = rowCount(records)
		meta.ReportedBefore, meta.ReportedAfter = meta.RowsRead, meta.RowsRead
		if err := capture.Save(filepath.Join(out, "scan1"), meta, records); err != nil {
			return err
		}
		records, made := change(d, records, each, random)
		plants = append(plants, made...)
		start, err := time.Parse(time.RFC3339, meta.Started)
		if err != nil {
			return err
		}
		for day, dir := range []string{"scan2", "scan3"} {
			next := meta
			next.Started = start.Add(time.Duration(day+1) * 24 * time.Hour).Format(time.RFC3339)
			next.Finished = next.Started
			next.RowsRead = rowCount(records)
			next.ReportedBefore, next.ReportedAfter = next.RowsRead, next.RowsRead
			shuffled := slices.Clone(records)
			random.Shuffle(len(shuffled), func(i, j int) { shuffled[i], shuffled[j] = shuffled[j], shuffled[i] })
			if err := capture.Save(filepath.Join(out, dir), next, shuffled); err != nil {
				return err
			}
		}
	}
	body, err := json.Marshal(plants)
	if err != nil {
		return err
	}
	slog.Info("planted", "changes", len(plants))
	return os.WriteFile(filepath.Join(out, "plant.json"), body, 0o644)
}

func rowCount(records []capture.Record) int {
	n := 0
	for _, r := range records {
		n += len(r.Rows)
	}
	return n
}

// change edits, deletes and adds records that have a single row, so each plant
// has one right answer.
func change(d dataset.Dataset, records []capture.Record, each int, random *rand.Rand) ([]capture.Record, []Plant) {
	var single []int
	for i, r := range records {
		if len(r.Rows) == 1 {
			single = append(single, i)
		}
	}
	random.Shuffle(len(single), func(i, j int) { single[i], single[j] = single[j], single[i] })
	var plants []Plant
	gone := map[int]bool{}
	take := func() int { i := single[0]; single = single[1:]; return i }
	for range each {
		for _, what := range []string{"edit", "formatting"} {
			i := take()
			row, column := copyRow(records[i].Rows[0]), pick(d, records[i].Rows[0], random)
			if what == "edit" {
				row[column] += " planted"
			} else {
				row[column] = "  " + row[column] + " "
			}
			records[i].Rows = []capture.Row{row}
			plants = append(plants, Plant{d.Name, records[i].Key, column, what})
		}
		i := take()
		gone[i] = true
		plants = append(plants, Plant{d.Name, records[i].Key, "", "delete"})
	}
	var added []capture.Record
	for n := range each {
		row := copyRow(records[single[n]].Rows[0])
		row[d.Key[0]] = fmt.Sprintf("planted-%d", n)
		key := capture.Key(d, row)
		added = append(added, capture.Record{Key: key, Rows: []capture.Row{row}})
		plants = append(plants, Plant{d.Name, key, "", "add"})
	}
	kept := added
	for i, r := range records {
		if !gone[i] {
			kept = append(kept, r)
		}
	}
	return kept, plants
}

func copyRow(row capture.Row) capture.Row {
	out := capture.Row{}
	for k, v := range row {
		out[k] = v
	}
	return out
}

// pick chooses a filled column that is neither part of the key nor a digest.
func pick(d dataset.Dataset, row capture.Row, random *rand.Rand) string {
	var names []string
	for _, c := range d.Columns {
		if row[c] != "" && !slices.Contains(d.Key, c) {
			names = append(names, c)
		}
	}
	return names[random.IntN(len(names))]
}

type Score struct {
	Planted     map[string]int `json:"planted"`
	Found       map[string]int `json:"found"`
	Missed      int            `json:"missed"`
	FalseAlarms int            `json:"false_alarms"`
}

func runScore(plantPath, eventPath string) error {
	body, err := os.ReadFile(plantPath)
	if err != nil {
		return err
	}
	var plants []Plant
	if err := json.Unmarshal(body, &plants); err != nil {
		return err
	}
	wanted := map[string]Plant{}
	for _, p := range plants {
		wanted[p.Dataset+"\x00"+p.Key+"\x00"+p.Column] = p
	}
	f, err := os.Open(eventPath)
	if err != nil {
		return err
	}
	defer f.Close()
	out := Score{Planted: map[string]int{}, Found: map[string]int{}}
	for _, p := range plants {
		out.Planted[p.What]++
	}
	lines := bufio.NewScanner(f)
	lines.Buffer(make([]byte, 1<<16), 1<<20)
	for lines.Scan() {
		var e track.Event
		if err := json.Unmarshal(lines.Bytes(), &e); err != nil {
			return err
		}
		id := e.Dataset + "\x00" + e.Key + "\x00" + e.Column
		p, ok := wanted[id]
		if !ok || !matches(p.What, e.Kind) {
			out.FalseAlarms++
			continue
		}
		out.Found[p.What]++
		delete(wanted, id)
	}
	out.Missed = len(wanted)
	report, err := json.MarshalIndent(out, "", " ")
	if err != nil {
		return err
	}
	fmt.Println(string(report))
	return lines.Err()
}

func matches(what, kind string) bool {
	switch what {
	case "delete":
		return kind == track.Missing
	case "add":
		return kind == track.Added
	case "formatting":
		return kind == track.FormattingOnly
	}
	return kind != track.FormattingOnly && kind != track.Missing && kind != track.Added
}
