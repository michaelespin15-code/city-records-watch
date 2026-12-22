package capture

import (
	"compress/gzip"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"

	"github.com/michaelespin15-code/city-records-watch/internal/dataset"
)

func paths(dir, name string) (rows, meta string) {
	return filepath.Join(dir, name+".ndjson.gz"), filepath.Join(dir, name+".meta.json")
}

// Load reads a saved copy. A copy holding fewer rows than it claims is refused.
func Load(dir string, d dataset.Dataset) (Meta, []Record, error) {
	rowsPath, metaPath := paths(dir, d.Name)
	var meta Meta
	body, err := os.ReadFile(metaPath)
	if err != nil {
		return meta, nil, err
	}
	if err := json.Unmarshal(body, &meta); err != nil {
		return meta, nil, err
	}
	group := NewGrouper(d)
	if err := ReadFile(rowsPath, group.Add); err != nil {
		return meta, nil, err
	}
	if group.Rows != meta.RowsRead {
		return meta, nil, fmt.Errorf("%s holds %d rows, its meta says %d", rowsPath, group.Rows, meta.RowsRead)
	}
	return meta, group.Records(), nil
}

// Save writes a copy that Load can read. Rows lose their :id and keep the
// newest :updated_at of their group.
func Save(dir string, meta Meta, records []Record) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	rowsPath, metaPath := paths(dir, meta.Dataset)
	f, err := os.Create(rowsPath)
	if err != nil {
		return err
	}
	defer f.Close()
	zw := gzip.NewWriter(f)
	enc := json.NewEncoder(zw)
	for _, rec := range records {
		for _, row := range rec.Rows {
			out := map[string]string{":updated_at": rec.Updated}
			for k, v := range row {
				out[k] = v
			}
			if err := enc.Encode(out); err != nil {
				return err
			}
		}
	}
	if err := zw.Close(); err != nil {
		return err
	}
	body, err := json.MarshalIndent(meta, "", " ")
	if err != nil {
		return err
	}
	return os.WriteFile(metaPath, body, 0o644)
}
