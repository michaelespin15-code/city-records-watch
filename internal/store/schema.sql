CREATE TABLE IF NOT EXISTS records (
	dataset   text NOT NULL,
	key       text NOT NULL,
	rows      jsonb NOT NULL,
	last_scan text NOT NULL,
	missed    int NOT NULL DEFAULT 0,
	PRIMARY KEY (dataset, key)
);
CREATE TABLE IF NOT EXISTS events (
	id      bigserial PRIMARY KEY,
	dataset text NOT NULL,
	key     text NOT NULL,
	scan    text NOT NULL,
	field   text NOT NULL,
	old     text NOT NULL,
	new     text NOT NULL,
	kind    text NOT NULL,
	seen_at text NOT NULL,
	-- a replayed message cannot create a second event
	UNIQUE (dataset, key, scan, field, kind)
);
-- without these a filtered page walks the whole log looking for its rows
CREATE INDEX IF NOT EXISTS events_by_kind ON events (kind, id);
CREATE INDEX IF NOT EXISTS events_by_dataset ON events (dataset, id);
CREATE TABLE IF NOT EXISTS scans (
	dataset         text NOT NULL,
	scan            text NOT NULL,
	meta            jsonb NOT NULL,
	done            boolean NOT NULL DEFAULT false,
	complete        boolean NOT NULL DEFAULT false,
	seen            int NOT NULL DEFAULT 0,
	touched         int NOT NULL DEFAULT 0,
	changed         int NOT NULL DEFAULT 0,
	touched_changed int NOT NULL DEFAULT 0,
	added           int NOT NULL DEFAULT 0,
	missed_once     int NOT NULL DEFAULT 0,
	PRIMARY KEY (dataset, scan)
);
CREATE TABLE IF NOT EXISTS seals (
	day    text PRIMARY KEY,
	events int NOT NULL,
	hash   text NOT NULL
);
