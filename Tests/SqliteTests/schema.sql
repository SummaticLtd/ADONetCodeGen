CREATE TABLE child (
    id INTEGER PRIMARY KEY,
    name TEXT NOT NULL
) STRICT;

CREATE TABLE event (
    id INTEGER PRIMARY KEY,
    child INTEGER NOT NULL REFERENCES child(id),
    time INTEGER NOT NULL,
    item TEXT NOT NULL,
    score REAL,
    payload BLOB,
    -- A keyword in both languages
    "end" INTEGER,
    minute INTEGER NOT NULL GENERATED ALWAYS AS (time / 60)
) STRICT;

CREATE TABLE setting (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
) STRICT, WITHOUT ROWID;
