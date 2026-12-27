-- Names became required, which SQLite can't change in place
CREATE TABLE new_child (id INTEGER PRIMARY KEY, name TEXT NOT NULL) STRICT;
INSERT INTO new_child SELECT id, coalesce(name, '') FROM child;
DROP TABLE child;
ALTER TABLE new_child RENAME TO child;
