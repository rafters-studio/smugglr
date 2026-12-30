CREATE TABLE artist (
  id TEXT PRIMARY KEY,
  name TEXT NOT NULL
);
CREATE TABLE album (
  id TEXT PRIMARY KEY,
  artist_id TEXT NOT NULL REFERENCES artist (id) ON DELETE CASCADE,
  title TEXT NOT NULL,
  price REAL NOT NULL,
  cover BLOB,
  barcode INTEGER,
  shelf
);
CREATE TABLE orders (
  id TEXT PRIMARY KEY,
  buyer TEXT NOT NULL,
  total REAL NOT NULL,
  share REAL,
  note TEXT
);
