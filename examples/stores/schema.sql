-- The tables at the endpoint. hono-tab's Worker keeps every table with an
-- `owner` column in step, each person's rows only. A table a store is bound
-- to has a primary key of one column.
CREATE TABLE IF NOT EXISTS todos (id TEXT PRIMARY KEY, owner TEXT NOT NULL, title TEXT NOT NULL, done INTEGER);
CREATE TABLE IF NOT EXISTS notes (id TEXT PRIMARY KEY, owner TEXT NOT NULL, body TEXT);
CREATE TABLE IF NOT EXISTS sessions (token TEXT PRIMARY KEY, person TEXT NOT NULL);
