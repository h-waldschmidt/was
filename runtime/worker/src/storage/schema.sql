PRAGMA user_version=1;
CREATE TABLE metadata (
    singleton INTEGER PRIMARY KEY CHECK(singleton=1),
    node TEXT NOT NULL, identity TEXT NOT NULL,
    seed TEXT NOT NULL, ready INTEGER NOT NULL CHECK(ready IN (0,1))
) STRICT;
CREATE TABLE modules (
    digest TEXT PRIMARY KEY CHECK(length(digest)=64),
    bytes BLOB NOT NULL CHECK(length(bytes) BETWEEN 1 AND 16777216)
) STRICT;
CREATE TABLE revisions (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    id TEXT NOT NULL UNIQUE,
    name TEXT NOT NULL, created_ms INTEGER NOT NULL,
    digest TEXT NOT NULL REFERENCES modules(digest),
    spec TEXT NOT NULL,
    UNIQUE(name,id)
) STRICT;
CREATE INDEX revision_history ON revisions(name,seq DESC);
CREATE INDEX revision_modules ON revisions(digest);
CREATE TABLE active (
    name TEXT PRIMARY KEY, id TEXT NOT NULL,
    FOREIGN KEY(name,id) REFERENCES revisions(name,id)
) STRICT;
CREATE TABLE jobs (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    id TEXT NOT NULL UNIQUE,
    owner TEXT NOT NULL,
    record TEXT NOT NULL,
    expires_ms INTEGER
) STRICT;
CREATE INDEX job_expiry ON jobs(expires_ms);
