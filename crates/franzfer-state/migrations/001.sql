-- Unsigned 64-bit counters use fixed-width big-endian blobs for lexical order.
CREATE TABLE storage(singleton INTEGER PRIMARY KEY CHECK(singleton=1), id TEXT NOT NULL) STRICT;
CREATE TABLE routes(route TEXT NOT NULL, revision BLOB NOT NULL, digest BLOB NOT NULL,
    PRIMARY KEY(route,revision)) STRICT;
CREATE TABLE transfers(
    id BLOB PRIMARY KEY, route TEXT NOT NULL, revision BLOB NOT NULL, sender TEXT NOT NULL,
    source TEXT NOT NULL, spool TEXT NOT NULL UNIQUE,
    digest BLOB, size BLOB, stage TEXT NOT NULL
) STRICT;
CREATE UNIQUE INDEX one_claim ON transfers(route,sender,source) WHERE stage='CLAIM_INTENT';
CREATE TABLE publications(
    id BLOB PRIMARY KEY, transfer BLOB NOT NULL REFERENCES transfers(id),
    target TEXT NOT NULL DEFAULT '', plan BLOB NOT NULL, confirmed INTEGER NOT NULL DEFAULT 0,
    UNIQUE(transfer,target)
) STRICT;
CREATE TABLE uploads(publication BLOB PRIMARY KEY REFERENCES publications(id), object_key TEXT NOT NULL,
    upload_id TEXT, version_id TEXT, status TEXT NOT NULL) STRICT;
CREATE TABLE upload_parts(publication BLOB NOT NULL REFERENCES uploads(publication),
    part_no INTEGER NOT NULL, etag TEXT NOT NULL, size BLOB NOT NULL, PRIMARY KEY(publication,part_no)) STRICT;
CREATE TABLE assemblies(stream TEXT NOT NULL, publication BLOB NOT NULL, generation BLOB NOT NULL,
    start_offset INTEGER NOT NULL, manifest BLOB NOT NULL, path TEXT NOT NULL, coverage BLOB NOT NULL,
    PRIMARY KEY(stream,publication,generation)) STRICT;
CREATE TABLE inbox(
    id INTEGER PRIMARY KEY, route TEXT NOT NULL, sender TEXT NOT NULL, transfer BLOB NOT NULL,
    recipient TEXT NOT NULL, publication BLOB NOT NULL, revision BLOB NOT NULL,
    name TEXT NOT NULL, size BLOB NOT NULL, digest BLOB NOT NULL, business_id TEXT,
    path TEXT NOT NULL, stage TEXT NOT NULL, output TEXT, seq BLOB NOT NULL,
    UNIQUE(route,sender,transfer,recipient), UNIQUE(publication,recipient)
) STRICT;
CREATE INDEX pending_output ON inbox(stage,id);
CREATE TABLE positions(
    cluster TEXT NOT NULL, consumer_group TEXT NOT NULL, topic TEXT NOT NULL, partition INTEGER NOT NULL,
    generation BLOB NOT NULL, next_safe INTEGER NOT NULL, committed INTEGER NOT NULL,
    PRIMARY KEY(cluster,consumer_group,topic,partition),
    CHECK(partition>=0 AND committed>=0 AND committed<=next_safe)
) STRICT;
CREATE TABLE outbox(
    event BLOB PRIMARY KEY, inbox_id INTEGER REFERENCES inbox(id), publication BLOB NOT NULL,
    stage TEXT NOT NULL, seq BLOB NOT NULL, observed BLOB NOT NULL, ack INTEGER NOT NULL DEFAULT 0,
    UNIQUE(inbox_id,seq)
) STRICT;
CREATE INDEX pending_events ON outbox(ack);
CREATE TABLE receipts(event BLOB PRIMARY KEY, delivery BLOB NOT NULL, seq BLOB NOT NULL, payload BLOB NOT NULL,
    UNIQUE(delivery,seq)) STRICT;
CREATE TABLE incidents(id INTEGER PRIMARY KEY, context BLOB NOT NULL, reason TEXT NOT NULL, observed BLOB NOT NULL) STRICT;
CREATE TABLE audit(id INTEGER PRIMARY KEY, subject BLOB NOT NULL, operation TEXT NOT NULL, result TEXT NOT NULL,
    actor TEXT NOT NULL, observed BLOB NOT NULL) STRICT;
PRAGMA user_version=1;
