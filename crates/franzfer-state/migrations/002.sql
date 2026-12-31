CREATE TABLE replays(
    id BLOB PRIMARY KEY, transfer BLOB NOT NULL REFERENCES transfers(id),
    recipient TEXT NOT NULL, created INTEGER NOT NULL DEFAULT (unixepoch())
) STRICT;
CREATE TABLE received_events(
    event BLOB PRIMARY KEY, publication BLOB NOT NULL, transfer BLOB NOT NULL REFERENCES transfers(id),
    recipient TEXT NOT NULL, minor INTEGER NOT NULL, created BLOB NOT NULL, observed BLOB NOT NULL,
    seq BLOB NOT NULL, stage INTEGER NOT NULL, reason INTEGER NOT NULL,
    UNIQUE(transfer,recipient,seq)
) STRICT;
CREATE VIEW current_receipts AS
SELECT transfer, recipient, max(seq) AS seq FROM received_events GROUP BY transfer,recipient;
PRAGMA user_version=2;
