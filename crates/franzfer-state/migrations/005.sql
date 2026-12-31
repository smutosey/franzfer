-- Data and replay topics have independent ordering. Preserve the inbox and
-- receipt identities when a verified original follows a targeted delivery.
CREATE TABLE verified_original(
    inbox_id INTEGER PRIMARY KEY REFERENCES inbox(id) ON DELETE CASCADE,
    publication BLOB NOT NULL UNIQUE CHECK(length(publication)=16)
) STRICT;
PRAGMA user_version=5;
