-- Earlier journals cannot disprove a previous commit. Fail closed if its offset disappears.
ALTER TABLE positions ADD COLUMN broker_ack_seen INTEGER NOT NULL DEFAULT 1
  CHECK(broker_ack_seen IN (0,1));
PRAGMA user_version=3;
