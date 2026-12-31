-- The single publisher serializes targeted retries. Keep their immutable plan
-- until Kafka confirms completion. Receipt matching still uses replays.
CREATE TABLE pending_replay(
    singleton INTEGER PRIMARY KEY CHECK(singleton=1),
    request BLOB NOT NULL CHECK(length(request)=16),
    publication BLOB NOT NULL REFERENCES replays(id),
    plan BLOB NOT NULL CHECK(length(plan)>0)
) STRICT;
CREATE INDEX audit_subject ON audit(subject,id);
-- The ordinary request API must not close a durable replay without its ACK.
CREATE TRIGGER replay_requires_ack BEFORE INSERT ON audit
WHEN EXISTS (SELECT 1 FROM pending_replay WHERE request=NEW.subject)
BEGIN
    SELECT RAISE(ABORT,'pending replay requires confirmation');
END;
PRAGMA user_version=4;
