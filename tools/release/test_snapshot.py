"""Synthetic, disposable state. No Franzfer service or network required."""
from contextlib import ExitStack, closing
from pathlib import Path
import hashlib
import sqlite3
import tempfile
import unittest

from snapshot import check_pending_replay, execute, lock


class Recovery(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        self.agent, self.backup, self.out = [self.root / p for p in ("source", "snapshot", "restore")]
        state = self.agent / "state"
        for name in ("spool", "stage", "inbox"):
            (state / name).mkdir(parents=True)
        (self.agent / "exchange").mkdir()
        for folder in (state, self.agent / "exchange"):
            (folder / ".franzfer.lock").touch()
        (self.agent / "exchange/incoming.bin").write_bytes(b"synthetic")
        (self.agent / "certs").mkdir()
        (self.agent / "certs/excluded.key").write_bytes(b"excluded")
        self.spool = state / "spool/a.bin"
        self.spool.write_bytes(b"abc")
        with closing(sqlite3.connect(state / "journal.sqlite")) as db:
            migrations = Path(__file__).resolve().parents[2] / "crates/franzfer-state/migrations"
            for migration in sorted(migrations.glob("*.sql")):
                db.executescript(migration.read_text(encoding="utf-8"))
            db.execute("INSERT INTO storage VALUES(1, 'synthetic')")
            db.execute("INSERT INTO transfers VALUES(?,?,?,?,?,?,?,?,?)", (
                b"0"*16, "packages", (1).to_bytes(8, "big"), "gateway", "input",
                str(self.spool), hashlib.sha256(b"abc").digest(), (3).to_bytes(8, "big"), "CAPTURED"))
            db.commit()

    def save(self):
        return execute("backup", self.agent, self.backup, "synthetic")

    def test_roundtrip(self):
        checksum = self.save()
        execute("verify", self.backup, None, "synthetic", checksum)
        execute("restore", self.backup, self.out, "synthetic", checksum)
        self.assertEqual((self.out / "state/spool/a.bin").read_bytes(), b"abc")
        self.assertEqual((self.out / "exchange/incoming.bin").read_bytes(), b"synthetic")
        self.assertFalse((self.out / "certs").exists())
        self.assertFalse((self.out / "state/.franzfer.lock").exists())

    def pending_replay(self):
        transfer = b"0"*16
        path = self.spool.with_name(transfer.hex() + ".bin")
        self.spool.rename(path)
        self.spool = path
        journal = self.agent / "state/journal.sqlite"
        with closing(sqlite3.connect(journal)) as db:
            db.execute("UPDATE transfers SET spool=?, stage='PUBLISHED'", (str(path),))
            db.execute("INSERT INTO routes SELECT route, revision, zeroblob(32) FROM transfers")
            db.execute("INSERT INTO publications VALUES(?,?,?,?,1)", (
                b"1"*16, transfer, "", b'{"created":1,"partition":0,"object":false,"chunk":65536}'))
            db.execute("INSERT INTO replays(id,transfer,recipient) VALUES(?,?,'first')",
                       (b"2"*16, transfer))
            db.execute("INSERT INTO audit VALUES(NULL,?,?,'STARTED','operator',zeroblob(8))",
                       (b"3"*16, f"retry/{transfer.hex()}/first/test/ticket"))
            db.execute("INSERT INTO pending_replay VALUES(1,?,?,?)",
                       (b"3"*16, b"2"*16, b'{"created":2,"partition":0,"object":false,"chunk":65536}'))
            db.commit()
        return journal

    def test_pending_replay_roundtrip_and_missing_audit(self):
        self.pending_replay()
        checksum = self.save()
        execute("restore", self.backup, self.out, "synthetic", checksum)
        with closing(sqlite3.connect(self.out / "state/journal.sqlite")) as db:
            self.assertEqual(db.execute("SELECT request,publication FROM pending_replay").fetchone(),
                             (b"3"*16, b"2"*16))
        with closing(sqlite3.connect(self.backup / "state/journal.sqlite")) as db:
            db.execute("DELETE FROM audit")
            db.commit()
        with self.assertRaisesRegex(ValueError, "pending replay"):
            execute("restore", self.backup, self.root / "other", "synthetic", checksum)

    def test_pending_replay_requires_original_geometry_and_unique_audit(self):
        with closing(sqlite3.connect(self.pending_replay())) as db:
            db.execute("UPDATE publications SET plan=?",
                       (b'{"chunk":65536, "object":false, "partition":0, "created":1}',))
            check_pending_replay(db, self.agent)
            db.rollback()
            for mutation in [
                "DELETE FROM publications",
                "UPDATE publications SET confirmed=0",
                "UPDATE publications SET id=(SELECT publication FROM pending_replay)",
                "UPDATE transfers SET spool='/wrong/spool/a.bin'",
                "UPDATE transfers SET stage='CAPTURED'",
                "UPDATE audit SET result='OK'",
                "UPDATE audit SET operation=replace(operation, 'first', 'other')",
                "UPDATE pending_replay SET plan=x'00'",
                "UPDATE publications SET plan=cast(replace(plan,'65536','123') AS BLOB)",
                "UPDATE pending_replay SET plan=cast(replace(plan,'partition\":0','partition\":1') AS BLOB)",
                "UPDATE pending_replay SET plan=cast(replace(plan,'false','true') AS BLOB)",
                "UPDATE pending_replay SET plan=cast(replace(plan,'2,','18446744073709551616,') AS BLOB)",
            ]:
                with self.subTest(mutation=mutation), self.assertRaisesRegex(ValueError, "pending replay"):
                    db.execute(mutation)
                    check_pending_replay(db, self.agent)
                db.rollback()
            # The trigger prevents a new audit entry once the job exists.
            db.execute("INSERT INTO audit SELECT NULL,zeroblob(16),operation,result,actor,observed FROM audit")
            db.execute("UPDATE audit SET subject=(SELECT request FROM pending_replay)")
            with self.assertRaisesRegex(ValueError, "pending replay audit count"):
                check_pending_replay(db, self.agent)

    def retire(self):
        transfer = b"0"*16
        self.spool.unlink()
        self.spool = self.spool.with_name(transfer.hex() + ".bin")
        self.journal = self.agent / "state/journal.sqlite"
        with closing(sqlite3.connect(self.journal)) as db:
            db.execute("UPDATE transfers SET spool=?, stage='PUBLISHED'", (str(self.spool),))
            db.execute("INSERT INTO routes SELECT route, revision, zeroblob(32) FROM transfers")
            db.execute("INSERT INTO publications VALUES(?,?,?,?,1)", (
                b"1"*16, transfer, "", b'{"created":1,"partition":0,"object":false,"chunk":65536}'))
            for idx, recipient in enumerate(("first", "second"), 2):
                db.execute("INSERT INTO positions VALUES('c',?,?,0,?,1,1,1)", (
                    "franzfer.v1.receipts.packages.gateway", "franzfer.v1.receipt.packages."+recipient,
                    (1).to_bytes(8, "big")))
                db.execute("INSERT INTO received_events VALUES(?,?,?,?,0,?,?,?,?,0)", (
                    bytes([idx])*16, b"1"*16, transfer, recipient, bytes(8), bytes(8),
                    (2).to_bytes(8, "big"), idx))
            db.execute("INSERT INTO received_events SELECT zeroblob(16),publication,transfer,recipient,"
                       "minor,created,observed,x'0000000000000001',1,0 FROM received_events "
                       "WHERE recipient='first'")
            for result in ("STARTED", "OK"):
                db.execute("INSERT INTO audit VALUES(NULL,?,'retire/5/expired',?,'op',?)",
                           (transfer, result, (6).to_bytes(8, "big")))
            db.commit()

    def test_retired_kafka_spool_roundtrip(self):
        self.retire()
        checksum = self.save()
        execute("restore", self.backup, self.out, "synthetic", checksum)
        self.assertFalse((self.out / "state/spool" / self.spool.name).exists())
        with closing(sqlite3.connect(self.out / "state/journal.sqlite")) as db:
            self.assertEqual(db.execute("SELECT result FROM audit ORDER BY id").fetchall(),
                             [("STARTED",), ("OK",)])
        with closing(sqlite3.connect(self.backup / "state/journal.sqlite")) as db:
            db.execute("DELETE FROM audit WHERE result='OK'")
            db.commit()
        with self.assertRaisesRegex(ValueError, "retirement audit"):
            execute("restore", self.backup, self.root / "other", "synthetic", checksum)
        self.assertFalse((self.root / "other").exists())

    def test_retirement_rejects_surviving_spool_and_open_intent(self):
        self.retire()
        self.spool.write_bytes(b"abc")
        with self.assertRaisesRegex(ValueError, "surviving retired spool"):
            self.save()
        with closing(sqlite3.connect(self.journal)) as db:
            db.execute("DELETE FROM audit WHERE result='OK'")
            db.commit()
        with self.assertRaisesRegex(ValueError, "retirement audit"):
            self.save()

    def test_retirement_requires_complete_proof(self):
        self.retire()
        original = self.journal.read_bytes()
        for mutation in [
            "PRAGMA user_version=2",
            "UPDATE transfers SET spool='spool/other.bin'",
            "UPDATE transfers SET stage='CAPTURED'",
            "DELETE FROM routes",
            "DELETE FROM publications",
            "UPDATE publications SET confirmed=0",
            "UPDATE publications SET target='first'",
            "UPDATE publications SET plan=CAST(replace(CAST(plan AS TEXT),'false','true') AS BLOB)",
            "INSERT INTO uploads SELECT id,'key',NULL,NULL,'DONE' FROM publications",
            "INSERT INTO replays(id,transfer,recipient) SELECT zeroblob(16),id,'first' FROM transfers",
            "INSERT INTO incidents SELECT NULL,event,'conflict',zeroblob(8) FROM received_events",
            "DELETE FROM audit",
            "DELETE FROM audit WHERE result='STARTED'",
            "DELETE FROM audit WHERE result='OK'",
            "UPDATE audit SET subject=zeroblob(16)",
            "UPDATE audit SET actor=''",
            "UPDATE audit SET actor='other' WHERE result='OK'",
            "UPDATE audit SET id=3 WHERE result='STARTED'",
            "UPDATE audit SET result='UNKNOWN' WHERE result='OK'",
            "UPDATE audit SET operation='retire/4/expired' WHERE result='OK'",
            "UPDATE audit SET operation='retire/0/expired'",
            "UPDATE audit SET operation='retire/1/expired'",
            "UPDATE audit SET operation='retire/7/expired'",
            "UPDATE audit SET operation='retire/5/ '",
            "INSERT INTO audit SELECT NULL,subject,operation,result,actor,observed FROM audit",
            "DELETE FROM positions",
            "DELETE FROM positions WHERE topic LIKE '%.first'",
            "UPDATE positions SET broker_ack_seen=0",
            "UPDATE positions SET committed=0",
            "DELETE FROM received_events WHERE recipient='second'",
            "UPDATE received_events SET recipient='wrong' WHERE recipient='first'",
            "UPDATE received_events SET publication=zeroblob(16)",
            "UPDATE received_events SET reason=1",
            "UPDATE received_events SET stage=1 WHERE recipient='second'",
            "UPDATE received_events SET stage=5",
            "UPDATE received_events SET stage=4 WHERE stage=1",
            "UPDATE received_events SET stage=3 WHERE stage=1",
            "UPDATE received_events SET observed=x'0000000000000005'",
            "UPDATE received_events SET seq=zeroblob(8) WHERE stage=1",
        ]:
            with self.subTest(mutation=mutation):
                self.journal.write_bytes(original)
                with closing(sqlite3.connect(self.journal)) as db:
                    db.execute(mutation)
                    db.commit()
                with self.assertRaisesRegex(ValueError, "retir|receipt|referenced data"):
                    self.save()
                self.assertFalse(self.backup.exists())

    def test_only_delivered_moves_can_retire_source(self):
        state = self.agent / "state"
        with closing(sqlite3.connect(state / "journal.sqlite")) as db:
            db.execute("INSERT INTO inbox VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", (
                1, "packages", "gateway", b"1"*16, "archive", b"2"*16, (1).to_bytes(8, "big"),
                "input.enc", (3).to_bytes(8, "big"), hashlib.sha256(b"abc").digest(), None,
                "", "OUTPUT_INTENT", "output.enc", (1).to_bytes(8, "big")))
            db.commit()
        with self.assertRaisesRegex(ValueError, "referenced data"):
            self.save()
        with closing(sqlite3.connect(state / "journal.sqlite")) as db:
            db.execute("UPDATE inbox SET stage='DELIVERED', path='missing.bin'")
            db.commit()
        with self.assertRaisesRegex(ValueError, "referenced data"):
            self.save()
        with closing(sqlite3.connect(state / "journal.sqlite")) as db:
            db.execute("UPDATE inbox SET path=''")
            db.commit()
        checksum = self.save()
        execute("verify", self.backup, None, "synthetic", checksum)

    def pickup(self, mutation=None):
        state = self.agent / "state"
        with closing(sqlite3.connect(state / "journal.sqlite")) as db:
            db.execute("DELETE FROM outbox")
            db.execute("DELETE FROM audit")
            db.execute("DELETE FROM inbox")
            db.execute("INSERT INTO inbox VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", (
                1, "packages", "gateway", b"1"*16, "archive", b"2"*16, (1).to_bytes(8, "big"),
                "input.enc", (3).to_bytes(8, "big"), hashlib.sha256(b"abc").digest(), None,
                "", "EXTERNAL_PICKUP", str(self.agent/"exchange/input.enc"), (2).to_bytes(8, "big")))
            db.execute("INSERT INTO audit(subject,operation,result,actor,observed) VALUES(?,?,?,?,?)",
                       (b"1"*16, "pickup/"+"A"*64+"/case_1", "OK", "operator", bytes(8)))
            for seq, stage in enumerate(("READY", "UNCERTAIN"), 1):
                db.execute("INSERT INTO outbox VALUES(?,?,?,?,?,?,?)", (
                    bytes([seq])*16, 1, b"2"*16, stage, seq.to_bytes(8, "big"), bytes(8), 2-seq))
            if mutation:
                db.execute(mutation)
            db.commit()

    def test_external_pickup_preserves_audit_and_negative_receipt(self):
        self.pickup()
        checksum = self.save()
        execute("verify", self.backup, None, "synthetic", checksum)
        execute("restore", self.backup, self.out, "synthetic", checksum)
        with closing(sqlite3.connect(self.out/"state/journal.sqlite")) as db:
            self.assertEqual(db.execute("SELECT operation FROM audit").fetchall(),
                             [("pickup/"+"A"*64+"/case_1",)])
            self.assertEqual(db.execute("SELECT stage,ack FROM outbox ORDER BY seq").fetchall(),
                             [("READY", 1), ("UNCERTAIN", 0)])

    def test_verified_original_has_a_distinct_publication(self):
        self.pickup("INSERT INTO verified_original(inbox_id,publication) VALUES(1,zeroblob(16))")
        checksum = self.save()
        execute("restore", self.backup, self.out, "synthetic", checksum)
        journal = self.backup / "state/journal.sqlite"
        original = journal.read_bytes()
        for table in ("inbox", "outbox"):
            with self.subTest(table=table):
                journal.write_bytes(original)
                with closing(sqlite3.connect(journal)) as db:
                    db.execute(f"UPDATE {table} SET publication=zeroblob(16)")
                    db.commit()
                with self.assertRaisesRegex(ValueError, "conflicting verified original"):
                    execute("verify", self.backup, None, "synthetic", checksum)

    def test_external_pickup_rejects_bad_receipt_chain(self):
        for mutation in [
            "DELETE FROM outbox WHERE stage='READY'",
            "DELETE FROM outbox WHERE stage='UNCERTAIN'",
            "UPDATE outbox SET publication=zeroblob(16) WHERE stage='READY'",
            "UPDATE outbox SET publication=zeroblob(16) WHERE stage='UNCERTAIN'",
            "UPDATE outbox SET stage='DELIVERED' WHERE stage='READY'",
            "UPDATE outbox SET seq=x'01' WHERE stage='READY'",
            "UPDATE outbox SET seq=x'0000000000000003' WHERE stage='UNCERTAIN'",
            "UPDATE inbox SET seq=x'0000000000000003'",
            "INSERT INTO outbox SELECT zeroblob(16),1,publication,'DELIVERED',"
            "x'0000000000000003',zeroblob(8),0 FROM inbox",
        ]:
            with self.subTest(mutation=mutation):
                self.pickup(mutation)
                with self.assertRaisesRegex(ValueError, "pickup receipt chain"):
                    self.save()

    def test_external_pickup_requires_unique_case_and_hash(self):
        for mutation in [
            "DELETE FROM audit",
            "UPDATE audit SET actor=''",
            "UPDATE audit SET result='STARTED'",
            "UPDATE audit SET subject=zeroblob(16)",
            "UPDATE audit SET operation=substr(operation,1,71)",
            "UPDATE audit SET operation=lower(operation)",
            "UPDATE audit SET operation=replace(operation, 'case_1', 'Bad')",
            "UPDATE audit SET operation=operation || '/'",
            "UPDATE audit SET operation=operation || hex(zeroblob(32))",
            "INSERT INTO audit SELECT NULL,subject,operation,result,actor,observed FROM audit",
        ]:
            with self.subTest(mutation=mutation):
                self.pickup(mutation)
                with self.assertRaisesRegex(ValueError, "pickup audit"):
                    self.save()

    def test_external_pickup_rejects_surviving_source_reference(self):
        (self.agent/"state/inbox/copy.bin").write_bytes(b"abc")
        for mutation in ["UPDATE inbox SET path='copy.bin'", "UPDATE inbox SET output=NULL",
                         "UPDATE inbox SET output='input.enc'", "UPDATE inbox SET name='other.enc'"]:
            with self.subTest(mutation=mutation):
                self.pickup(mutation)
                with self.assertRaisesRegex(ValueError, "pickup path"):
                    self.save()

    def test_delivered_cannot_hide_uncertainty(self):
        self.pickup("UPDATE inbox SET stage='DELIVERED'")
        with self.assertRaisesRegex(ValueError, "contradicts UNCERTAIN"):
            self.save()

    def test_archive_must_exist_and_match(self):
        state = self.agent / "state"
        transfer = b"1" * 16
        inbox = state / "inbox" / (transfer.hex() + ".bin")
        inbox.write_bytes(b"abc")
        with closing(sqlite3.connect(state / "journal.sqlite")) as db:
            db.execute("INSERT INTO inbox VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", (
                1, "packages", "gateway", transfer, "archive", b"2"*16, (1).to_bytes(8, "big"),
                "input.enc", (3).to_bytes(8, "big"), hashlib.sha256(b"abc").digest(), None,
                str(inbox), "ARCHIVED", "output.enc", (3).to_bytes(8, "big")))
            db.commit()
        archive = state / "archive" / inbox.name
        archive.parent.mkdir()
        with self.assertRaisesRegex(ValueError, "archive"):
            self.save()
        archive.write_bytes(b"bad")
        with self.assertRaisesRegex(ValueError, "archive"):
            self.save()
        archive.write_bytes(b"abc")
        self.save()

    def test_no_overwrite(self):
        checksum = self.save()
        with self.assertRaises(ValueError):
            self.save()
        self.out.mkdir()
        (self.out / "existing").write_bytes(b"untouched")
        with self.assertRaises(ValueError):
            execute("restore", self.backup, self.out, "synthetic", checksum)
        self.assertEqual((self.out / "existing").read_bytes(), b"untouched")

    def test_busy_agent(self):
        with ExitStack() as stack:
            lock(stack, self.agent / "exchange")
            with self.assertRaises(OSError):
                self.save()

    def test_reject_stale_journal(self):
        self.spool.write_bytes(b"def")
        with self.assertRaisesRegex(ValueError, "referenced data"):
            self.save()

    def test_reject_wrong_identity_and_corruption(self):
        checksum = self.save()
        with self.assertRaisesRegex(ValueError, "wrong storage"):
            execute("verify", self.backup, None, "other", checksum)
        with self.assertRaisesRegex(ValueError, "SHA-256"):
            execute("restore", self.backup, self.out, "synthetic", "0"*64)
        (self.backup / "exchange/incoming.bin").write_bytes(b"tampered")
        with self.assertRaisesRegex(ValueError, "inventory"):
            execute("restore", self.backup, self.out, "synthetic", checksum)
        self.assertFalse(self.out.exists())

    def test_no_wal_side_files(self):
        (self.agent / "state/journal.sqlite-wal").touch()
        with self.assertRaisesRegex(ValueError, "side files"):
            self.save()


if __name__ == "__main__":
    unittest.main()
