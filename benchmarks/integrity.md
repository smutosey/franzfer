# Integrity check of the original kafka-client

JVM source references use file names and line numbers from the [separate client archive](../docs/legacy-analysis.md).

The study is limited to synthetic traffic from a single test environment. It does not confirm the presence of incidents in previously operational systems. Disk file measurements were taken; there is no evidence of business operation execution.

## 1000 files of 1 MiB

[Startup report](evidence/many-A.json) shows 1000 final SHA-256 matches in 119.909 seconds. The strict final result is negative. In [in the journal of the external observer](evidence/many-A-events.jsonl) there were 558 reads with incorrect length, related to 136 different names. All such sizes are less than 1,048,576 bytes. Then these 136 files were read correctly. Another 10 duplicate events indicate changes in observed features of a previously checked file or its reoccurrence. They do not prove the re-creation of the file or its re-processing.

Check from the project root in PowerShell

```powershell
$events = Get-Content benchmarks/evidence/many-A-events.jsonl | ForEach-Object { $_ | ConvertFrom-Json }
$events | Group-Object kind | Select-Object Name,Count
$short = $events | Where-Object { $_.kind -eq 'corrupt' -and $_.size -lt 1048576 }
($short | Group-Object name).Count
```

[The observer](../tests/acceptance/observer.py) periodically polls the directory. It may skip a short interval of incomplete visibility. These 136 names constitute 136 / 1000 = 13.6% of a specific series.

## Three files of 1 GiB

[Final A](evidence/large-A.json) — verified 2 out of 3 files, 2 × 1 073 741 824 = 2 147 483 648 bytes. After 1200 seconds, the correct copy of the third file did not appear. [Manifest](evidence/large-A-manifest.jsonl) and [observer events](evidence/large-A-events.jsonl) allow comparison of expected and observed hashes. The timeout time cannot be considered delivery time. Incomplete versions were observed for the other two files.

In the legacya-f4a296f95dac experiment for synthetic-000000.enc, the sender-saved file, Kafka payload after Base64 decoding, the output file, and the subscriber archive were compared. [Hash report with offsets](evidence/legacy-integrity.json) contains the results. The files.order field defines the order of the sha256 and zeros arrays.

| Source | SHA-256 |
|---|---|
| Original in sender's archive and Kafka message parts sequence | `6335dc7596fd80d4eac2809a8b3d3a8d97879232c8f111017e771111a583f24f` |
| Receiver archive and issued file | `6a7acb2898961a387c9458cfded80d3dab4889b76142f1d10a998da0954ff67c` |

During verification of [audit script](runner/legacy_audit.py), all 4834 messages from the test partition were read. The group offset before and after verification is 4834. For the problematic file, 1611 unique parts were found without gaps or duplicates, in the correct order. Their combined SHA-256 hash matches the sender's hash. This localizes the discrepancy on the path from broker reading to receiver storage. In [copies received by the receiver](runner/legacy_files.py), all bytes of 58 consecutive parts are replaced with zeros. Kafka offsets from 3345 to 3402 inclusive yield 3402 − 3345 + 1 = 58 records. In the file, this corresponds to the range [81316782, 119975580), i.e., 58 × 666531 = 38658798 bytes. The file size remains 1073741824 bytes.

Receiver JVM code (`FileReceivingServiceImpl.kt#L47`) considers the file complete based on length match, then copies it under the final name (`FileReceivingServiceImpl.kt#L123`). Record segments by offsets (`FileServiceImpl.kt#L74`) allows obtaining the required length even with a skip in the middle. This explains the possibility of skipping damage during verification. The exact event causing the absence of 58 parts in the saved copy could not be determined. On this test environment, [JVM logging was disabled](runner/legacy.py).

As long as the topic and named volume data are preserved, you can verify the result on the existing test environment without publishing messages or changing positions. The command will re-read the large topic. File copies are mounted only for read access.

```powershell
.local/lab-venv/Scripts/python -B benchmarks/runner/legacy_audit.py legacya-f4a296f95dac --compare-files
```

## Franzfer Protection

[Test legacy_middle_hole_is_never_ready](../crates/franzfer-agent/src/assembly.rs) reduces fragments to one byte, preserving the count and numbers of missing fragments 122…179. The last fragment is written, so the file length is correct. Skipping fragments End fails coverage check. Inserting zeros with the correct number of parts does not match SHA-256. In both cases, the result does not transition to READY, and the build process is blocked until verification. This is a separate build checker test. [Physical runs Franzfer](performance.md) were independently verified by an observer.
