# Send and receipt time for 1000 files

[Results of the following build and JVM profile for 10 KiB](grouped.md)

**Kafka lagging during delivery.** When the observer saw the last publication, it had checked 403 out of 1000 output files. At the same time, S3 had checked 996. For S3, priority should be given to measuring changes in the sender. For Kafka, the receiver is crucial, especially the cost of committing data locally. It is impossible to determine how much time would be lost by switching to SQLite based on these series.

## Conditions and sources

Saved runs until the next optimization series. One run per column. A — Kotlin/JVM, B — Franzfer Kafka, C — Franzfer S3 Claim Check. All with seed 41, one receiver, one partition. The scenario [small-1k](runner/scenarios.py) contains 1000 × 10 240 bytes, many contains 1000 × 1 048 576 bytes. Sources of all numbers in the columns are listed in the first row of the table. Time in seconds, nanoseconds divided by 10⁹, rounded to 0.001 s.

| Indicator | 10 KiB A | 10 KiB B | 10 KiB C | 1 MiB A | 1 MiB B | 1 MiB C |
|---|---:|---:|---:|---:|---:|---:|
| JSON, start SHA-256 build | [e860795b](evidence/jvm-small-1k.json) | [d7f967aa](evidence/parallel-small-1k-B.json) | [d7f967aa](evidence/parallel-small-1k-C.json) | [8ab12bb5](evidence/profile-many-A.json) | [ed8a2a5e](evidence/profile-many-B.json) | [ed8a2a5e](evidence/profile-many-C.json) |
| Last SHA-256 check, elapsed_ns | 25.085 | 77.615 | 90.477 | 142.845 | 236.660 | 352.974 |
| Last published publication, observed_published_ns | — | 42.087 | 90.095 | — | 85.933 | 352.820 |
| Checked up to this point, valid_at_publish_observation | — | 403 | 996 | — | 202 | 999 |
| All receipts were observed, observed_confirmation_ns | — | 78.287 | 91.148 | — | 237.478 | 353.733 |
| Strict final, ok | no | yes | yes | no | yes | yes |

In all six runs, the final hashes matched for all files. The JVM observer before completion saw [one empty file](evidence/jvm-small-1k-anomaly.json) of 10 KiB and [erroneous reads of 108 names](evidence/profile-many-A-observer.json) of 1 MiB. In an earlier [uninstrumented run](evidence/many-A.json), 119.909 s and [136 names with incomplete reading](integrity.md) were obtained. Attributing it to internal JVM timers of 142.845 s is impossible.

**Comparison limitations.** The original JVM build has no internal timers of 10 KiB. Later [a separate diagnostic run](evidence/profile-small-1k-A.json) was performed. For JVM on 1 MiB, [diagnostic build](runner/legacy_profile.py) was used. Archiving is enabled on both sides in the JVM profile. In Franzfer, the receiver's local archiving is disabled, and the closed inbox is preserved. On 1 MiB, [early diagnostic pair B/C](stages.md) with separate READY and OUTPUT_INTENT is applied; on 10 KiB, [a newer pair B/C](parallel.md) with combined transaction and parallel preparation is used. Measurements on the shared host occurred at different times, and during profiling on 1 MiB, the image build was also performed. The difference between lines or file sizes cannot isolate the impact of the language, load, or a single optimization.

## Sender

| Stage | 10 KiB B | 10 KiB C | 1 MiB A | 1 MiB B | 1 MiB C |
|---|---:|---:|---:|---:|---:|
| Waiting for JVM readiness | — | — | 2109.165 | — | — |
| Image capture | 6.900 | 5.232 | — | 12.500 | 9.238 |
| Image hashing | 0.022 | 0.029 | — | 4.297 | 8.211 |
| Opening a producer on a file | — | — | 22.009 | — | — |
| Reading parts | 0.019 | — | 26.285 | 0.190 | — |
| Data re-validation | 0.005 | — | — | 0.477 | — |
| Base64 | — | — | 1.685 | — | — |
| JSON or Protobuf | 0.007 | 0.003 | 2.535 | 0.476 | 0.004 |
| Kafka sending¹ | 0.465 | 0.455 | 16.069 | 4.160 | 0.650 |
| Waiting for Future JVM | — | — | 22.044 | — | — |
| Closing producer on file | — | — | 1.108 | — | — |
| JVM archiving copy | — | — | 18.366 | — | — |
| S3 upload group or individual upload | — | 12.600 | — | — | 177.777 |
| Local version marker S3 | — | 28.283 | — | — | 54.403 |
| Journal summarily | 39.351 | 42.543 | — | 79.449 | 100.898 |
| including receipt registration | 3.870 | 2.955 | — | 11.891 | 12.514 |
| including positions | 5.112 | 4.184 | — | 13.835 | 15.884 |
| Kafka polling with receipt waiting | 30.414 | 0.886 | — | 134.562 | 0.615 |
| Synchronous commit of receipt position entries | 0.725 | 0.737 | — | 0.988 | 1.262 |

¹ In JVM producer_send JSON is included, and Future is awaited separately. In Franzfer sender_kafka serialization, queuing, and awaiting are performed within calls. In S3 via Kafka, only a reference with metadata is sent. In small-1k, the object time on sender C covers 250 groups, and the sum of sender_upload over 1000 overlapping operations equals 48.734 s. In JVM, check_ready wait times are summed per coroutine and include time spent in suspension. Their comparison with partition time as a fraction is invalid.

## Receiver

| Stage | 10 KiB B | 10 KiB C | 1 MiB A | 1 MiB B | 1 MiB C |
|---|---:|---:|---:|---:|---:|
| Kafka² polling | 1.054 | 2.489 | 27.725 | 1.212 | 22.537 |
| JSON or Protobuf | 0.009 | 0.003 | 16.493 | 0.157 | 0.007 |
| Base64 | — | — | 12.311 | — | — |
| S3 download and verification | — | 16.266 | — | — | 60.881 |
| File part recording | 0.019 | — | 38.148 | 0.531 | — |
| Build file synchronization | 19.908 | — | — | 32.259 | — |
| Build hash | 0.180 | — | — | 0.603 | — |
| Copying to output file³ | 0.034 | 0.038 | 63.520 | 0.365 | 0.562 |
| Synchronization of the output copy | 17.226 | 14.642 | — | 31.063 | 60.749 |
| Hash of the output copy | 0.290 | 0.273 | — | 0.653 | 0.941 |
| Directory synchronization | 53.193 | 49.152 | — | 81.873 | 91.402 |
| JVM archiving copy | — | — | 21.538 | — | — |
| Journal summarily | 33.270 | 36.205 | — | 85.320 | 111.653 |
| Including READY | — | — | — | 20.059 | 25.704 |
| including OUTPUT_INTENT | — | — | — | 26.870 | 30.667 |
| Including READY together with OUTPUT_INTENT | 14.683 | 15.919 | — | — | — |
| including DELIVERED | 13.166 | 14.058 | — | 19.213 | 29.777 |
| including the mark of issued receipts | 2.188 | 2.527 | — | 8.344 | 8.766 |
| Including Kafka offsets | 3.084 | 3.462 | — | 10.583 | 16.362 |
| Sending receipts to Kafka | 0.763 | 0.750 | — | 0.815 | 0.940 |
| Commit request in JVM is either a synchronous commit Franzfer | 0.453 | 0.471 | 1.911 | 0.998 | 1.439 |

² [JVM](legacy-stages.md) measurements cover only non-empty polls, including JSON. 2342 decodings were measured alongside 2000 serializations. [Topic boundaries](evidence/profile-many-A-observer.json) cover position 2001 with warm-up. The cause of additional calls is not established. Return from commitAsync does not confirm broker offset commit. For Franzfer, polling and wire_decode are measured separately. [Commit order and recovery](offsets.md).

1171 copyTo calls were registered to JVM, including failed attempts. In Franzfer output_copy measures file copying to a temporary file, synchronization, SHA-256, and final name assignment are measured separately. On S3 reception, file writing and synchronization of the downloaded file are included in object.

## How to distinguish journal costs from disk costs

* [Franzfer timers](../crates/franzfer-agent/src/telemetry.rs) are taken from timings → gateway or archive → stage name → element with index 1. Index 0 contains call count, while wire_value_bytes contains bytes. For JVM, phases → role → stage name → total_ns. [Measurement limits](runner/run.py) include auxiliary operations before status polling. A dash indicates the absence of a separate measurement or operation. Rows are nested and may overlap. Journal time includes executor waiting, SQLite access, and synchronization of its own data.
* In sequential profile B on 1 MiB, sync calls for files and directories on the receiver take (32 258 776 783 + 31 062 531 938 + 81 873 052 667) / 10⁹ ≈ 145.194 s separately from 85.320 s of the journal. Even with zero journal cost and unchanged disk operation schedule, a significant delay remains. In [next build B](evidence/ready-many-B.json), the number of receiver journal calls dropped from 5670 to 3598, time down to 67.120 s, total path down to 216.427 s. This is a separate run with other changes.
* In parallel B on 10 KiB 999 files were prepared in groups. Sum of synchronization timers exceeds batch duration due to concurrent stream operation. For [journal executor](../crates/franzfer-state/src/writer.rs) 2283 operations with changes took 32.964 s, 1129 without changes — 0.039 s. These counters reflect executor tasks. The number of physical records on the carrier cannot be determined by them. [Isolated storage comparison](engines.md) completes these measurements.
* On 1 MiB serialized values from Kafka in JVM occupy 1 398 333 000 bytes versus 1 049 020 000 bytes in Franzfer B. Savings in direct direction equal (1 − 1 049 020 000 / 1 398 333 000) × 100 ≈ 24.98%. Reverse receipts in B occupy an additional 310 000 bytes. Keys, TLS, and auxiliary data are not included. Serialization time in B is significantly less than local fixation time. Service comparison is not an isolated codec test.
