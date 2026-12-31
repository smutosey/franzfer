# Kafka, disk synchronization and large transfers

JVM source references use file names and line numbers from the [separate client archive](../docs/legacy-analysis.md).

[Time and resources](disk-results.md) · [Initial measurements](evidence/disk.jsonl) · [Linux check protocols](evidence/disk-checks.json) · [Coordinator failure](coordinator.md)

## How to choose

With the same binary, elapsed time with SQLite FULL decreased by 39.06% for 1000 × 1 MiB and by 54.41% for 3 × 1 GiB. The write volume at the receiver for large files dropped from 6144.40 to 3072.41 MiB. Copying the file again took 52.068 s and its synchronization took 30.072 s, totaling 82.140 s. Moving the file eliminates both operations. The durations of hashing and journal writing also changed. Not all of the total time difference is explained by these two operations.

In copy-preservation mode, the previous and new build times were 210.945 and 203.909 s. The Kafka send timer decreased from 20.024 to 8.911 s. The comparison includes changes in Kafka error handling and different disk conditions, so the pipeline contribution is not isolated. In the last two move runs at 3 × 1 GiB, [the coordinator was unavailable during warm-up](coordinator.md). The measurements reflect the running service. They do not show how long it would take from process startup until file delivery in case of broker failure.

* If the receiver is obligated to retain their copy after delivery, leave the standard SQLite FULL mode, `move_on_delivery = false`. Archiving is enabled separately. In case of file corruption in exchange, the copy in inbox remains unchanged.
* If the receiver transfers file ownership to an external system while the original is stored separately, for the new route SQLite FULL with `move_on_delivery = true` can be selected. [Parameter](../docs/cli.md) is set only on the receiver before init. The same [G profile](../deploy/examples/kafka-g.toml) as regular delivery is applied. Synchronization with disk must be preserved for both clients. The file in exchange after installation belongs to the handler.
* `journal_backend = "offsets"` with `allow_volatile_state = true` remains an option for processes that can tolerate and recognize replay. The read position in Kafka is restored. Without a persistent journal, it is unknown whether the external system has received the file and the state of the captured, yet unsent file. [Other limitations](../docs/state-backends.md). Experience with forced shutdowns shows the possibility of duplicates; the frequency of such duplicates cannot be determined from this experience.

## Which operations have changed

Previously and in the current standard mode, [receiver](../crates/franzfer-agent/src/receive.rs) first collects the file into stage, [synchronizes and verifies it](../crates/franzfer-agent/src/assembly.rs), places it into inbox, creates a second copy, synchronizes and verifies it, then sets the output name. This preserves the original file if the handler modifies or removes it.

When moving, the step of creating a second copy is excluded. [prepare_move](../crates/franzfer-agent/src/fs.rs) checks the source file by size and SHA-256 before delivery. On Linux, renameat2 with RENAME_NOREPLACE is used. Setting a name does not replace an existing file. Build and directory synchronization, intention recording, result fixation, and confirmation are preserved. In the delivery group, name sequence is maintained. The group does not form a single filesystem atomic transaction. A failure after partial installations before result fixation requires intention verification. After successful move, a reference to the closed file is removed [in one transaction](../crates/franzfer-state/src/inbox.rs) with confirmation. [Backup copy tests](../tools/release/test_snapshot.py) allow absence of the issued file only in case of explicitly removed reference.

## How is a large file sent

In JVM (`FileServiceImpl.kt#L33`) sequential reading uses a buffer, messages are encoded with Base64. Sender (`FileSendingServiceImpl.kt#L128`) puts records into the producer queue, creates Deferreds for results, and calls awaitAll. At the receiver copy from tmp (`FileReceivingServiceImpl.kt#L126`) may show the final name before record completion. In the previous [attempt on 3 × 1 GiB](integrity.md) correct copies were obtained for two files within the allocated 1200 s. Full JVM runtime on this set is not available. It is erroneously assumed that 1200 s is the time of successful delivery.

In Franzfer, the previous sender could already expect several confirmations simultaneously. A new [implementation](../crates/franzfer-agent/src/send/prefetch.rs) with size greater than 16 MiB and fragments up to 4 MiB reads an immutable snapshot and computes SHA-256 in a separate task, parallel to encoding and transmission. Buffer pool up to four buffers and up to 8 MiB. On the test environment 4 × 512 KiB = 2 MiB. At a maximum record size of 786432 bytes [Kafka window](../crates/franzfer-agent/src/kafka.rs), the window grew from min(8, floor(4194304 / 786432)) = 5 to min(16, floor(16777216 / 786432)) = 16. This are the limits of working buffers and the numbers of unverified fragments; the total memory consumption of the process is measured separately. [End](../crates/franzfer-agent/src/send.rs) is sent after verifying the size, end of file, SHA-256, and successful verification of all parts. On a file of 1 GiB with a fragment of 512 KiB, you get 2048 parts.

## Process stop checks

| Move mode | After stopping at 512 KiB | After two files were pulled before commit |
|---|---|---|
| SQLite FULL | [Restored 1 MiB](evidence/disk-restart.json) | [Both remained with the handler](evidence/disk-pickup.json) |
| offsets | [Restored 1 MiB](evidence/disk-offset-restart.json) | [Both appeared again](evidence/disk-offset-pickup.json) |

[Verification](runner/offset_restart.py) repeats refetch in a separate directory. After refetch positions are preserved. The process stops after writing DELIVERED, before commit. A earlier shutdown of one entry is insufficient to prove single processing in the receiving application. Power failure and native Windows startup are not included in this verification.

## Methodology and boundaries

One partition, one receiver group, seed 41. A separate route for each run with identical container, profile G, 2 CPUs and 2048 MiB without swap per client. Broker smokec did not restart. Execution ends at the last successful SHA-256 verification. After that, confirmations were separately verified with warm-up. [Counters](runner/client_usage.py) and [Check of calculations](runner/disk_report.py).

* fba589b5 — original G before changes.
* 030d2acc — conveyor and switch for delivery, diagnostic watcher for synchronous commit and re-reading of position. Tests were conducted with this build on receiver stop and the entire series of 1000 × 1 MiB.
* 9628b198 — the same file operations with modified protocol retry pauses on coordinator errors. Comparison of output for 3 × 1 GiB is taken **on this build only**.

Comparisons are performed per run, without statistical evaluation of dispersion. For 1000 × 1 MiB: move, copy, then move with offsets. For 3 × 1 GiB: first control and trial move, then copy, move, and move with offsets on final build. Disk speed changes affect hashing, synchronization, journal, and total time. Internal timers of parallel operations cannot be summed to obtain total time.

## Restart run

```powershell
.local/lab-venv/Scripts/python.exe -B benchmarks/runner/matched.py --scenario large --load --resources --cpus 2 --memory-mib 2048 --wide --orders G --backend sqlite --move
.local/lab-venv/Scripts/python.exe -B benchmarks/runner/offset_restart.py --move --profile-g --pickup
python -B -X utf8 benchmarks/runner/disk_report.py
```

[matched.py](runner/matched.py) also accepts `--scenario many` and `--backend offsets`. Remove `--move` for copying. The free space threshold for large with move delivery is reduced from 50 to 47 GiB due to exclusion of full copy of 3 × 1 GiB. Original thresholds are retained for other workloads. In offset_restart.py, remove `--profile-g` for offsets, and `--pickup` for stopping in the middle of build.
