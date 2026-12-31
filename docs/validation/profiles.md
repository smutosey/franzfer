# D0.2 · Franzfer profiles

[Original card](../../plan/start.md#d0-2) defines synthetic values. [Startup commands](../../tests/lab/README.md) apply only to local. Target status does not block development on synthetic data.

| Profile | Environment | What to check |
|---|---|---|
| local | Docker, separate cluster and network on run_id. One KRaft broker and RustFS | Either one or three partitions. RF=1, min ISR=1. Only functionality and permissions |
| windows | Windows client, local NTFS, connection via profile.json | Account permissions, atomicity, locking, SCM, and reboot |
| linux | GNU/Linux, connection via linux.json within the test environment network | Permissions, local FS, systemd, and SIGTERM |
| kubernetes | A separate test namespace, persistent exclusive CSI volume | Pod migration, exclusion of second owner and loss of state |
| target | System owner contour | Pilot not confirmed for the parameters below |

## Synthetic settings

All four test profiles inherit the following conditions if not otherwise specified in the series profile. For Linux, Windows, and Kubernetes, this is the checklist; readiness of the environment must be proven separately.

- Sample file route, revision 1, publisher gateway, independent archive and crypto with different directories and journals. Both delivery receipts DELIVERED are mandatory. No simulation of digital signatures or the receiving application import. Files are independent. Separate scenarios for name conflicts, strict ordering, and unconfirmed states.
- Ready via temporary file, closure, and renaming. Single owner, non-overlapping working directories on the same volume, unique names without replacement. Automatic deletion of the last copy is disabled, including without a reverse channel.
- Topics per run, cleanup.policy=delete, initial positions 0. To verify broker failure, a separate cluster of three brokers with RF=3, min ISR=2 is required. A single-node local does not perform this verification.
- Budget value 768 KiB, part 512 KiB. Before load tests, measure the actual reserve with framing. Auto threshold in tests 16 MiB, multipart from 8 MiB. For large files, recalculate max_parts, reserve space for copies and verify quotas.
- Proposed intervals for integration series — request deadline 15 s, readiness wait 180 s, backoff from 1 to 30 s, jitter seed 41, retries up to 1 hour, Kafka retention 24 hours, S3 without automatic deletion. Test environment implementation sets retention; the rest is defined in the corresponding scenario. Unit tests use virtual time. Verify up to the boundary, on the boundary, and after.

## Target allowance

| Parameter | Status | Confirmation source | Without him it is blocked |
|---|---|---|---|
| Kafka, S3 versions, included features | UNKNOWN | Service profile, test results | Client compatibility and conditional operations |
| Allowed connections | UNKNOWN | Network access matrix | Enabling routes and selecting transport |
| CA, authentication, rotation | UNKNOWN | IB Policy, PKI profile | Secure connection check |
| FS, permissions and sole owner | UNKNOWN | VM and CSI administrators | Restart, atomic delivery, owner switching |
| Reverse channel | UNKNOWN | Agreed receipt route | Delivery confirmation |
| Sizes, peaks, SLA | UNKNOWN | Anonymized observations and agreements | Auto resource calculation and threshold |
| Retention | UNKNOWN | Kafka, S3, and archive policies | Version cleanup and repeat limit |
| Sets, order and marker | UNKNOWN | Source owner and the receiving application | Selection of unit and order of delivery |
| Deduplication of the receiving application and right to reissue | UNKNOWN | Application contract, operator's decision | Approval of disputed delivery |
| RPO and RTO | UNKNOWN | Recovery plan | Acceptance of backup and switchover |

If atomic delivery of the package with individual signature or active recording from multiple nodes is required, review the KFTP/1 contract before the pilot.
