# Profile after grouping

[Methodology](../costs.md). Timers overlap. JVM with diagnostic inserts, Franzfer with full synchronization.

## 1000 × 10240 bytes

[profile-small-1k-A](profile-small-1k-A.json) · [window-B-small-1k](window-B-small-1k.json) · [window-C-small-1k](window-C-small-1k.json)

* A-profile · 25.076 s, success False, observation errors {'corrupt': 1, 'late_fix': 1}
* B · 24.192 s, success True, observation errors {}
* C · 40.072 s, success True, observation errors {}

### Sender

| JVM | Calls | ms | Byte |
|---|---:|---:|---:|
| archive_copy | 1000 | 76.63 | — |
| base64_encode | 1000 | 25.02 | 13656000 |
| check_ready | 1000 | 883379.50 | — |
| json_encode | 1000 | 64.81 | 13766000 |
| producer_close | 1000 | 989.45 | — |
| producer_open | 1000 | 26522.96 | — |
| producer_send | 1000 | 10366.14 | — |
| read | 1000 | 86.08 | 10240000 |
| send_file | 1000 | 112140.53 | — |
| wait_ack | 1000 | 7739.23 | — |

| Franzfer | Kafka · calls | ms | S3 · calls | ms |
|---|---:|---:|---:|---:|
| directory_sync | 66 | 1782.61 | 66 | 1704.59 |
| install | 1 | 0.03 | 1 | 0.03 |
| journal | 310 | 13348.02 | 1309 | 13275.57 |
| journal_changed | 306 | 13324.04 | 305 | 13171.18 |
| journal_unchanged | 4 | 3.23 | 1004 | 28.93 |
| kafka_commit | 44 | 253.66 | 36 | 207.51 |
| kafka_poll | 3099 | 5183.80 | 2957 | 808.50 |
| kafka_produce | 1000 | 802.92 | 1000 | 427.38 |
| object | 0 | 0.00 | 64 | 20968.27 |
| position | 88 | 3687.67 | 72 | 3215.89 |
| record_receipts | 122 | 4594.31 | 73 | 3110.96 |
| sender_capture | 32 | 5139.15 | 32 | 4922.26 |
| sender_hash | 1000 | 21.55 | 1000 | 58.23 |
| sender_kafka | 1000 | 810.52 | 1000 | 430.07 |
| sender_marker | 0 | 0.00 | 1000 | 2.49 |
| sender_read | 1000 | 17.10 | 0 | 0.00 |
| sender_scan | 93 | 36.11 | 39 | 47.70 |
| sender_space | 32 | 27.64 | 32 | 39.94 |
| sender_upload | 0 | 0.00 | 1000 | 226943.80 |
| sender_verify | 1000 | 4.86 | 0 | 0.00 |
| upload_parallel_files | 0 | 0.00 | 1000 | 0.00 |
| upload_waves | 0 | 0.00 | 64 | 0.00 |
| wire_decode | 2000 | 2.29 | 2000 | 2.34 |
| wire_encode | 1000 | 6.61 | 1000 | 2.10 |
| Size of Kafka values, bytes | 10386000 | — | 256000 | — |

### Receiver

| JVM | Calls | ms | Byte |
|---|---:|---:|---:|
| archive_copy | 1000 | 78.30 | — |
| assemble | 1000 | 154.76 | — |
| base64_decode | 1000 | 56.62 | 10240000 |
| commit_async_call | 26 | 194.42 | — |
| json_decode | 1000 | 40.26 | 13766000 |
| output_copy | 1000 | 80.51 | — |
| poll_nonempty | 26 | 281.33 | — |
| write | 1000 | 52.56 | 10240000 |

| Franzfer | Kafka · calls | ms | S3 · calls | ms |
|---|---:|---:|---:|---:|
| ack_receipts | 64 | 3692.96 | 65 | 2836.67 |
| assembly_hash | 1000 | 272.52 | 0 | 0.00 |
| assembly_sync | 1000 | 44076.08 | 0 | 0.00 |
| assembly_write | 1000 | 17.11 | 0 | 0.00 |
| delivered | 64 | 2062.25 | 100 | 4411.07 |
| directory_sync | 258 | 6829.03 | 402 | 12286.77 |
| install | 2001 | 499.31 | 2001 | 1179.63 |
| journal | 1301 | 10320.55 | 2393 | 14914.90 |
| journal_changed | 234 | 9985.34 | 325 | 14435.20 |
| journal_unchanged | 1067 | 33.14 | 2068 | 63.24 |
| kafka_commit | 21 | 120.82 | 30 | 172.27 |
| kafka_poll | 1012 | 1081.57 | 1097 | 3124.22 |
| kafka_produce | 2000 | 775.88 | 2000 | 744.77 |
| object | 0 | 0.00 | 1000 | 51918.93 |
| output_copy | 1000 | 26.39 | 1000 | 26.64 |
| output_hash | 1000 | 180.56 | 1000 | 442.23 |
| output_names | 1000 | 184.30 | 1000 | 191.84 |
| output_prepare | 1000 | 47665.42 | 1000 | 49491.62 |
| output_sync | 1000 | 46964.73 | 1000 | 48544.14 |
| position | 42 | 1677.51 | 60 | 2755.77 |
| ready_intent | 64 | 2569.29 | 100 | 4456.47 |
| receive_parallel_files | 999 | 0.00 | 974 | 0.00 |
| receive_waves | 63 | 0.00 | 74 | 0.00 |
| receiver_space | 1063 | 55.08 | 1074 | 92.52 |
| wire_decode | 1000 | 9.41 | 1000 | 2.00 |
| wire_encode | 2000 | 3.35 | 2000 | 3.20 |
| Size of Kafka values, bytes | 310000 | — | 310000 | — |

* B · last publication observed after 14.792 s, verified 433
* C · last publication observed after 39.735 s, verified 995

## 1000 × 1 MiB

[profile-many-A](profile-many-A.json) · [window-B-many](window-B-many.json) · [window-C-many](window-C-many.json)

The volumes of serialization and deserialization in JVM are different. It is impossible to compare them as a single set without repetitions.

* A-profile · 142.845 s, success False, observation errors {'corrupt': 675, 'late_fix': 108, 'duplicate': 15}
* B · 102.282 s, success True, observation errors {}
* C · 178.388 s, success True, observation errors {}

### Sender

| JVM | Calls | ms | Byte |
|---|---:|---:|---:|
| archive_copy | 1000 | 18366.20 | — |
| base64_encode | 2000 | 1684.56 | 1398104000 |
| check_ready | 1000 | 2109164.51 | — |
| json_encode | 2000 | 2535.39 | 1398333000 |
| producer_close | 1000 | 1108.14 | — |
| producer_open | 1000 | 22009.18 | — |
| producer_send | 2000 | 16069.20 | — |
| read | 2000 | 26284.79 | 1048576000 |
| send_file | 1000 | 815261.28 | — |
| wait_ack | 2000 | 22044.36 | — |

| Franzfer | Kafka · calls | ms | S3 · calls | ms |
|---|---:|---:|---:|---:|
| directory_sync | 128 | 8104.34 | 128 | 5914.05 |
| install | 1 | 0.04 | 1 | 0.05 |
| journal | 357 | 59873.89 | 1446 | 38134.92 |
| journal_changed | 353 | 59841.53 | 442 | 38013.92 |
| journal_unchanged | 4 | 3.45 | 1004 | 33.37 |
| kafka_commit | 39 | 225.50 | 63 | 362.73 |
| kafka_poll | 2987 | 858.11 | 2951 | 1169.88 |
| kafka_produce | 6000 | 6136.71 | 1000 | 400.90 |
| object | 0 | 0.00 | 63 | 99245.81 |
| position | 78 | 12789.12 | 126 | 7357.92 |
| record_receipts | 86 | 13172.90 | 64 | 5995.39 |
| sender_capture | 63 | 14521.59 | 63 | 10555.67 |
| sender_hash | 1000 | 19759.57 | 1000 | 29124.01 |
| sender_kafka | 5000 | 6620.92 | 1000 | 403.88 |
| sender_marker | 0 | 0.00 | 1000 | 2.47 |
| sender_read | 2000 | 225.05 | 0 | 0.00 |
| sender_scan | 73 | 123.75 | 75 | 68.48 |
| sender_space | 63 | 90.97 | 63 | 59.42 |
| sender_upload | 0 | 0.00 | 1000 | 1360054.49 |
| sender_verify | 2000 | 461.94 | 0 | 0.00 |
| upload_parallel_files | 0 | 0.00 | 1000 | 0.00 |
| upload_waves | 0 | 0.00 | 63 | 0.00 |
| wire_decode | 2000 | 2.13 | 2000 | 2.28 |
| wire_encode | 4000 | 479.15 | 1000 | 2.35 |
| Size of Kafka values, bytes | 1049020000 | — | 257000 | — |

### Receiver

| JVM | Calls | ms | Byte |
|---|---:|---:|---:|
| archive_copy | 1000 | 21537.52 | — |
| assemble | 1182 | 50910.33 | — |
| base64_decode | 2342 | 12311.45 | 1227882496 |
| commit_async_call | 42 | 1910.84 | — |
| json_decode | 2342 | 16493.21 | 1637447943 |
| output_copy | 1171 | 63519.79 | — |
| poll_nonempty | 42 | 27724.70 | — |
| write | 2342 | 38148.01 | 1227882496 |

| Franzfer | Kafka · calls | ms | S3 · calls | ms |
|---|---:|---:|---:|---:|
| ack_receipts | 71 | 6998.78 | 63 | 4442.63 |
| assembly_hash | 1000 | 2695.23 | 0 | 0.00 |
| assembly_sync | 1000 | 452518.44 | 0 | 0.00 |
| assembly_write | 2000 | 1387.27 | 0 | 0.00 |
| delivered | 78 | 4203.04 | 126 | 9557.19 |
| directory_sync | 314 | 13718.64 | 506 | 39506.50 |
| install | 2001 | 856.89 | 2001 | 2749.87 |
| journal | 1374 | 22480.93 | 2604 | 45318.76 |
| journal_changed | 331 | 21945.68 | 537 | 44822.76 |
| journal_unchanged | 1043 | 64.36 | 2067 | 76.11 |
| kafka_commit | 52 | 313.28 | 111 | 648.68 |
| kafka_poll | 4032 | 1136.34 | 1247 | 13998.56 |
| kafka_produce | 2000 | 829.19 | 2000 | 757.86 |
| object | 0 | 0.00 | 1000 | 451605.81 |
| output_copy | 1000 | 784.59 | 1000 | 842.76 |
| output_hash | 1000 | 2418.12 | 1000 | 2735.68 |
| output_names | 1000 | 204.96 | 1000 | 210.81 |
| output_prepare | 1000 | 405945.84 | 1000 | 457850.12 |
| output_sync | 1000 | 402270.66 | 1000 | 453427.93 |
| position | 104 | 4851.80 | 222 | 15075.57 |
| ready_intent | 78 | 5917.95 | 126 | 15791.42 |
| receive_parallel_files | 996 | 0.00 | 938 | 0.00 |
| receive_waves | 74 | 0.00 | 64 | 0.00 |
| receiver_space | 1074 | 73.23 | 1064 | 118.17 |
| wire_decode | 4000 | 165.25 | 1000 | 2.29 |
| wire_encode | 2000 | 3.18 | 2000 | 3.40 |
| Size of Kafka values, bytes | 310000 | — | 310000 | — |

* B · last publication observed after 101.170 s, verified 979
* C · last publication observed after 177.691 s, verified 992
