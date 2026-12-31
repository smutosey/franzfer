# Stage durations

[Methodology and interval intersections](../stages.md). Rows cannot be summed. A dash indicates the absence of a measurement.

## 10 × 1 MiB

* A-profile · 3.422 s, success True, observation errors {}
* B · 2.436 s, success True, observed errors {}
* C · 2.336 s, success True, observation errors {}

### Sender

| JVM | Calls | ms | Byte |
|---|---:|---:|---:|
| archive_copy | 10 | 77.76 | — |
| base64_encode | 20 | 80.51 | 13981040 |
| check_ready | 10 | 5371.60 | — |
| json_encode | 20 | 229.05 | 13983330 |
| producer_close | 10 | 11.54 | — |
| producer_open | 10 | 471.06 | — |
| producer_send | 20 | 591.27 | — |
| read | 20 | 26.76 | 10485760 |
| send_file | 10 | 3143.03 | — |
| wait_ack | 20 | 1072.49 | — |

| Franzfer | Kafka · calls | ms | S3 · calls | ms |
|---|---:|---:|---:|---:|
| directory_sync | 6 | 37.84 | 16 | 201.32 |
| install | 1 | 6.39 | 11 | 143.69 |
| journal | 26 | 516.20 | 45 | 340.73 |
| journal_changed | 22 | 514.09 | 31 | 337.04 |
| journal_unchanged | 4 | 0.31 | 14 | 0.64 |
| kafka_commit | 2 | 12.21 | 2 | 11.29 |
| kafka_poll | 56 | 2211.94 | 38 | 653.85 |
| kafka_produce | 60 | 60.37 | 10 | 7.47 |
| object | 0 | 0.00 | 10 | 1356.30 |
| position | 4 | 106.02 | 4 | 53.38 |
| record_receipts | 4 | 103.77 | 3 | 31.55 |
| sender_capture | 2 | 221.02 | 2 | 166.86 |
| sender_hash | 10 | 5.68 | 10 | 5.84 |
| sender_kafka | 50 | 68.12 | 10 | 7.54 |
| sender_marker | 0 | 0.00 | 10 | 355.16 |
| sender_read | 20 | 2.40 | 0 | 0.00 |
| sender_scan | 24 | 0.37 | 8 | 0.27 |
| sender_space | 2 | 0.08 | 2 | 0.11 |
| sender_upload | 0 | 0.00 | 10 | 1356.17 |
| sender_verify | 20 | 4.90 | 0 | 0.00 |
| wire_decode | 20 | 0.06 | 20 | 0.04 |
| wire_encode | 40 | 7.65 | 10 | 0.05 |
| Size of Kafka values, bytes | 10490200 | — | 2570 | — |

### Receiver

| JVM | Calls | ms | Byte |
|---|---:|---:|---:|
| archive_copy | 10 | 7.07 | — |
| assemble | 12 | 58.10 | — |
| base64_decode | 20 | 51.61 | 10485760 |
| commit_async_call | 4 | 25.16 | — |
| json_decode | 20 | 72.34 | 13983330 |
| output_copy | 10 | 7.04 | — |
| poll_nonempty | 4 | 484.01 | — |
| write | 20 | 5.48 | 10485760 |

| Franzfer | Kafka · calls | ms | S3 · calls | ms |
|---|---:|---:|---:|---:|
| ack_receipts | 2 | 64.98 | 2 | 19.54 |
| assembly_hash | 10 | 5.76 | 0 | 0.00 |
| assembly_sync | 10 | 332.70 | 0 | 0.00 |
| assembly_write | 20 | 7.38 | 0 | 0.00 |
| delivered | 10 | 215.47 | 10 | 125.17 |
| directory_sync | 52 | 745.54 | 42 | 441.11 |
| install | 21 | 506.65 | 21 | 438.07 |
| intent | 10 | 344.62 | 10 | 160.56 |
| journal | 62 | 857.57 | 72 | 552.12 |
| journal_changed | 36 | 851.33 | 36 | 545.53 |
| journal_unchanged | 26 | 2.04 | 36 | 1.87 |
| kafka_commit | 2 | 11.37 | 2 | 12.17 |
| kafka_poll | 51 | 1155.17 | 23 | 1485.61 |
| kafka_produce | 20 | 16.62 | 20 | 15.80 |
| object | 0 | 0.00 | 10 | 331.30 |
| output_copy | 10 | 6.85 | 10 | 13.38 |
| output_hash | 10 | 6.49 | 10 | 6.67 |
| output_names | 10 | 0.18 | 10 | 0.17 |
| output_prepare | 10 | 260.76 | 10 | 352.28 |
| output_sync | 10 | 246.63 | 10 | 331.48 |
| position | 4 | 80.21 | 4 | 115.72 |
| ready | 10 | 148.69 | 10 | 127.07 |
| receiver_space | 10 | 0.58 | 10 | 0.86 |
| wire_decode | 40 | 8.55 | 10 | 0.07 |
| wire_encode | 20 | 0.04 | 20 | 0.04 |
| Size of Kafka values, bytes | 3100 | — | 3100 | — |


## 1000 × 1 MiB

The volumes of serialization and deserialization in JVM are different. It is impossible to compare them as a single set without repetitions.

* A-profile · 142.845 s, success False, observation errors {'corrupt': 675, 'late_fix': 108, 'duplicate': 15}
* B · 236.660 s, success True, observation errors {}
* C · 352.974 s, success True, observation errors {}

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
| directory_sync | 252 | 6448.67 | 1252 | 29060.04 |
| install | 1 | 4.87 | 1001 | 24460.47 |
| journal | 1891 | 79448.63 | 3918 | 100897.80 |
| journal_changed | 1887 | 79317.66 | 2914 | 100587.92 |
| journal_unchanged | 4 | 3.32 | 1004 | 41.71 |
| kafka_commit | 167 | 988.29 | 210 | 1261.93 |
| kafka_poll | 4536 | 134562.13 | 3008 | 615.21 |
| kafka_produce | 6000 | 3679.09 | 1000 | 643.31 |
| object | 0 | 0.00 | 1000 | 177776.64 |
| position | 334 | 13834.60 | 420 | 15884.30 |
| record_receipts | 303 | 11891.19 | 244 | 12514.21 |
| sender_capture | 125 | 12499.72 | 125 | 9238.20 |
| sender_hash | 1000 | 4297.01 | 1000 | 8210.80 |
| sender_kafka | 5000 | 4160.40 | 1000 | 649.55 |
| sender_marker | 0 | 0.00 | 1000 | 54402.61 |
| sender_read | 2000 | 190.40 | 0 | 0.00 |
| sender_scan | 1513 | 141.14 | 132 | 255.37 |
| sender_space | 125 | 114.40 | 125 | 246.23 |
| sender_upload | 0 | 0.00 | 1000 | 177762.93 |
| sender_verify | 2000 | 476.84 | 0 | 0.00 |
| wire_decode | 2000 | 4.10 | 2000 | 3.76 |
| wire_encode | 4000 | 475.53 | 1000 | 4.48 |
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
| ack_receipts | 167 | 8343.90 | 244 | 8765.85 |
| assembly_hash | 1000 | 603.41 | 0 | 0.00 |
| assembly_sync | 1000 | 32258.78 | 0 | 0.00 |
| assembly_write | 2000 | 531.33 | 0 | 0.00 |
| delivered | 1000 | 19212.68 | 1000 | 29776.59 |
| directory_sync | 5002 | 81873.05 | 4002 | 91402.21 |
| install | 2001 | 60159.86 | 2001 | 92260.88 |
| intent | 1000 | 26869.95 | 1000 | 30667.03 |
| journal | 5670 | 85320.39 | 6978 | 111652.62 |
| journal_changed | 3499 | 84820.79 | 3730 | 111001.95 |
| journal_unchanged | 2171 | 119.94 | 3248 | 163.07 |
| kafka_commit | 166 | 997.60 | 243 | 1439.00 |
| kafka_poll | 4011 | 1212.09 | 1097 | 22537.34 |
| kafka_produce | 2000 | 814.55 | 2000 | 940.21 |
| object | 0 | 0.00 | 1000 | 60880.85 |
| output_copy | 1000 | 365.36 | 1000 | 561.61 |
| output_hash | 1000 | 652.51 | 1000 | 941.27 |
| output_names | 1000 | 174.02 | 1000 | 181.63 |
| output_prepare | 1000 | 32358.19 | 1000 | 62913.13 |
| output_sync | 1000 | 31062.53 | 1000 | 60748.97 |
| position | 332 | 10583.07 | 486 | 16362.29 |
| ready | 1000 | 20059.13 | 1000 | 25704.16 |
| receiver_space | 1000 | 900.41 | 1000 | 973.15 |
| wire_decode | 4000 | 157.42 | 1000 | 6.79 |
| wire_encode | 2000 | 3.44 | 2000 | 3.56 |
| Size of Kafka values, bytes | 310000 | — | 310000 | — |

* B · the latest publication was observed after 85.933 s, verified 202
* C · last publication observed after 352.820 s, verified 999

## Disk

* Throughput up to 1, median 503.55 ms
* Throughput up to 2, median 427.42 ms
* Throughput up to 4, median 299.78 ms
* Throughput up to 8, median 254.53 ms
