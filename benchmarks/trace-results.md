# Kafka · repeated measurements

[Methodology](trace.md) · [Intervals and counters](evidence/trace.jsonl) · [Input data](evidence/trace) · [Calculation](runner/trace_report.py)

S — SQLite FULL, O — offsets. Both with moves. A — original JVM, P — separate diagnostic JVM. Time in seconds from the first publication of the input file. The last column accounts for all events, including early reads.

| Run | Full size | SHA of all | Last valid SHA | Matched during the last read | Short-read names | Names with incorrect SHA at full length | Strictly |
|---|---:|---:|---:|---:|---:|---:|---|
| largeA1 | — | — | 265.566 | 2/3 | 2 | 0 | no |
| manyA1 | 52.580 | 52.580 | 52.580 | 1000/1000 | 84 | 0 | no |
| manyO1 | 52.524 | 52.524 | 52.524 | 1000/1000 | 0 | 0 | yes |
| manyS1 | 54.257 | 54.257 | 54.257 | 1000/1000 | 0 | 0 | yes |
| manyA2 | 71.568 | 71.568 | 71.568 | 1000/1000 | 26 | 0 | no |
| manyO2 | 39.317 | 39.317 | 39.317 | 1000/1000 | 0 | 0 | yes |
| manyS2 | 82.616 | 82.616 | 82.616 | 1000/1000 | 0 | 0 | yes |
| manyA3 | 74.985 | 74.985 | 74.985 | 1000/1000 | 35 | 0 | no |
| manyO3 | 40.799 | 40.799 | 40.799 | 1000/1000 | 0 | 0 | yes |
| manyS3 | 56.349 | 56.349 | 56.349 | 1000/1000 | 0 | 0 | yes |
| manyP4 | 57.000 | 57.000 | 57.000 | 1000/1000 | 50 | 0 | no |

largeA1 stopped due to disk reservation after 303.178 s. Final resource snapshot is missing. [Check Kafka content](evidence/trace-large-audit.json) · [Warm up](evidence/trace-warmup.json).

## Medians and ranges of checking all SHA, with

| Series | All SHA / runs received | Median | Min. | Max. | Strictly passed |
|---|---:|---:|---:|---:|---:|
| largeA | 0/1 | — | — | — | 0 |
| manyA | 3/3 | 71.568 | 52.580 | 74.985 | 0 |
| manyO | 3/3 | 40.799 | 39.317 | 52.524 | 3 |
| manyS | 3/3 | 56.349 | 54.257 | 82.616 | 3 |

## Resources

Pairs of values are given in sender/receiver order. RSS — peak since startup. Disk and network in MiB.

| Run | CPU, s | RSS, MiB | Read | Recorded | TX network sent / RX network received | CPU limitation, s |
|---|---:|---:|---:|---:|---:|---:|
| manyA1 | 36.30 / 12.44 | 417.22 / 808.84 | 7.56 / 0.15 | 1000.08 / 3000.12 | 1351.09 / 1354.18 | 11.60 / 0.70 |
| manyO1 | 5.18 / 6.95 | 22.92 / 70.70 | 0.00 / 0.00 | 1.00 / 1000.62 | 1006.75 / 1987.66 | 0.00 / 0.00 |
| manyS1 | 5.22 / 6.08 | 23.24 / 71.21 | 0.00 / 0.00 | 18.87 / 1016.32 | 1006.75 / 1275.91 | 0.00 / 0.00 |
| manyA2 | 33.23 / 30.78 | 579.02 / 1226.20 | 4.01 / 0.51 | 1000.08 / 3037.08 | 1351.30 / 1427.34 | 10.44 / 1.17 |
| manyO2 | 5.02 / 6.85 | 22.73 / 71.10 | 0.00 / 0.00 | 0.94 / 1000.62 | 1006.77 / 1987.64 | 0.00 / 0.00 |
| manyS2 | 5.15 / 7.01 | 22.85 / 71.29 | 0.00 / 0.00 | 18.47 / 1015.52 | 1006.82 / 1973.53 | 0.00 / 0.00 |
| manyA3 | 33.02 / 13.92 | 602.61 / 1015.64 | 4.00 / 0.10 | 1000.10 / 3111.48 | 1351.24 / 1606.68 | 11.16 / 0.86 |
| manyO3 | 4.99 / 6.83 | 23.14 / 70.86 | 0.00 / 0.00 | 0.94 / 1000.62 | 1006.73 / 2001.75 | 0.00 / 0.00 |
| manyS3 | 5.06 / 5.73 | 23.04 / 66.94 | 0.00 / 0.00 | 18.57 / 1016.63 | 1006.74 / 1114.12 | 0.00 / 0.00 |
| manyP4 | 35.08 / 13.97 | 448.45 / 1217.02 | 4.01 / 0.09 | 1000.09 / 3000.11 | 1351.19 / 1357.35 | 11.61 / 0.32 |

## Franzfer, here's the excerpt:

| Run | Sent to Kafka | Publication saved | Files verified | The last receipt has been recorded |
|---|---:|---:|---:|---:|
| manyO1 | 35.265 | 35.266 | 52.524 | 52.679 |
| manyS1 | 53.959 | 53.994 | 54.257 | 54.430 |
| manyO2 | 34.294 | 34.294 | 39.317 | 39.388 |
| manyS2 | 81.016 | 81.027 | 82.616 | 82.835 |
| manyO3 | 33.290 | 33.290 | 40.799 | 40.886 |
| manyS3 | 55.211 | 55.259 | 56.349 | 56.417 |

## Sender until publication preservation, s

| Run | sender_scan | sender_claim | sender_capture | sender_hash | sender_plan | sender_publish | sender_published | record_receipts | position | commit | poll | uncovered |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| manyO1 | 0.061 | 0.009 | 26.622 | 1.019 | 0.022 | 7.191 | 0.018 | 0.058 | 0.004 | 0.126 | 0.099 | 0.035 |
| manyS1 | 0.082 | 4.920 | 14.902 | 0.753 | 5.622 | 6.149 | 4.696 | 7.433 | 9.140 | 0.206 | 0.053 | 0.040 |
| manyO2 | 0.063 | 0.009 | 24.702 | 0.569 | 0.022 | 8.579 | 0.019 | 0.070 | 0.005 | 0.150 | 0.072 | 0.035 |
| manyS2 | 0.070 | 8.409 | 20.875 | 0.711 | 13.986 | 5.984 | 12.788 | 10.854 | 7.040 | 0.191 | 0.079 | 0.040 |
| manyO3 | 0.067 | 0.010 | 26.897 | 0.620 | 0.022 | 5.353 | 0.019 | 0.061 | 0.005 | 0.134 | 0.068 | 0.035 |
| manyS3 | 0.070 | 3.418 | 13.884 | 0.761 | 8.291 | 5.859 | 4.367 | 8.312 | 9.841 | 0.380 | 0.038 | 0.039 |

## Sender detailization within previous phases, s

| Run | source_sync | capture_dirs | sender_kafka | chunk_ack | sender_read | sender_verify | wire_encode | buffer_wait |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| manyO1 | 12.486 | 14.119 | 6.395 | 3.947 | 0.169 | 0.448 | 0.493 | 0.000 |
| manyS1 | 4.556 | 10.326 | 5.332 | 3.156 | 0.176 | 0.452 | 0.476 | 0.000 |
| manyO2 | 10.105 | 14.582 | 7.784 | 5.460 | 0.170 | 0.447 | 0.461 | 0.000 |
| manyS2 | 6.335 | 14.470 | 5.171 | 3.063 | 0.175 | 0.456 | 0.474 | 0.000 |
| manyO3 | 14.028 | 12.787 | 4.555 | 2.380 | 0.168 | 0.448 | 0.449 | 0.000 |
| manyS3 | 4.463 | 9.403 | 5.047 | 3.213 | 0.172 | 0.452 | 0.461 | 0.000 |

## Receiver before external SHA check, with

| Run | poll | wire_decode | wave_prepare | wave_publish | receipts_out | position | commit | uncovered |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| manyO1 | 0.293 | 0.145 | 46.146 | 4.768 | 0.734 | 0.006 | 0.165 | 0.268 |
| manyS1 | 0.280 | 0.156 | 33.387 | 13.334 | 3.720 | 2.979 | 0.193 | 0.209 |
| manyO2 | 0.210 | 0.154 | 34.575 | 3.299 | 0.741 | 0.005 | 0.134 | 0.199 |
| manyS2 | 0.230 | 0.146 | 37.654 | 21.169 | 11.430 | 10.741 | 0.212 | 1.035 |
| manyO3 | 0.208 | 0.147 | 34.465 | 4.742 | 0.777 | 0.005 | 0.148 | 0.305 |
| manyS3 | 0.250 | 0.185 | 26.719 | 11.629 | 10.466 | 6.455 | 0.189 | 0.456 |

## Receiver detail with phase overlap, s

| Run | assembly_write | assembly_sync | assembly_hash | ready_intent | ready | directory_sync | intent | output_hash | delivered | produce |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| manyO1 | 0.147 | 29.596 | 0.592 | 0.038 | 0.000 | 20.656 | 0.000 | 0.143 | 0.038 | 0.713 |
| manyS1 | 0.142 | 26.129 | 0.252 | 5.804 | 0.000 | 11.456 | 0.000 | 0.137 | 3.014 | 0.822 |
| manyO2 | 0.258 | 29.408 | 0.254 | 0.036 | 0.000 | 8.229 | 0.000 | 0.133 | 0.035 | 0.721 |
| manyS2 | 0.134 | 27.223 | 0.260 | 5.911 | 0.000 | 17.929 | 0.000 | 0.130 | 8.235 | 1.977 |
| manyO3 | 0.135 | 23.988 | 0.257 | 0.038 | 0.000 | 14.847 | 0.000 | 0.119 | 0.038 | 0.756 |
| manyS3 | 0.130 | 21.211 | 0.266 | 3.051 | 0.000 | 10.764 | 0.000 | 0.136 | 3.360 | 0.814 |

## Sender journal, s

Accumulated counters between snapshots after warm-up and after receipts. The commit field refers to the local journal.

| Run | In total | Queue | Transaction body | Commit | Autocommit |
|---|---:|---:|---:|---:|---:|
| manyO1 | 0.258 | 0.046 | 0.140 | 0.002 | 0.003 |
| manyS1 | 32.175 | 0.012 | 0.118 | 22.639 | 9.381 |
| manyO2 | 0.231 | 0.037 | 0.135 | 0.002 | 0.003 |
| manyS2 | 53.983 | 0.011 | 0.116 | 46.271 | 7.562 |
| manyO3 | 0.261 | 0.045 | 0.143 | 0.003 | 0.003 |
| manyS3 | 35.052 | 0.012 | 0.118 | 24.722 | 10.175 |

## Call duration, ms

| Run | Role | Stage | Calls | Median | p95 | Max. |
|---|---|---|---:|---:|---:|---:|
| manyO1 | tx | sender_claim | 63 | 0.149 | 0.196 | 0.263 |
| manyO1 | tx | sender_capture | 63 | 284.721 | 613.074 | 8252.533 |
| manyO1 | tx | sender_plan | 63 | 0.337 | 0.452 | 0.598 |
| manyO1 | tx | sender_publish | 1000 | 4.373 | 7.013 | 267.083 |
| manyO1 | tx | sender_published | 63 | 0.284 | 0.336 | 0.442 |
| manyO1 | tx | record_receipts | 718 | 0.211 | 0.750 | 1.432 |
| manyO1 | tx | position | 68 | 0.100 | 0.164 | 0.222 |
| manyO1 | tx | chunk_ack | 2000 | 0.840 | 1.829 | 263.711 |
| manyO1 | rx | wave_prepare | 67 | 418.675 | 1040.916 | 8404.625 |
| manyO1 | rx | wave_publish | 67 | 48.916 | 192.802 | 265.166 |
| manyO1 | rx | assembly_sync | 1000 | 314.103 | 611.166 | 6934.248 |
| manyO1 | rx | output_hash | 1000 | 0.588 | 0.728 | 14.272 |
| manyO1 | rx | receipts_out | 34 | 21.991 | 24.532 | 28.033 |
| manyS1 | tx | sender_claim | 63 | 38.385 | 307.522 | 616.072 |
| manyS1 | tx | sender_capture | 63 | 118.510 | 381.563 | 5670.884 |
| manyS1 | tx | sender_plan | 63 | 47.086 | 272.633 | 425.319 |
| manyS1 | tx | sender_publish | 1000 | 4.505 | 7.447 | 205.086 |
| manyS1 | tx | sender_published | 63 | 39.863 | 250.487 | 638.696 |
| manyS1 | tx | record_receipts | 96 | 33.151 | 353.307 | 808.500 |
| manyS1 | tx | position | 74 | 48.984 | 342.677 | 1450.397 |
| manyS1 | tx | chunk_ack | 2000 | 0.864 | 1.824 | 201.763 |
| manyS1 | rx | wave_prepare | 76 | 320.341 | 734.819 | 5685.854 |
| manyS1 | rx | wave_publish | 76 | 134.184 | 316.668 | 1541.638 |
| manyS1 | rx | assembly_sync | 1000 | 267.888 | 535.618 | 5539.358 |
| manyS1 | rx | output_hash | 1000 | 0.592 | 0.693 | 1.981 |
| manyS1 | rx | receipts_out | 38 | 93.510 | 215.500 | 301.681 |
| manyO2 | tx | sender_claim | 63 | 0.144 | 0.187 | 0.237 |
| manyO2 | tx | sender_capture | 63 | 273.615 | 629.866 | 7131.144 |
| manyO2 | tx | sender_plan | 63 | 0.329 | 0.451 | 0.532 |
| manyO2 | tx | sender_publish | 1000 | 4.326 | 8.271 | 257.584 |
| manyO2 | tx | sender_published | 63 | 0.288 | 0.440 | 0.649 |
| manyO2 | tx | record_receipts | 558 | 0.212 | 1.075 | 2.082 |
| manyO2 | tx | position | 68 | 0.095 | 0.148 | 0.160 |
| manyO2 | tx | chunk_ack | 2000 | 0.832 | 1.873 | 253.802 |
| manyO2 | rx | wave_prepare | 67 | 394.032 | 792.669 | 7153.647 |
| manyO2 | rx | wave_publish | 67 | 42.224 | 129.139 | 183.737 |
| manyO2 | rx | assembly_sync | 1000 | 295.471 | 586.664 | 7050.434 |
| manyO2 | rx | output_hash | 1000 | 0.600 | 0.704 | 2.582 |
| manyO2 | rx | receipts_out | 34 | 21.705 | 29.810 | 31.648 |
| manyS2 | tx | sender_claim | 63 | 75.937 | 400.793 | 1340.351 |
| manyS2 | tx | sender_capture | 63 | 151.704 | 1254.301 | 2689.556 |
| manyS2 | tx | sender_plan | 63 | 104.975 | 593.971 | 3542.184 |
| manyS2 | tx | sender_publish | 1000 | 4.465 | 7.669 | 159.835 |
| manyS2 | tx | sender_published | 63 | 86.945 | 488.342 | 4404.962 |
| manyS2 | tx | record_receipts | 82 | 67.323 | 417.148 | 947.977 |
| manyS2 | tx | position | 68 | 51.136 | 456.864 | 1287.565 |
| manyS2 | tx | chunk_ack | 2000 | 0.839 | 1.826 | 156.262 |
| manyS2 | rx | wave_prepare | 67 | 415.602 | 1176.969 | 2399.526 |
| manyS2 | rx | wave_publish | 67 | 174.008 | 1154.218 | 2497.147 |
| manyS2 | rx | assembly_sync | 1000 | 322.656 | 795.993 | 2292.111 |
| manyS2 | rx | output_hash | 1000 | 0.571 | 0.693 | 3.529 |
| manyS2 | rx | receipts_out | 34 | 127.081 | 2917.503 | 3633.251 |
| manyO3 | tx | sender_claim | 63 | 0.149 | 0.240 | 0.294 |
| manyO3 | tx | sender_capture | 63 | 300.172 | 690.364 | 7325.825 |
| manyO3 | tx | sender_plan | 63 | 0.331 | 0.476 | 0.743 |
| manyO3 | tx | sender_publish | 1000 | 4.195 | 6.568 | 205.549 |
| manyO3 | tx | sender_published | 63 | 0.289 | 0.403 | 0.552 |
| manyO3 | tx | record_receipts | 709 | 0.210 | 0.802 | 2.060 |
| manyO3 | tx | position | 68 | 0.101 | 0.192 | 0.314 |
| manyO3 | tx | chunk_ack | 2000 | 0.817 | 1.761 | 173.263 |
| manyO3 | rx | wave_prepare | 67 | 376.850 | 780.268 | 8544.809 |
| manyO3 | rx | wave_publish | 67 | 57.855 | 166.450 | 186.544 |
| manyO3 | rx | assembly_sync | 1000 | 283.666 | 562.776 | 3763.035 |
| manyO3 | rx | output_hash | 1000 | 0.582 | 0.699 | 2.770 |
| manyO3 | rx | receipts_out | 34 | 22.040 | 35.813 | 54.116 |
| manyS3 | tx | sender_claim | 63 | 26.736 | 207.832 | 275.988 |
| manyS3 | tx | sender_capture | 63 | 142.900 | 387.104 | 3236.863 |
| manyS3 | tx | sender_plan | 63 | 49.638 | 445.437 | 1899.164 |
| manyS3 | tx | sender_publish | 1000 | 4.447 | 7.755 | 243.001 |
| manyS3 | tx | sender_published | 63 | 42.152 | 223.360 | 564.802 |
| manyS3 | tx | record_receipts | 92 | 40.586 | 331.781 | 1838.335 |
| manyS3 | tx | position | 76 | 48.328 | 319.389 | 3100.509 |
| manyS3 | tx | chunk_ack | 2000 | 0.854 | 1.872 | 239.503 |
| manyS3 | rx | wave_prepare | 77 | 334.677 | 679.264 | 770.812 |
| manyS3 | rx | wave_publish | 77 | 119.664 | 431.211 | 729.384 |
| manyS3 | rx | assembly_sync | 1000 | 262.329 | 530.685 | 706.619 |
| manyS3 | rx | output_hash | 1000 | 0.579 | 0.690 | 3.635 |
| manyS3 | rx | receipts_out | 39 | 98.940 | 1920.640 | 4871.136 |

## Diagnostic JAR · manyP4

Sums include parallel and nested calls.

| Role | Stage | Calls | Sum, s | Byte |
|---|---|---:|---:|---:|
| gateway | archive_copy | 1000 | 21.578 | 0 |
| gateway | base64_encode | 2000 | 1.013 | 1398104000 |
| gateway | check_ready | 1000 | 1160.818 | 0 |
| gateway | json_encode | 2000 | 1.361 | 1398333000 |
| gateway | producer_close | 1000 | 0.753 | 0 |
| gateway | producer_open | 1000 | 16.195 | 0 |
| gateway | producer_send | 2000 | 7.212 | 0 |
| gateway | read | 2000 | 0.454 | 1048576000 |
| gateway | send_file | 1000 | 351.851 | 0 |
| gateway | wait_ack | 2000 | 23.966 | 0 |
| archive | archive_copy | 1000 | 16.313 | 0 |
| archive | assemble | 1005 | 25.516 | 0 |
| archive | base64_decode | 2000 | 1.469 | 1048576000 |
| archive | commit_async_call | 32 | 0.803 | 0 |
| archive | json_decode | 2000 | 1.667 | 1398333000 |
| archive | output_copy | 1000 | 25.232 | 0 |
| archive | poll_nonempty | 32 | 4.320 | 0 |
| archive | write | 2000 | 23.986 | 1048576000 |
