# Franzfer and JVM · 1 000 × 1 MiB

[Methodology and conclusions](native-many.md) · [Initial counters](evidence/native-many.jsonl) · [Calculation](runner/native_many.py)

## Summary

Time, CPU, and peak RSS per role are given as medians of runs of this variant. CPU is first summed per client. Speed equals 1 000 MiB divided by the median time. One S3 measurement is presented without averaging. The columns identify the sender and receiver.

| Client | Runs | Time, s | Min., s | Max., s | MiB/s | CPU, s | RSS sender, MiB | RSS receiver, MiB | Strict checks passed |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Kafka · Offsets | 3 | 21.169 | 20.752 | 22.189 | 47.240 | 10.359 | 24.676 | 65.488 | 3 |
| Kafka · Valkey RAM | 3 | 22.030 | 20.875 | 22.081 | 45.393 | 10.404 | 25.707 | 68.340 | 3 |
| Kafka · Fjall | 3 | 25.305 | 23.605 | 25.999 | 39.518 | 10.647 | 27.992 | 65.066 | 3 |
| Kafka · SQLite FULL | 3 | 25.460 | 24.247 | 38.248 | 39.277 | 10.820 | 24.883 | 58.461 | 3 |
| Kafka · Valkey AOF | 3 | 27.832 | 25.943 | 31.771 | 35.930 | 10.555 | 25.512 | 56.352 | 3 |
| JVM | 3 | 36.799 | 34.175 | 41.758 | 27.175 | 47.111 | 521.312 | 678.645 | 0 |
| S3 · Fjall | 1 | 47.772 | 47.772 | 47.772 | 20.933 | 12.552 | 64.672 | 49.121 | 1 |
| S3 · Valkey RAM | 1 | 55.253 | 55.253 | 55.253 | 18.099 | 12.362 | 59.168 | 44.359 | 1 |
| S3 · Offsets | 1 | 55.522 | 55.522 | 55.522 | 18.011 | 12.309 | 57.781 | 45.652 | 1 |
| S3 · SQLite FULL | 1 | 55.538 | 55.538 | 55.538 | 18.006 | 13.055 | 60.285 | 45.961 | 1 |
| S3 · Valkey AOF | 1 | 64.158 | 64.158 | 64.158 | 15.587 | 12.364 | 65.965 | 44.879 | 1 |

## Time and integrity

Lines are numbered in the order of execution. Time ends when each file has been successfully read and verified by SHA-256 at least once. Percentiles are calculated from the publication of each file. Time until correction is counted when the first read is incorrect. In the final observation, all 1000 checksums in each run matched.

| Client | Time, s | MiB/s | p50, cs | p95, cs | p99, cs | Names with incorrect reading | Strict checks passed |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1. JVM | 34.175 | 29.261 | 17.922 | 33.126 | 33.313 | 52 | no |
| 2. Kafka · SQLite FULL | 38.248 | 26.145 | 20.271 | 29.782 | 38.078 | 0 | yes |
| 3. Kafka · Valkey AOF | 25.943 | 38.546 | 8.601 | 24.702 | 25.632 | 0 | yes |
| 4. Kafka · Offsets | 20.752 | 48.189 | 6.687 | 20.375 | 20.703 | 0 | yes |
| 5. Kafka · Valkey RAM | 20.875 | 47.904 | 5.768 | 20.256 | 20.814 | 0 | yes |
| 6. Kafka · Fjall | 23.605 | 42.363 | 12.185 | 22.905 | 23.480 | 0 | yes |
| 7. S3 · Fjall | 47.772 | 20.933 | 21.888 | 45.975 | 47.746 | 0 | yes |
| 8. S3 · Valkey RAM | 55.253 | 18.099 | 27.966 | 53.426 | 54.767 | 0 | yes |
| 9. S3 · Offsets | 55.522 | 18.011 | 28.744 | 53.259 | 54.960 | 0 | yes |
| 10. S3 · Valkey AOF | 64.158 | 15.587 | 33.114 | 60.594 | 63.631 | 0 | yes |
| 11. S3 · SQLite FULL | 55.538 | 18.006 | 29.784 | 53.482 | 54.699 | 0 | yes |
| 12. Kafka · Valkey RAM | 22.081 | 45.288 | 7.843 | 21.019 | 21.878 | 0 | yes |
| 13. Kafka · Fjall | 25.999 | 38.464 | 12.797 | 24.755 | 25.974 | 0 | yes |
| 14. JVM | 41.758 | 23.948 | 23.302 | 40.354 | 40.852 | 33 | no |
| 15. Kafka · Offsets | 21.169 | 47.240 | 7.228 | 20.482 | 21.099 | 0 | yes |
| 16. Kafka · Valkey AOF | 27.832 | 35.930 | 9.999 | 26.716 | 27.682 | 0 | yes |
| 17. Kafka · SQLite FULL | 24.247 | 41.242 | 7.838 | 22.864 | 23.968 | 0 | yes |
| 18. Kafka · Offsets | 22.189 | 45.067 | 8.900 | 21.503 | 21.861 | 0 | yes |
| 19. Kafka · SQLite FULL | 25.460 | 39.277 | 11.603 | 24.615 | 25.199 | 0 | yes |
| 20. Kafka · Fjall | 25.305 | 39.518 | 12.298 | 24.418 | 25.175 | 0 | yes |
| 21. Kafka · Valkey AOF | 31.771 | 31.475 | 15.804 | 29.730 | 31.480 | 0 | yes |
| 22. JVM | 36.799 | 27.175 | 17.952 | 36.380 | 36.446 | 48 | no |
| 23. Kafka · Valkey RAM | 22.030 | 45.393 | 8.269 | 21.148 | 21.942 | 0 | yes |

## Early JVM readings

An error is considered if there is a mismatch in size or SHA-256. The prefix is verified by independently generating the first N bytes of the reference and comparing it with the observed hash. Reobservation means changing metadata or the reappearance of a previously checked name. This alone does not prove file reprocessing.

| Number | Incorrect readings | Prefix matches | Names | Later fixed | Repeated observations | Last SHA-256 hashes matched |
|---|---:|---:|---:|---:|---:|---:|
| 1 | 53 | 53 | 52 | 52 | 6 | 1000 |
| 14 | 47 | 47 | 33 | 33 | 2 | 1000 |
| 22 | 60 | 60 | 48 | 48 | 5 | 1000 |

## Customer resources

CPU time in seconds, memory and bytes in MiB. O denotes sender, P denotes receiver. RSS and memory cgroup are presented as separate peaks for each role, including warm-up. The cgroup counter also includes the file cache. TX traffic from sender and RX traffic from receiver is measured on container interfaces excluding loopback. Unix sockets for Valkey are not included. The record is taken from write_bytes of two processes. CPU, network, and disk bytes are calculated as the difference between snapshots before file delivery and after additional observation.

| Client | Total CPU | CPU sender | CPU receiver | RSS sender | RSS receiver | cgroup sender | cgroup receiver | Entry | TX sender | RX receiver |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1. JVM | 47.111 | 34.577 | 12.533 | 538.691 | 625.000 | 1550.500 | 2048.215 | 4000.648 | 1351.153 | 1353.133 |
| 2. Kafka · SQLite FULL | 10.744 | 5.128 | 5.615 | 24.680 | 58.461 | 18.383 | 1074.148 | 1038.543 | 1006.803 | 1012.613 |
| 3. Kafka · Valkey AOF | 10.754 | 4.995 | 5.758 | 25.512 | 55.984 | 16.277 | 1076.008 | 1000.000 | 1006.725 | 1012.259 |
| 4. Kafka · Offsets | 10.359 | 4.950 | 5.410 | 24.484 | 63.625 | 13.457 | 1070.809 | 1000.000 | 1006.737 | 1014.846 |
| 5. Kafka · Valkey RAM | 10.428 | 4.960 | 5.468 | 25.707 | 64.191 | 15.977 | 1071.262 | 1000.000 | 1006.696 | 1015.606 |
| 6. Kafka · Fjall | 10.540 | 5.000 | 5.540 | 27.836 | 65.066 | 17.473 | 1082.199 | 1005.555 | 1006.833 | 1012.652 |
| 7. S3 · Fjall | 12.552 | 4.556 | 7.996 | 64.672 | 49.121 | 50.547 | 1065.484 | 1006.355 | 1007.875 | 1008.897 |
| 8. S3 · Valkey RAM | 12.362 | 4.441 | 7.921 | 59.168 | 44.359 | 44.270 | 1062.188 | 1000.000 | 1007.935 | 1007.889 |
| 9. S3 · Offsets | 12.309 | 4.396 | 7.914 | 57.781 | 45.652 | 44.125 | 1063.066 | 1000.000 | 1006.896 | 1008.440 |
| 10. S3 · Valkey AOF | 12.364 | 4.437 | 7.927 | 65.965 | 44.879 | 51.125 | 1063.762 | 1000.000 | 1008.146 | 1008.881 |
| 11. S3 · SQLite FULL | 13.055 | 4.679 | 8.376 | 60.285 | 45.961 | 51.180 | 1067.113 | 1037.516 | 1008.396 | 1007.993 |
| 12. Kafka · Valkey RAM | 10.388 | 4.958 | 5.430 | 25.355 | 68.340 | 16.191 | 1079.227 | 1000.000 | 1006.710 | 1013.977 |
| 13. Kafka · Fjall | 10.807 | 5.121 | 5.686 | 27.992 | 59.973 | 17.590 | 1080.852 | 1005.520 | 1006.741 | 1012.259 |
| 14. JVM | 50.509 | 37.995 | 12.514 | 410.066 | 822.992 | 1412.844 | 2048.125 | 4000.246 | 1351.298 | 1357.290 |
| 15. Kafka · Offsets | 10.487 | 4.938 | 5.549 | 24.691 | 65.488 | 13.832 | 1074.637 | 1000.000 | 1006.696 | 1013.870 |
| 16. Kafka · Valkey AOF | 10.555 | 4.903 | 5.652 | 25.312 | 58.352 | 15.535 | 1059.902 | 1000.000 | 1006.757 | 1012.510 |
| 17. Kafka · SQLite FULL | 10.947 | 5.059 | 5.888 | 24.883 | 59.496 | 18.605 | 1072.641 | 1037.930 | 1006.746 | 1012.230 |
| 18. Kafka · Offsets | 10.164 | 4.915 | 5.248 | 24.676 | 65.922 | 13.715 | 1076.949 | 1000.000 | 1006.686 | 1018.367 |
| 19. Kafka · SQLite FULL | 10.820 | 5.058 | 5.762 | 24.930 | 57.441 | 18.527 | 1072.949 | 1036.484 | 1006.810 | 1012.216 |
| 20. Kafka · Fjall | 10.647 | 5.121 | 5.526 | 28.094 | 67.402 | 18.031 | 1081.523 | 1005.680 | 1006.746 | 1012.331 |
| 21. Kafka · Valkey AOF | 10.492 | 4.967 | 5.525 | 25.547 | 56.352 | 15.570 | 1068.195 | 1000.000 | 1006.764 | 1012.346 |
| 22. JVM | 46.677 | 34.698 | 11.979 | 521.312 | 678.645 | 1531.441 | 2048.262 | 4000.430 | 1351.176 | 1357.534 |
| 23. Kafka · Valkey RAM | 10.404 | 4.890 | 5.514 | 25.719 | 71.547 | 15.617 | 1078.004 | 1000.000 | 1006.712 | 1015.583 |

## Additionally on external Valkey

The entire server is measured from the start of the observer to the end of receipt verification, including warm-up. Two memory snapshots of the server's cgroup are shown. CPU time is not included in client overhead.

| Client | Interval, s | CPU, s | Hi, MiB | After, MiB |
|---|---:|---:|---:|---:|
| 3. Kafka · Valkey AOF | 32.820 | 0.365 | 14.758 | 19.020 |
| 5. Kafka · Valkey RAM | 25.170 | 0.293 | 20.133 | 22.004 |
| 8. S3 · Valkey RAM | 59.290 | 0.423 | 20.641 | 23.766 |
| 10. S3 · Valkey AOF | 67.960 | 0.542 | 18.398 | 24.773 |
| 12. Kafka · Valkey RAM | 26.540 | 0.302 | 23.551 | 25.320 |
| 16. Kafka · Valkey AOF | 34.860 | 0.363 | 24.406 | 28.555 |
| 21. Kafka · Valkey AOF | 37.930 | 0.366 | 29.102 | 33.930 |
| 23. Kafka · Valkey RAM | 27.770 | 0.278 | 24.770 | 27.047 |

## Franzfer counters

Durations are specified in seconds. Stage execution may overlap or involve journal access. Columns cannot be summed to obtain total time. For JVM, the original JAR without internal stage instrumentation was used.

| Client | Capture | Sender directory syncs | Sender directory sync, s | Journal sender | Journal receiver | Kafka sending | Readiness and intention | Delivery | Commit receiver | PUT | GET |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 2. Kafka · SQLite FULL | 19.113 | 130 | 14.834 | 12.442 | 7.585 | 4.734 | 2.264 | 2.104 | 0.140 | 0 | 0 |
| 3. Kafka · Valkey AOF | 3.453 | 130 | 1.760 | 16.101 | 10.200 | 4.610 | 1.904 | 1.489 | 0.115 | 0 | 0 |
| 4. Kafka · Offsets | 12.357 | 130 | 6.075 | 0.171 | 0.319 | 6.265 | 0.041 | 0.040 | 0.108 | 0 | 0 |
| 5. Kafka · Valkey RAM | 12.609 | 130 | 7.632 | 0.250 | 0.647 | 5.567 | 0.037 | 0.047 | 0.125 | 0 | 0 |
| 6. Kafka · Fjall | 4.268 | 130 | 2.049 | 12.601 | 6.403 | 4.886 | 2.742 | 1.624 | 0.124 | 0 | 0 |
| 7. S3 · Fjall | 4.082 | 130 | 2.298 | 8.521 | 11.069 | 0.430 | 3.638 | 2.750 | 0.244 | 1000 | 1000 |
| 8. S3 · Valkey RAM | 11.069 | 130 | 3.238 | 0.297 | 1.579 | 0.385 | 0.038 | 0.051 | 0.281 | 1000 | 1000 |
| 9. S3 · Offsets | 7.642 | 130 | 3.813 | 0.253 | 0.695 | 0.459 | 0.049 | 0.048 | 0.314 | 1000 | 1000 |
| 10. S3 · Valkey AOF | 5.489 | 130 | 2.861 | 12.458 | 28.448 | 0.433 | 5.564 | 4.630 | 0.343 | 1000 | 1000 |
| 11. S3 · SQLite FULL | 4.084 | 130 | 2.706 | 9.304 | 14.127 | 0.424 | 4.470 | 3.990 | 0.275 | 1000 | 1000 |
| 12. Kafka · Valkey RAM | 13.545 | 130 | 4.527 | 0.268 | 0.731 | 5.628 | 0.033 | 0.041 | 0.100 | 0 | 0 |
| 13. Kafka · Fjall | 4.705 | 130 | 2.695 | 14.684 | 8.683 | 4.682 | 4.241 | 1.869 | 0.130 | 0 | 0 |
| 15. Kafka · Offsets | 12.870 | 130 | 7.761 | 0.170 | 0.322 | 5.670 | 0.038 | 0.040 | 0.128 | 0 | 0 |
| 16. Kafka · Valkey AOF | 3.838 | 130 | 2.096 | 17.118 | 14.202 | 5.076 | 2.312 | 1.703 | 0.133 | 0 | 0 |
| 17. Kafka · SQLite FULL | 3.102 | 130 | 1.377 | 14.588 | 4.840 | 4.711 | 1.685 | 1.263 | 0.107 | 0 | 0 |
| 18. Kafka · Offsets | 13.305 | 130 | 5.770 | 0.161 | 0.369 | 6.687 | 0.036 | 0.036 | 0.102 | 0 | 0 |
| 19. Kafka · SQLite FULL | 4.575 | 130 | 2.865 | 13.773 | 6.271 | 5.146 | 2.174 | 1.461 | 0.124 | 0 | 0 |
| 20. Kafka · Fjall | 4.689 | 130 | 2.234 | 13.614 | 6.493 | 4.900 | 2.082 | 1.581 | 0.133 | 0 | 0 |
| 21. Kafka · Valkey AOF | 5.270 | 130 | 2.582 | 19.190 | 20.068 | 5.573 | 3.628 | 4.276 | 0.146 | 0 | 0 |
| 23. Kafka · Valkey RAM | 13.534 | 130 | 4.143 | 0.233 | 0.723 | 6.263 | 0.032 | 0.040 | 0.099 | 0 | 0 |

## S3 operations

For each operation type, the total duration in nanoseconds is divided by the number of calls and by 1 000 000. Client time is measured. Requests may be executed simultaneously.

| Client | Load group | PUT, ms | HEAD, ms | GET, ms |
|---|---:|---:|---:|---:|
| 7. S3 · Fjall | 63 | 460.137 | 0.925 | 31.752 |
| 8. S3 · Valkey RAM | 63 | 576.136 | 0.897 | 30.907 |
| 9. S3 · Offsets | 63 | 635.814 | 0.985 | 29.162 |
| 10. S3 · Valkey AOF | 63 | 614.608 | 0.933 | 27.310 |
| 11. S3 · SQLite FULL | 63 | 556.341 | 0.920 | 30.976 |
