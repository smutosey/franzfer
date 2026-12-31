# Sender and receiver resources

[Measurement Conditions](../matched.md) · [Readings before and after](client-usage.jsonl)

One separate run per client line and scenario. CPU in percent of one core, volumes in MiB. The counter window includes the stabilization interval. The duration of the actual transfer is provided separately. Read and write columns relate to the process, network and CPU time relate to the container.

## smoke

| Client | Role | Window, s | CPU, s | CPU, % | RSS peak | Peak cgroup | Reading | Entry | Input | Output | CPU limitation, s | Periods with limitation |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| JVM | Sender | 3.610 | 1.227 | 33.983 | 205.285 | 209.539 | 0.039 | 10.000 | 0.163 | 13.518 | 2.530 | 11 |
| JVM | Receiver | 3.600 | 0.663 | 18.416 | 214.613 | 276.344 | 0.001 | 30.000 | 13.414 | 0.036 | 0.474 | 5 |
| Kafka | Sender | 1.440 | 0.088 | 6.080 | 21.535 | 12.027 | 0.000 | 0.102 | 0.048 | 10.069 | 0.000 | 0 |
| Kafka | Receiver | 1.440 | 0.103 | 7.184 | 37.863 | 47.484 | 0.000 | 20.152 | 10.116 | 0.057 | 0.000 | 0 |
| S3 | Sender | 1.960 | 0.086 | 4.382 | 37.180 | 21.422 | 0.000 | 0.117 | 0.033 | 10.073 | 0.000 | 0 |
| S3 | Receiver | 1.970 | 0.133 | 6.735 | 33.652 | 39.859 | 0.000 | 20.090 | 10.072 | 0.036 | 0.000 | 0 |

* JVM · 3.007 s, verified 10/10, strict check passed.
* Kafka · 0.829 s, verified 10/10, strict check passed.
* S3 · 1.354 s, verified 10/10, strict check passed.

Comparison with the main series. In the cell, the median of the main series and the value of a single measurement are specified separated by a slash, s. Timers for parallel operations overlap.

| Client | Transfer | Sender journal | Receiver journal | Synchronization of receiver directories | Synchronization of output files |
|---|---:|---:|---:|---:|---:|
| JVM | 3.270 / 3.007 | — | — | — | — |
| Kafka | 0.636 / 0.829 | 0.182 / 0.338 | 0.143 / 0.239 | 0.172 / 0.343 | 0.422 / 1.088 |
| S3 | 1.173 / 1.354 | 0.172 / 0.487 | 0.120 / 0.163 | 0.100 / 0.240 | 1.391 / 1.858 |

## small-1k

| Client | Role | Window, s | CPU, s | CPU, % | RSS peak | Peak cgroup | Reading | Entry | Input | Output | CPU limitation, s | Periods with limitation |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| JVM | Sender | 27.600 | 24.300 | 88.044 | 227.480 | 220.988 | 3.935 | 11.734 | 10.822 | 22.557 | 36.254 | 238 |
| JVM | Receiver | 27.590 | 1.390 | 5.037 | 188.438 | 196.461 | 0.022 | 35.172 | 13.301 | 0.071 | 0.000 | 0 |
| Kafka | Sender | 51.710 | 0.990 | 1.914 | 20.309 | 17.809 | 0.000 | 13.824 | 1.485 | 10.829 | 0.000 | 0 |
| Kafka | Receiver | 51.710 | 2.090 | 4.042 | 29.547 | 50.238 | 0.004 | 37.543 | 11.073 | 1.508 | 0.000 | 0 |
| S3 | Sender | 66.440 | 2.076 | 3.124 | 28.910 | 22.641 | 0.164 | 16.113 | 2.091 | 12.127 | 0.000 | 0 |
| S3 | Receiver | 66.390 | 2.863 | 4.312 | 29.152 | 50.336 | 0.332 | 40.445 | 11.577 | 1.946 | 0.000 | 0 |

* JVM · 26.043 s, verified 1000/1000, strict check passed.
* Kafka · 51.055 ms, verified 1000/1000, strict check passed.
* S3 · 65.745 s, verified 1000/1000, strict check passed.

Comparison with the main series. In the cell, the median of the main series and the value of a single measurement are specified separated by a slash, s. Timers for parallel operations overlap.

| Client | Transfer | Sender journal | Receiver journal | Synchronization of receiver directories | Synchronization of output files |
|---|---:|---:|---:|---:|---:|
| JVM | 25.079 / 26.043 | — | — | — | — |
| Kafka | 8.332 / 51.055 | 4.085 / 23.326 | 3.418 / 25.719 | 2.273 / 14.481 | 15.357 / 80.495 |
| S3 | 13.702 / 65.745 | 4.681 / 22.189 | 4.659 / 25.444 | 4.350 / 20.263 | 16.473 / 85.327 |

## many

| Client | Role | Window, s | CPU, s | CPU, % | RSS peak | Peak cgroup | Reading | Entry | Input | Output | CPU limitation, s | Periods with limitation |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| JVM | OOM | — | — | — | — | — | — | — | — | — | — | — |
| Kafka | Sender | 100.000 | 5.364 | 5.364 | 21.930 | 18.934 | 1.070 | 18.367 | 4.680 | 1006.797 | 0.000 | 0 |
| Kafka | Receiver | 100.000 | 9.484 | 9.484 | 70.164 | 640.676 | 10.996 | 2015.660 | 2002.585 | 9.545 | 0.002 | 0 |
| S3 | Sender | 141.930 | 4.986 | 3.513 | 55.125 | 67.777 | 26.859 | 20.125 | 3.306 | 1007.987 | 0.000 | 0 |
| S3 | Receiver | 141.920 | 9.899 | 6.975 | 45.074 | 641.789 | 10.383 | 2018.043 | 1008.036 | 3.606 | 0.486 | 6 |

* JVM · not completed, checked 656/1000, strict check not passed.
* Kafka · 99.364 s, verified 1000/1000, strict check passed.
* S3 · 141.261 s, verified 1000/1000, strict check passed.

Comparison with the main series. In the cell, the median of the main series and the value of a single measurement are specified separated by a slash, s. Timers for parallel operations overlap.

| Client | Transfer | Sender journal | Receiver journal | Synchronization of receiver directories | Synchronization of output files |
|---|---:|---:|---:|---:|---:|
| Kafka | 84.753 / 99.364 | 48.442 / 54.718 | 19.152 / 25.844 | 14.854 / 13.888 | 348.852 / 370.779 |
| S3 | 122.822 / 141.261 | 25.276 / 32.104 | 38.402 / 42.988 | 20.481 / 21.553 | 345.193 / 389.088 |
