Counters after warm-up until inquiry after receipts. Average = sum / number of calls.
Percentiles and maximums only for trace events that finished after the start of load. Rank = ceiling(p × N). Time without overlap is calculated within each row.
Blank means absence of events. Asterisk means that the number or sum in the trace differ from counters. All delays in ms. Phases between lines may overlap.

| Series / run | Tom | Journal | SHA | Role | Phase | Calls | Average | N traces | p95 | p99 | Max. | Without overlaps |
|---|---|---|---|---|---|---:|---:|---:|---:|---:|---:|---:|
| small-1k / 1-B / benchceaf92b07586096f | — | sqlite | 887f0a15 | gateway | source_sync | 1000 | 6.855 | 1000 | 16.964 | 20.700 | 23.396 | 549.631 |
| small-1k / 1-B / benchceaf92b07586096f | — | sqlite | 887f0a15 | gateway | directory_sync | 68 | 5.527 | 67* | 10.490 | 13.444 | 13.444 | 371.778 |
| small-1k / 1-B / benchceaf92b07586096f | — | sqlite | 887f0a15 | gateway | journal_commit | 252 | 8.806 | 252 | 16.880 | 50.329 | 74.789 | 2219.143 |
| small-1k / 1-B / benchceaf92b07586096f | — | sqlite | 887f0a15 | archive | assembly_sync | 1000 | 13.686 | 1000 | 42.336 | 57.466 | 58.189 | 915.181 |
| small-1k / 1-B / benchceaf92b07586096f | — | sqlite | 887f0a15 | archive | directory_sync | 195 | 9.231 | 194* | 37.091 | 72.144 | 111.506 | 1796.101 |
| small-1k / 1-B / benchceaf92b07586096f | — | sqlite | 887f0a15 | archive | journal_commit | 192 | 10.197 | 192 | 28.866 | 75.389 | 100.657 | 1957.795 |
| small-1k / 1-B / bench6105ca1bb3da0cce | — | sqlite | d86ca613 | gateway | source_sync | 1000 | 7.360 | 1000 | 17.622 | 60.888 | 80.675 | 599.668 |
| small-1k / 1-B / bench6105ca1bb3da0cce | — | sqlite | d86ca613 | gateway | directory_sync | 70 | 5.870 | 69* | 10.862 | 39.322 | 39.322 | 398.956 |
| small-1k / 1-B / bench6105ca1bb3da0cce | — | sqlite | d86ca613 | gateway | journal_commit | 223 | 8.537 | 223 | 16.977 | 58.964 | 74.821 | 1903.801 |
| small-1k / 1-B / bench6105ca1bb3da0cce | — | sqlite | d86ca613 | archive | assembly_sync | 1000 | 13.937 | 1000 | 21.715 | 141.688 | 142.299 | 1027.238 |
| small-1k / 1-B / bench6105ca1bb3da0cce | — | sqlite | d86ca613 | archive | directory_sync | 195 | 8.059 | 194* | 19.841 | 82.035 | 87.104 | 1567.201 |
| small-1k / 1-B / bench6105ca1bb3da0cce | — | sqlite | d86ca613 | archive | journal_commit | 161 | 10.174 | 161 | 27.155 | 59.158 | 69.921 | 1638.094 |
| small-1k / 2-B / bench13796b592790dc32 | — | sqlite | d86ca613 | gateway | source_sync | 1000 | 10.657 | 1000 | 25.731 | 39.326 | 44.360 | 860.034 |
| small-1k / 2-B / bench13796b592790dc32 | — | sqlite | d86ca613 | gateway | directory_sync | 68 | 8.049 | 67* | 13.035 | 107.776 | 107.776 | 543.009 |
| small-1k / 2-B / bench13796b592790dc32 | — | sqlite | d86ca613 | gateway | journal_commit | 229 | 8.376 | 229 | 18.303 | 27.520 | 61.986 | 1918.176 |
| small-1k / 2-B / bench13796b592790dc32 | — | sqlite | d86ca613 | archive | assembly_sync | 1000 | 13.528 | 1000 | 35.853 | 61.201 | 61.654 | 908.454 |
| small-1k / 2-B / bench13796b592790dc32 | — | sqlite | d86ca613 | archive | directory_sync | 195 | 7.565 | 194* | 16.566 | 41.632 | 43.761 | 1470.862 |
| small-1k / 2-B / bench13796b592790dc32 | — | sqlite | d86ca613 | archive | journal_commit | 161 | 9.816 | 161 | 26.020 | 41.053 | 44.289 | 1580.310 |
| small-1k / 1-previous / benchb02469827ba3878d | — | sqlite | 887f0a15 | gateway | source_sync | 1000 | 7.076 | 1000 | 16.068 | 19.154 | 36.142 | 616.156 |
| small-1k / 1-previous / benchb02469827ba3878d | — | sqlite | 887f0a15 | gateway | directory_sync | 68 | 7.265 | 67* | 14.836 | 47.378 | 47.378 | 484.110 |
| small-1k / 1-previous / benchb02469827ba3878d | — | sqlite | 887f0a15 | gateway | journal_commit | 236 | 10.581 | 236 | 35.889 | 49.207 | 69.575 | 2497.060 |
| small-1k / 1-previous / benchb02469827ba3878d | — | sqlite | 887f0a15 | archive | assembly_sync | 1000 | 15.803 | 1000 | 40.565 | 54.693 | 55.122 | 1058.957 |
| small-1k / 1-previous / benchb02469827ba3878d | — | sqlite | 887f0a15 | archive | directory_sync | 195 | 8.366 | 194* | 24.897 | 55.639 | 58.136 | 1627.137 |
| small-1k / 1-previous / benchb02469827ba3878d | — | sqlite | 887f0a15 | archive | journal_commit | 192 | 12.183 | 192 | 36.127 | 70.902 | 81.435 | 2339.110 |
