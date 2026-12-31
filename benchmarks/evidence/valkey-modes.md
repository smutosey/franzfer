# Valkey and SQLite in eight rounds

[Conditions](../valkey-modes.md) · [Measurements](valkey-modes.jsonl)

| Mode | Median, ms | min., ms | Max., ms | Value after stop |
|---|---:|---:|---:|---:|
| sql1 | 1065.474 | 735.014 | 4961.985 | 256 |
| aof1 | 962.274 | 583.506 | 1406.131 | 256 |
| sql32 | 21.755 | 17.914 | 188.637 | 256 |
| aof32 | 21.414 | 18.644 | 81.878 | 256 |
| pipe32 | 25.768 | 17.535 | 73.890 | 256 |
| sql64 | 10.218 | 9.314 | 35.938 | 256 |
| aof64 | 13.931 | 9.359 | 53.027 | 256 |
| pipe64 | 24.951 | 18.336 | 64.879 | 256 |
| ram1 | 9.168 | 8.494 | 10.748 | 0 |
| ram32 | 0.504 | 0.381 | 0.631 | 0 |
| ramPipe32 | 0.521 | 0.430 | 0.611 | 0 |

Median of changes by pairs in one round. Negative values indicate time reduction. Latest comparisons show the cost of synchronous recording.

| Variant | Control | Change | The variant is faster |
|---|---|---:|---:|
| aof1 | sql1 | -11.59% | 6/8 |
| aof32 | sql32 | +2.06% | 4/8 |
| pipe32 | sql32 | -3.13% | 4/8 |
| aof64 | sql64 | +14.94% | 4/8 |
| pipe64 | sql64 | +155.26% | 1/8 |
| pipe32 | aof32 | +21.39% | 4/8 |
| pipe32 | aof1 | -97.03% | 8/8 |
| aof32 | aof1 | -97.14% | 8/8 |
| ram32 | aof32 | -98.00% | 8/8 |
| ramPipe32 | pipe32 | -98.09% | 8/8 |
