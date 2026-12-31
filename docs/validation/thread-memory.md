# R8.8 · Where do the 64 bytes `possibly lost` come from?

**For reproduction it is sufficient to have `std::thread::current()` in the main thread.** In the Memcheck reports for [first](../../benchmarks/evidence/sidecar-vg.0.memcheck#L36) and [second](../../benchmarks/evidence/sidecar-vg.1.memcheck), each of the five Franzfer worker processes has one such block remaining. The control process has zero bytes in this category in both runs.

[A separate program](../../tests/acceptance/memory/thread.rs) uses only the Rust standard library. Each variant runs in a new process from a single binary file. In [the report](../../tests/acceptance/memory/thread.memcheck) are listed the binary hash, image versions, rustc 1.101.0, x86_64 Linux GNU, and Valgrind 3.19.0.

| Experience | Main thread operation | `possibly lost` on exit |
|---|---|---|
| [empty](../../tests/acceptance/memory/thread.memcheck#L19) | Read the argument and exit | 0 bytes |
| [current](../../tests/acceptance/memory/thread.memcheck#L40) | Get and release the descriptor of the current thread | 64 bytes, 1 block |
| [ready](../../tests/acceptance/memory/thread.memcheck#L86) | Send and immediately read a message in `sync_channel(1)` | 0 bytes |
| [wait](../../tests/acceptance/memory/thread.memcheck#L107) | Wait for a 1 ms timeout on an empty channel before sending | 64 bytes, 1 block |
| [repeat](../../tests/acceptance/memory/thread.memcheck#L157) | Repeat `wait` 1000 times, each time on a new channel | 64 bytes, 1 block |

In [the waiting stack](../../tests/acceptance/memory/thread.memcheck#L114) and [Franzfer's stack](../../benchmarks/evidence/sidecar-vg.0.memcheck#L36) the segment `Channel::recv → Context::new → init_current → Thread::new_current → Thread::new` coincides. In Franzfer, waiting initiates `Journal::bind_route`. In a standalone program this is done by `recv_timeout`, without journaling, Kafka and Tokio. Between one and a thousand waits, the difference amounted to 64 − 64 = 0 bytes.

In all five runs, `definitely lost` and `indirectly lost` are zero. The script checks `possibly lost` separately, since the option `--errors-for-leak-kinds=definite,indirect` excludes this category from `ERROR SUMMARY`. The data confirms reproducibility of detection and the same remainder at both points. They do not prove a leak per file and do not rule out other causes of memory growth during prolonged operation.

From the project root, you can verify saved results without Docker or reexperience the setup with two local images. [Script](../../tests/acceptance/memory/thread.py) upon repetition uses two one-time containers without network and overwrites `thread.memcheck`.

```sh
python tests/acceptance/memory/thread.py --check
python tests/acceptance/memory/thread.py
```
