# Franzfer patch to rust-rdkafka 0.40.0

Source archive from the Cargo registry `rdkafka-0.40.0.crate`, SHA-256 `41efe6cce81066ae2e5ece4b64e8eee0602ef0f757506a04c0731c17d9dbd04f`, checked against the original Cargo.lock. This directory contains src, [the MIT license](LICENSE), README and the normalized manifest without examples, tests or dev-dependencies. The workspace patch applies to Windows and Linux.

The only source change is in [Client::new](src/client.rs#L274). The original passed the result of `rd_kafka_queue_get_main(client_ptr)` directly to `rd_kafka_set_log_queue`, leaving an owned handle unreleased. The API in `rdkafka-sys 4.11.1+2.16.0/librdkafka/src/rdkafka.h` documents that a null queue selects the main queue. See `rdkafka_queue.c` at line 1070. We now use that option. No change to Kafka configuration or log forwarding is intended.

The [original Memcheck trace](../../../benchmarks/evidence/sidecar-before-memcheck.log) covers five readers. Remove the patch after verifying the fix upstream, restoring the registry checksum in Cargo.lock and repeating [sidecar memory checks](../../../tests/acceptance/sidecar.py) on the unpatched release. Review the registry version explicitly during dependency updates.
