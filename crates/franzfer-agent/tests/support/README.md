# Two independent groups Franzfer

[The kafka_e2e](../kafka_e2e.rs) scenario launches the gateway, archive, and crypto binaries using a temporary TOML. By default, a **new isolated environment** with empty topics, initialized positions, and a profile from [tests/lab](../../../../tests/lab/) is required. The test stops running if any data or receipt partition has a non-zero upper position without predefined boundaries. The CLI uses constant ACL group names from the environment. Do not run this concurrently with other clients on these topics.

Within the test Linux environment with access to profile names and paths:

```sh
FRANZFER_LAB=/work/.local/lab/e2e/linux.json cargo test --locked -p franzfer-agent --test kafka_e2e -- --ignored --test-threads=1 --nocapture
```

After preparing a standalone clean test environment in auto mode:

```sh
FRANZFER_LAB=/work/.local/lab/hybrid/linux.json FRANZFER_E2E_S3=1 cargo test --locked -p franzfer-agent --features s3 --test kafka_e2e -- --ignored --test-threads=1 --nocapture
```

E2E and hybrid profiles are provided for illustration. The test transmits an empty file, 257 bytes, and 1 MiB + 17 bytes; in hybrid mode, additionally 16 MiB + 1 byte at the 16 MiB threshold. An independent client, via manual partition assignment, verifies actual message bodies, receipt bindings, and confirmed positions without recording positions. After verification, received files are deleted from the temporary directory to simulate import. Re-running the same instances should not re-generate them. The expected result is 3 × 2 = 6 or 4 × 2 = 8 pairs "file — receiver".

By default, the test requires zero initial positions. To reuse a strictly isolated test profile, set `FRANZFER_E2E_STARTS` with a JSON map of topics and positions by section order. For example, `{"franzfer.v1.data.packages":[7]}` means starting at position 7 in the single data section, and at 0 in all other topics. Both upper log bounds and already committed positions in each affected group are verified. The test does not modify initial positions.

For W1 with a real file larger than 4 GiB, failures and delay measurements require separate runs.

After the first delivery, the test address repeats the transfer to `archive`. In Kafka mode, a multi-part file is used, while in auto mode — a reference to the same S3 version. A new `publication_id`, unchanged `transfer_id`, increasing `seq`, a unique new archive receipt, and absence of repeat messages for `crypto` are verified. The number of pairs in `status` must remain the same.
