# Franzfer · Debian 12 amd64

The Kafka 0.1.0 DEB uses SQLite FULL by default. It includes the `valkey-tls` client feature for connections to an [external Valkey journal](../../docs/state-backends.md).

Run these commands from the repository root on Linux with the [development tools](../../tools/check/Dockerfile) and `dpkg-deb`.

```sh
sh deploy/container/build.sh kafka
sh deploy/linux/build-deb.sh .local/artifacts/kafka/franzfer .local/artifacts/kafka
```

The package installs the binary and systemd unit and creates a system user and working directories. It leaves service startup and journal initialization to the operator. The [sender example](franzfer.toml.example) pairs with the [Windows receiver](../windows/franzfer.toml.example) for a new Kafka route. Both use the standard profile with receipts off. [Monitor retained sender files](../../docs/retention.md#routes-without-receipts). Keep the existing configuration and state when upgrading.

1. Prepare the local volume /srv/franzfer for installation. The exchange and the state directory must reside on the same volume. Applications should have access only to exchange. If necessary, coordinate group and ACL settings with the application owner.
2. Install the selected package using the standard package manager. Copy /usr/share/franzfer/franzfer.toml.example to /etc/franzfer/franzfer.toml and configure one role. Place the CA, certificate, and key for this role in /srv/franzfer/certs. Settings and keys must be readable by the service but not by external users.
3. Check the configuration on behalf of the service. **Only upon the first run of a new route** and with confirmed initial positions, execute `runuser -u franzfer -- /usr/bin/franzfer --config /etc/franzfer/franzfer.toml init` with the required variables. For an established route without a journal, verification and recovery are required.
4. After verifying the journal ownership, run `systemctl enable --now franzfer.service`. For diagnostics, use `systemctl status franzfer.service` and `journalctl -u franzfer.service`.
5. To update, stop the owner, preserve the agreed-upon state, exchange, and settings, verify schema compatibility, then replace the package. Re-init is not permitted. Rollback is only possible to a compatible schema with subsequent output verification.

[Check results](../../docs/validation/tasks/R6.4.md)
