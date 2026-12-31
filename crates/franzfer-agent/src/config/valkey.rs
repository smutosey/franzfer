use super::{Config, JournalBackend};
use anyhow::{Result, ensure};
use franzfer_state::{ValkeyDiscovery, validate_valkey_address};
use serde::{Deserialize, Deserializer, de::Error};

// Missing arrays select standalone mode. Explicit empty lists are invalid,
// including overrides which would silently remove the configured allowlist.
pub(super) fn addresses<'de, D: Deserializer<'de>>(input: D) -> Result<Vec<String>, D::Error> {
    let values = Vec::<String>::deserialize(input)?;
    if values.is_empty() {
        return Err(D::Error::custom("expected a nonempty address list"));
    }
    Ok(values)
}

impl Config {
    pub(crate) fn valkey_discovery<'a>(
        &'a self,
        namespace: &'a str,
        password: Option<&'a str>,
        sentinel_password: Option<&'a str>,
    ) -> ValkeyDiscovery<'a> {
        ValkeyDiscovery {
            seeds: &self.valkey_seeds,
            nodes: &self.valkey_nodes,
            sentinel: self.valkey_sentinel_master.as_deref(),
            sentinel_password,
            password,
            ca: self.valkey_ca.as_deref(),
            namespace,
            aof: self.valkey_aof,
        }
    }

    pub(super) fn validate_valkey(&self) -> Result<()> {
        let discovery = !self.valkey_seeds.is_empty()
            || !self.valkey_nodes.is_empty()
            || self.valkey_sentinel_master.is_some()
            || self.valkey_sentinel_password_env.is_some();
        if self.journal_backend != JournalBackend::Valkey {
            ensure!(
                !discovery
                    && self.valkey_address.is_none()
                    && self.valkey_ca.is_none()
                    && self.valkey_password_env.is_none()
                    && self.valkey_aof,
                "unexpected Valkey configuration"
            );
            return Ok(());
        }
        for name in self
            .valkey_password_env
            .iter()
            .chain(&self.valkey_sentinel_password_env)
        {
            ensure!(
                !name.is_empty()
                    && name.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_')
                    && !name.to_ascii_uppercase().starts_with("FRANZFER__"),
                "invalid Valkey password variable"
            );
        }
        ensure!(
            self.valkey_ca.is_none() || cfg!(feature = "valkey-tls"),
            "rebuild with valkey-tls"
        );
        if let Some(address) = self.valkey_address.as_deref() {
            ensure!(
                !discovery,
                "valkey_address cannot be combined with discovery"
            );
            ensure!(
                address.starts_with("tls://") == self.valkey_ca.is_some(),
                "Valkey TLS requires both tls:// and valkey_ca"
            );
            validate_valkey_address(address)?;
        } else {
            if let Some(ca) = &self.valkey_ca {
                ensure!(
                    ca.is_absolute()
                        && ca.file_name().is_some()
                        && !ca
                            .components()
                            .any(|c| c == std::path::Component::ParentDir),
                    "discovery requires an absolute Valkey CA path without '..'"
                );
            }
            // Offline validation checks the presence of credentials only.
            self.valkey_discovery(
                &self.storage_id,
                self.valkey_password_env.as_deref(),
                self.valkey_sentinel_password_env.as_deref(),
            )
            .validate()?;
        }
        Ok(())
    }
}
