use anyhow::{Result, ensure};
use aws_sdk_s3::{
    Client,
    config::{BehaviorVersion, Credentials, Region},
};
use aws_smithy_http_client::{
    Builder,
    tls::{Provider, TlsContext, TrustStore, rustls_provider::CryptoMode},
};
use std::path::Path;

pub fn client(
    endpoint: &str,
    region: &str,
    ca: &Path,
    access: String,
    secret: String,
) -> Result<Client> {
    let host = endpoint.strip_prefix("https://").unwrap_or("");
    ensure!(
        !host.is_empty()
            && !host.contains(['/', '@', '?', '#', '\\'])
            && !host.chars().any(char::is_whitespace),
        "invalid S3 endpoint"
    );
    ensure!(
        !access.is_empty() && !secret.is_empty(),
        "empty S3 credentials"
    );
    let tls = TlsContext::builder()
        .with_trust_store(TrustStore::empty().with_pem_certificate(std::fs::read(ca)?))
        .build()?;
    let http = Builder::new()
        .tls_provider(Provider::Rustls(CryptoMode::AwsLc))
        .tls_context(tls)
        .build_https();
    let config = aws_sdk_s3::Config::builder()
        .behavior_version(BehaviorVersion::latest())
        .region(Region::new(region.to_owned()))
        .endpoint_url(endpoint)
        .force_path_style(true)
        .credentials_provider(Credentials::new(access, secret, None, None, "franzfer"))
        .http_client(http)
        .build();
    Ok(Client::from_conf(config))
}
