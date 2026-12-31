#![cfg(feature = "s3")]
#[path = "../src/s3/client.rs"]
mod client;
use anyhow::{Context, Result, ensure};
use aws_sdk_s3::{
    primitives::ByteStream,
    types::{CompletedMultipartUpload, CompletedPart},
};
use serde_json::Value;

#[tokio::test]
#[ignore = "explicit disposable S3 lab only"]
async fn probe_s3() -> Result<()> {
    let p: Value = serde_json::from_slice(&std::fs::read(std::env::var("FRANZFER_LAB")?)?)?;
    let get = |key: &str| p[key].as_str().unwrap();
    let make = |role: &str| {
        let a = &p["roles"][role];
        client::client(
            get("endpoint"),
            get("region"),
            get("ca").as_ref(),
            a["access_key"].as_str().unwrap().into(),
            a["secret_key"].as_str().unwrap().into(),
        )
    };
    let writer = make("gateway")?;
    let reader = make("archive")?;
    let cleaner = make("cleanup")?;
    let bucket = get("bucket");
    let key = format!("probe/{}", hex::encode(franzfer_core::new_id()));
    let put = || {
        writer
            .put_object()
            .bucket(bucket)
            .key(&key)
            .if_none_match("*")
            .body(ByteStream::from_static(b"first"))
            .send()
    };
    let first = put().await?.version_id.context("missing version")?;
    ensure!(first != "null" && !first.is_empty());
    let conflict = put().await.unwrap_err();
    ensure!(conflict.raw_response().unwrap().status().as_u16() == 412);
    let multipart = || {
        writer
            .create_multipart_upload()
            .bucket(bucket)
            .key(&key)
            .send()
    };
    let initial = multipart().await?.upload_id.unwrap();
    writer
        .abort_multipart_upload()
        .bucket(bucket)
        .key(&key)
        .upload_id(initial)
        .send()
        .await?;
    let id = multipart().await?.upload_id.unwrap();
    let part = writer
        .upload_part()
        .bucket(bucket)
        .key(&key)
        .upload_id(&id)
        .part_number(1)
        .body(ByteStream::from_static(b"second"))
        .send()
        .await?;
    let list = writer
        .list_parts()
        .bucket(bucket)
        .key(&key)
        .upload_id(&id)
        .send()
        .await?;
    ensure!(list.parts().len() == 1);
    let complete = || {
        writer
            .complete_multipart_upload()
            .bucket(bucket)
            .key(&key)
            .upload_id(&id)
            .multipart_upload(
                CompletedMultipartUpload::builder()
                    .parts(
                        CompletedPart::builder()
                            .part_number(1)
                            .set_e_tag(part.e_tag.clone())
                            .build(),
                    )
                    .build(),
            )
    };
    let conflict = complete().if_none_match("*").send().await.unwrap_err();
    ensure!(conflict.raw_response().unwrap().status().as_u16() == 412);
    let second = complete().send().await?.version_id.unwrap();
    ensure!(first != second);
    let head = reader
        .head_object()
        .bucket(bucket)
        .key(&key)
        .version_id(&first)
        .send()
        .await?;
    ensure!(head.content_length() == Some(5));
    let bytes = reader
        .get_object()
        .bucket(bucket)
        .key(&key)
        .version_id(&first)
        .send()
        .await?
        .body
        .collect()
        .await?
        .into_bytes();
    ensure!(bytes.as_ref() == b"first");
    for version in [first, second] {
        cleaner
            .delete_object()
            .bucket(bucket)
            .key(&key)
            .version_id(version)
            .send()
            .await?;
    }
    Ok(())
}
