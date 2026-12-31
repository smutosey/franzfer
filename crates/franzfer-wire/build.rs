use std::{env, path::PathBuf};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let protocol = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../protocol");
    let schema = protocol.join("kftp/v1/kftp.proto");
    println!("cargo:rerun-if-changed={}", schema.display());
    let out = PathBuf::from(env::var_os("OUT_DIR").unwrap());
    prost_build::Config::new()
        .protoc_executable(protoc_bin_vendored::protoc_bin_path()?)
        .file_descriptor_set_path(out.join("kftp.bin"))
        .compile_protos(&[schema], &[protocol])?;
    Ok(())
}
