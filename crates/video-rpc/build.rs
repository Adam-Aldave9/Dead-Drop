use std::error::Error;

/// protox reads the schema, so nobody has to install `protoc`.
fn main() -> Result<(), Box<dyn Error>> {
    println!("cargo:rerun-if-changed=proto");
    let schema = protox::compile(["proto/video.proto"], ["proto"])?;
    tonic_prost_build::configure()
        .build_transport(false)
        .bytes(".")
        .compile_fds(schema)?;
    Ok(())
}
