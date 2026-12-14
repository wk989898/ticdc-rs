fn main() -> Result<(), Box<dyn std::error::Error>> {
    tonic_build::configure().build_server(true).compile_protos(
        &[
            "proto/metapb.proto",
            "proto/keyspacepb.proto",
            "proto/pdpb.proto",
            "proto/google_kms.proto",
            "proto/cdcpb.proto",
            "proto/tikvpb.proto",
            "proto/etcdserverpb.proto",
        ],
        &["proto"],
    )?;
    println!("cargo:rerun-if-changed=proto");
    Ok(())
}
