fn main() {
    println!("cargo:rerun-if-changed=proto/writeback.proto");
    connectrpc_build::Config::new()
        .files(&["proto/writeback.proto"])
        .includes(&["proto"])
        .generate_json(true)
        .include_file("p19_writeback.rs")
        .compile()
        .expect("generate Trove writeback receiver protocol");
    // Generate only retention; imported message modules reuse their original crates.
    // P19's existing protocol generation above remains independent.
    connectrpc_build::Config::new()
        .files(&["proto/retention.proto"])
        .includes(&["proto", "../../proto", "../trove-core/proto"])
        .generate_json(true)
        .compile()
        .expect("generate Trove retention control protocol");
}
