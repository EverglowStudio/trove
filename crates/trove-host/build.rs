fn main() {
    println!("cargo:rerun-if-changed=proto/writeback.proto");
    connectrpc_build::Config::new()
        .files(&["proto/writeback.proto"])
        .includes(&["proto"])
        .generate_json(true)
        .include_file("p19_writeback.rs")
        .compile()
        .expect("generate Trove writeback receiver protocol");
}
