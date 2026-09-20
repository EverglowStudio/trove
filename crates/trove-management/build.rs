fn main() {
    connectrpc_build::Config::new()
        .files(&["../../proto/trove/management/v1/management.proto"])
        .includes(&["../../proto"])
        .generate_json(true)
        .include_file("_connectrpc.rs")
        .compile()
        .expect("generate Trove management protocol");
}
