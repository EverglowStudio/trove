fn main() {
    connectrpc_build::Config::new()
        .files(&["proto/catalog_search.proto"])
        .includes(&["proto"])
        .generate_json(true)
        .include_file("_catalog_search.rs")
        .compile()
        .expect("generate Trove catalog search protocol");
    connectrpc_build::Config::new()
        .files(&["proto/image_preview.proto"])
        .includes(&["proto"])
        .generate_json(true)
        .include_file("_image_preview.rs")
        .compile()
        .expect("generate Trove image preview protocol");
    connectrpc_build::Config::new()
        .files(&["proto/remote_remux.proto"])
        .includes(&["proto"])
        .generate_json(true)
        .include_file("_remote_remux.rs")
        .compile()
        .expect("generate Trove remote remux protocol");
    connectrpc_build::Config::new()
        .files(&["proto/view_query.proto"])
        .includes(&["proto"])
        .generate_json(true)
        .include_file("_view_query.rs")
        .compile()
        .expect("generate Trove view query protocol");
}
