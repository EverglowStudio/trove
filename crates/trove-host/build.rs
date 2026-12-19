fn main() {
    println!("cargo:rerun-if-env-changed=TROVE_NAS_BUILD_VARIANT");
    if std::env::var_os("CARGO_FEATURE_NAS").is_some() {
        println!("cargo:rerun-if-changed=proto/nas_rollout.proto");
        connectrpc_build::Config::new()
            .files(&["proto/nas_rollout.proto"])
            .includes(&["proto"])
            .include_file("nas_rollout_modules.rs")
            .compile()
            .expect("generate NAS rollout control protocol");
    }
    println!("cargo:rerun-if-changed=proto/subscription_pull.proto");
    connectrpc_build::Config::new()
        .files(&["proto/subscription_pull.proto"])
        .includes(&["proto"])
        .include_file("subscription_pull_modules.rs")
        .compile()
        .expect("generate subscription pull protocol");
    println!("cargo:rerun-if-changed=proto/processing.proto");
    connectrpc_build::Config::new()
        .files(&["proto/processing.proto"])
        .includes(&["proto"])
        .include_file("processing_modules.rs")
        .compile()
        .expect("generate processing worker protocol");
    println!("cargo:rerun-if-changed=proto/writeback.proto");
    connectrpc_build::Config::new()
        .files(&["proto/writeback.proto"])
        .includes(&["proto"])
        .generate_json(true)
        .include_file("writeback_modules.rs")
        .compile()
        .expect("generate Trove writeback receiver protocol");
    // Generate only retention; imported message modules reuse their original crates.
    // NAS integration's existing protocol generation above remains independent.
    connectrpc_build::Config::new()
        .files(&["proto/retention.proto"])
        .includes(&["proto", "../../proto", "../trove-core/proto"])
        .generate_json(true)
        .compile()
        .expect("generate Trove retention control protocol");
    // Job belongs to Management. Mark it external so buffa skips the orphan
    // From<Job> for Option<finished::Outcome> impl without changing the wire.
    let mut placement_types = connectrpc_build::CodeGenConfig::default();
    placement_types.field_attributes.push((
        ".trove.placement.v1.SubmitRequest.intent".into(),
        r#"#[serde(deserialize_with = "::trove_management::proto::strict_message_field")]"#.into(),
    ));
    placement_types.extern_paths.push((
        ".trove.management.v1.Job".into(),
        "::trove_management::api::Job".into(),
    ));
    connectrpc_build::Config::new()
        .buffa_config(placement_types)
        .files(&["proto/placement.proto"])
        .includes(&["proto", "../../proto", "../trove-core/proto"])
        .generate_json(true)
        .compile()
        .expect("generate Trove placement control protocol");
}
