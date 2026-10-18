fn main() {
    let mut account_query_types = connectrpc_build::CodeGenConfig::default();
    account_query_types.message_attributes.push((
        ".trove.management.v1.AccountResolve".into(),
        "#[serde(deny_unknown_fields)]".into(),
    ));
    connectrpc_build::Config::new()
        .files(&["../../proto/trove/management/v1/management.proto"])
        .includes(&["../../proto"])
        .buffa_config(account_query_types)
        .generate_json(true)
        .include_file("_connectrpc.rs")
        .compile()
        .expect("generate Trove management protocol");
}
