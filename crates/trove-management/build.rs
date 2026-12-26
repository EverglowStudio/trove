fn main() {
    let mut types = connectrpc_build::CodeGenConfig::default();
    for message in [
        "AccountResolve",
        "Submit",
        "ListMediaImportsRequest",
        "RequestMediaImportRequest",
        "MediaFeedAdminInput",
        "Page",
        "TrashMember",
        "TrashOrigin",
        "TrashMemberRequest",
        "RecentlyDeletedKey",
        "RecentlyDeletedPage",
        "RestoreMemberRequest",
        "PromoteLocalMemberRequest",
        "PromoteWorkRequest",
        "CatalogAuthorPatch",
        "CatalogTagPatch",
        "PatchCatalogMetadataRequest",
        "EnrichScanRequest",
        "EnrichAccountBinding",
        "EnrichFetchRequest",
        "EnrichPreviewRequest",
        "EnrichResolveDecisionRequest",
        "PromotionArtifactMap",
        "EnrichApplyRequest",
        "EnrichStatusRequest",
        "EnrichCancelRequest",
        "LinkPersonIdentityRequest",
        "UnlinkPersonIdentityRequest",
        "MergePersonsRequest",
        "SetTagAliasRequest",
        "RemoveTagAliasRequest",
        "SetTagParentRequest",
        "RemoveTagParentRequest",
        "ListTagTaxonomyConflictsRequest",
        "SimilarMediaInput",
        "ListSubscriptionProviderGroupsRequest",
        "PaidSubscriptionPreviewRequest",
        "ApplyPaidSubscriptionSyncRequest",
        "ReportDelegatedProgressRequest",
        "RetryJobRequest",
        "RepairProjectionsRequest",
    ] {
        types.message_attributes.push((
            format!(".trove.management.v1.{message}"),
            "#[serde(deny_unknown_fields)]".into(),
        ));
    }
    for field in [
        "Mutation.record",
        "Receipt.record",
        "EnrichFetchRequest.route",
    ] {
        types.field_attributes.push((
            format!(".trove.management.v1.{field}"),
            r#"#[serde(deserialize_with = "crate::proto::strict_message_field")]"#.into(),
        ));
    }
    connectrpc_build::Config::new()
        .files(&["../../proto/trove/management/v1/management.proto"])
        .includes(&["../../proto"])
        .buffa_config(types)
        .generate_json(true)
        .include_file("_connectrpc.rs")
        .compile()
        .expect("generate Trove management protocol");
}
