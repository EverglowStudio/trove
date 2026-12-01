use super::*;
use connectrpc::ErrorCode;
use trove_management::account_private::{
    AcceptBinding, AccountPrivateBinding, GrantReceipt, GrantRequest,
};
use weft_storage::items::ItemSpaceKey;

fn input(value: &impl serde::Serialize) -> PrivateAccountInput {
    PrivateAccountInput {
        private_json: serde_json::to_vec(value).unwrap(),
        ..Default::default()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_issued_grant_alone_cannot_enroll_a_new_account() {
    let source = Harness::open().await;
    let db = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", db.path().join("receiver.db").display());
    let destination = Harness::database(Some(url.clone())).await;
    let issuing = rpc::connect(&source.socket).await.unwrap();
    let account = Account {
        id: id(),
        provider: "management-fixture".into(),
        remote_id: id(),
        label: "synthetic account".into(),
        enabled: true,
        ..Default::default()
    };
    issuing
        .mutate(Mutation {
            command_id: id(),
            record: Some(Record {
                value: Some(record::Value::Account(account.clone().into())),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
        .await
        .unwrap();
    issuing
        .put_credential(CredentialWrite {
            command_id: id(),
            account_id: account.id.clone(),
            context_json: br#"{"credentials":{"token":"synthetic-only"}}"#.to_vec(),
            ..Default::default()
        })
        .await
        .unwrap();
    let destination_id = destination.route_owner.identity().to_owned();
    let grant = issuing
        .issue_private_grant(input(&GrantRequest {
            account_id: account.id.clone(),
            peer_id: destination_id.clone(),
        }))
        .await
        .unwrap()
        .into_owned();
    let grant: GrantReceipt = serde_json::from_slice(&grant.private_json).unwrap();
    assert_eq!(grant.audience, source.route_owner.identity());
    let mut binding = AcceptBinding {
        account: AccountPrivateBinding {
            command_id: id(),
            account_id: account.id.clone(),
            provider: account.provider,
            remote_id: account.remote_id,
            label: "receiver presentation".into(),
            enabled: true,
            expected_account_revision: 0,
        },
        binding_id: id(),
        pair_space: ItemSpaceKey {
            app_id: "trove".into(),
            workspace_id: "private-admission".into(),
        },
        pairing_id: id(),
        expected_remote_node: destination_id.clone(),
        grant,
        expected_binding_revision: 0,
        enabled: true,
    };
    let accepting = rpc::connect(&destination.socket).await.unwrap();
    let wrong_issuer = accepting
        .accept_private_binding(input(&binding))
        .await
        .unwrap_err();
    assert_eq!(wrong_issuer.code, ErrorCode::Aborted);
    binding.expected_remote_node = source.route_owner.identity().to_owned();
    let absent_pair = accepting
        .accept_private_binding(input(&binding))
        .await
        .unwrap_err();
    assert_eq!(absent_pair.code, ErrorCode::NotFound);
    drop(accepting);
    assert!(destination.finish().await.is_none());

    // Open the same on-disk receiver again. Neither rejection may have
    // committed the Account or an enabled Library Pair for the Owner to start.
    let reopened = Harness::database(Some(url)).await;
    assert_eq!(reopened.route_owner.identity(), destination_id);
    let receiving = rpc::connect(&reopened.socket).await.unwrap();
    let missing = receiving
        .get(Key {
            kind: "account".into(),
            id: account.id.clone(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(missing.code, ErrorCode::NotFound);
    assert!(
        reopened
            .platform
            .pairing_restore()
            .await
            .unwrap()
            .is_empty()
    );
    assert!(source.platform.pairing_restore().await.unwrap().is_empty());
    let current = issuing
        .credential_state(AccountKey {
            account_id: account.id,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(current.revision, 1);
    let progress = current.sync.into_option().unwrap();
    assert_eq!(
        (progress.authorized_members, progress.pending_members),
        (1, 1)
    );
    drop(receiving);
    drop(issuing);
    assert!(reopened.finish().await.is_none());
    assert!(source.finish().await.is_none());
}
