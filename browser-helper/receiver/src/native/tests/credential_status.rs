use super::*;
use crate::native::{
    CredentialAuthentication, CredentialBindingStatus, CredentialCollectionState,
    CredentialDelivery, CredentialHostState, CredentialMemberStatus, CredentialPhase,
    CredentialStatusFrame, CredentialStatusSnapshot, CredentialSyncState,
    MAX_CREDENTIAL_WATCH_BINDINGS, MAX_STATUS_BINDINGS, MAX_STATUS_MEMBERS,
    credential_status::StatusAck, wire::NativeMessage,
};
use tokio::sync::watch;

fn snapshot() -> CredentialStatusSnapshot {
    CredentialStatusSnapshot {
        host_state: CredentialHostState::Live,
        failure: None,
        bindings: vec![CredentialBindingStatus {
            binding_id: Uuid::new_v4().to_string(),
            binding_revision: "1".into(),
            account_id: Uuid::new_v4().to_string(),
            account_revision: "1".into(),
            provider: "trove.fixture".into(),
            label: "Synthetic account".into(),
            enabled: true,
            tab_id: 7,
            collection: CredentialCollectionState::Saved,
            collection_error: None,
            saved: true,
            credential_revision: "1".into(),
            phase: CredentialPhase::Ready,
            sync: CredentialSyncState::Pending,
            members: vec![CredentialMemberStatus {
                peer_id: "member-a".into(),
                delivery: CredentialDelivery::Pending,
                current_phase: CredentialPhase::Ready,
                confirmed_revision: None,
            }],
            site_authentication: CredentialAuthentication::Unverified,
        }],
    }
}

async fn display(browser: &mut Browser) -> CredentialStatusFrame {
    let NativeMessage::Status(frame) = browser.message().await else {
        panic!("expected status frame");
    };
    frame.validate(PROFILE1, wire::now().unwrap()).unwrap();
    frame
}

async fn socket(config: &Config) -> UnixStream {
    let mut stream = UnixStream::connect(config.directory.join(format!("{PROFILE1}.sock")))
        .await
        .unwrap();
    let hello: Connected = framing::read(&mut stream, MAX_CONTROL_BYTES)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(hello.browser_id, PROFILE1);
    stream
}

async fn send(stream: &mut UnixStream, frame: &CredentialStatusFrame) -> StatusAck {
    framing::write(stream, frame, MAX_CONTROL_BYTES)
        .await
        .unwrap();
    let ack: StatusAck = tokio::time::timeout(WAIT, framing::read(stream, MAX_CONTROL_BYTES))
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(ack.host_instance_id, frame.host_instance_id);
    assert_eq!(ack.sequence, frame.sequence);
    ack
}

#[test]
fn status_bounds_exact_schema_and_confirmation_identity() {
    let time = wire::now().unwrap();
    let instance = Uuid::new_v4().to_string();
    let frame = snapshot().frame(PROFILE1, &instance, 1, time).unwrap();
    assert_eq!(frame.validate(PROFILE1, time), Ok(()));
    assert_eq!(frame.validate(PROFILE2, time), Err(Error::InvalidRequest));
    assert_eq!(
        frame.validate(PROFILE1, frame.expires_at_ms),
        Err(Error::InvalidRequest)
    );
    let mut invalid = frame.clone();
    invalid.bindings[0].members[0].delivery = CredentialDelivery::Confirmed;
    invalid.bindings[0].members[0].confirmed_revision = Some("2".into());
    assert_eq!(invalid.validate(PROFILE1, time), Err(Error::InvalidRequest));
    invalid.bindings[0].members[0].confirmed_revision = Some("1".into());
    assert_eq!(invalid.validate(PROFILE1, time), Ok(()));
    for revision in ["01", "-1", "9223372036854775808"] {
        invalid.bindings[0].account_revision = revision.into();
        assert_eq!(invalid.validate(PROFILE1, time), Err(Error::InvalidRequest));
    }
    for path in ["frame", "binding", "member"] {
        let mut value = serde_json::to_value(&frame).unwrap();
        let object = match path {
            "frame" => &mut value,
            "binding" => &mut value["bindings"][0],
            _ => &mut value["bindings"][0]["members"][0],
        };
        object["context"] = json!("forbidden");
        assert!(serde_json::from_value::<CredentialStatusFrame>(value).is_err());
    }
    let mut missing = serde_json::to_value(&frame).unwrap();
    missing.as_object_mut().unwrap().remove("failure");
    assert!(serde_json::from_value::<CredentialStatusFrame>(missing).is_err());
    let mut huge = snapshot();
    let template = huge.bindings[0].clone();
    huge.bindings = (0..MAX_STATUS_BINDINGS)
        .map(|_| {
            let mut binding = template.clone();
            binding.binding_id = Uuid::new_v4().to_string();
            binding.account_id = Uuid::new_v4().to_string();
            binding.members = (0..MAX_STATUS_MEMBERS)
                .map(|index| CredentialMemberStatus {
                    peer_id: format!("member-{index}"),
                    ..template.members[0].clone()
                })
                .collect();
            binding
        })
        .collect();
    let bounded = huge.frame(PROFILE1, &instance, 1, time).unwrap();
    assert_eq!(bounded.host_state, CredentialHostState::Unavailable);
    assert!(bounded.bindings.is_empty());
    assert_eq!(
        bounded.failure,
        Some(trove_browser_contract::CredentialRefreshCode::ResourceExhausted)
    );
}

#[test]
fn status_keeps_sixteen_complete_bindings_and_rejects_the_seventeenth() {
    assert_eq!(MAX_STATUS_BINDINGS, 16);
    assert_eq!(MAX_STATUS_BINDINGS, MAX_CREDENTIAL_WATCH_BINDINGS);
    let time = wire::now().unwrap();
    let instance = Uuid::new_v4().to_string();
    let mut status = snapshot();
    let template = status.bindings[0].clone();
    status.bindings = (0..MAX_STATUS_BINDINGS)
        .map(|_| CredentialBindingStatus {
            binding_id: Uuid::new_v4().to_string(),
            account_id: Uuid::new_v4().to_string(),
            ..template.clone()
        })
        .collect();
    let mut frame = status.frame(PROFILE1, &instance, 1, time).unwrap();
    assert_eq!(frame.host_state, CredentialHostState::Live);
    assert_eq!(frame.failure, None);
    assert_eq!(frame.bindings, status.bindings);
    assert_eq!(frame.validate(PROFILE1, time), Ok(()));
    let encoded = serde_json::to_vec(&frame).unwrap();
    assert!(encoded.len() <= MAX_CONTROL_BYTES);
    assert_eq!(
        serde_json::from_slice::<CredentialStatusFrame>(&encoded).unwrap(),
        frame
    );
    frame.bindings.push(template);
    assert_eq!(frame.validate(PROFILE1, time), Err(Error::InvalidRequest));
    status.bindings = frame.bindings;
    let rejected = status.frame(PROFILE1, &instance, 2, time).unwrap();
    assert_eq!(rejected.host_state, CredentialHostState::Unavailable);
    assert!(rejected.bindings.is_empty());
    assert_eq!(
        rejected.failure,
        Some(trove_browser_contract::CredentialRefreshCode::DataLoss)
    );
}

#[tokio::test]
async fn status_publish_uses_no_operation_slot_or_browser_ack_and_flushes_close() {
    let directory = Directory::new();
    let config = directory.config();
    let mut browser = Browser::start(config.clone(), PROFILE1).await;
    assert_eq!(
        display(&mut browser).await.host_state,
        CredentialHostState::Unavailable
    );
    let (updates, mut receiver) = watch::channel(snapshot());
    let stop = CancellationToken::new();
    let owned_stop = stop.clone();
    let client = Client::new(config.clone()).unwrap();
    let task = tokio::spawn(async move {
        client
            .publish_credential_status(PROFILE1, &mut receiver, &owned_stop)
            .await
    });
    let first = display(&mut browser).await;
    assert_eq!(first.host_state, CredentialHostState::Live);
    let request = probe();
    let mut operation = observer(&config, PROFILE1, &request).await;
    assert_eq!(browser.next().await.id(), request.id());
    let mut latest = updates.borrow().clone();
    latest.bindings[0].credential_revision = "2".into();
    updates.send_replace(latest);
    let second = display(&mut browser).await;
    assert_eq!(second.host_instance_id, first.host_instance_id);
    assert!(second.sequence > first.sequence);
    assert_eq!(second.bindings[0].credential_revision, "2");
    // The browser never replies to either status frame, while the original probe
    // still owns its slot and only its actual terminal response completes it.
    browser
        .reply(Reply::error(request.id(), Error::PageNotFound))
        .await;
    error(response(&mut operation).await, Error::PageNotFound);
    stop.cancel();
    let closed = display(&mut browser).await;
    assert_eq!(closed.host_state, CredentialHostState::Closed);
    assert!(closed.bindings.is_empty());
    assert_eq!(
        tokio::time::timeout(WAIT, task).await.unwrap().unwrap(),
        Ok(())
    );
    browser.close(Ok(())).await;
}

#[tokio::test]
async fn status_single_publisher_rejects_old_sequences_and_clears_before_replacement() {
    let directory = Directory::new();
    let config = directory.config();
    let mut browser = Browser::start(config.clone(), PROFILE1).await;
    display(&mut browser).await;
    let mut first = socket(&config).await;
    let instance = Uuid::new_v4().to_string();
    let frame = snapshot()
        .frame(PROFILE1, &instance, 1, wire::now().unwrap())
        .unwrap();
    assert_eq!(send(&mut first, &frame).await.error, None);
    assert_eq!(display(&mut browser).await, frame);
    let mut competing = socket(&config).await;
    let other = snapshot()
        .frame(
            PROFILE1,
            &Uuid::new_v4().to_string(),
            1,
            wire::now().unwrap(),
        )
        .unwrap();
    assert_eq!(send(&mut competing, &other).await.error, Some(Error::Busy));
    drop(competing);
    let mut next = frame.clone();
    next.sequence = 2;
    assert_eq!(send(&mut first, &next).await.error, None);
    assert_eq!(display(&mut browser).await, next); // Rejected owner's EOF cannot clear this owner.
    drop(first);
    let cleared = display(&mut browser).await;
    assert_eq!(cleared.host_instance_id, instance);
    assert_eq!(cleared.sequence, 3);
    assert_eq!(cleared.host_state, CredentialHostState::Unavailable);
    assert!(cleared.bindings.is_empty());
    let mut replacement = socket(&config).await;
    assert_eq!(send(&mut replacement, &other).await.error, None);
    assert_eq!(display(&mut browser).await, other);
    assert_eq!(
        send(&mut replacement, &other).await.error,
        Some(Error::Protocol)
    );
    let rejected = display(&mut browser).await;
    assert_eq!(rejected.host_instance_id, other.host_instance_id);
    assert_eq!(rejected.sequence, 2);
    assert_eq!(rejected.host_state, CredentialHostState::Unavailable);
    drop(replacement);
    browser.close(Ok(())).await;
}
