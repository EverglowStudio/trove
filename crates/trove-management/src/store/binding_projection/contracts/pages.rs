//! Complete bounded hash results on real temporary SQLite metadata. These
//! fixtures do not authorize a release or claim weft-ingest/CAS publication success.
use super::*;
use crate::placement::PlacementFileObligation;

fn expected_hit(
    binding: &Binding,
    fixed: &FixedArtifact,
    role: PlacementFileRole,
) -> PlacementFileObligation {
    PlacementFileObligation {
        key: fixed.key.clone(),
        placement_digest: binding.placement.as_ref().unwrap().placement_digest.clone(),
        role,
        file: match role {
            PlacementFileRole::Original => fixed.original.clone(),
            PlacementFileRole::Output => fixed.output.clone(),
        },
    }
}

#[tokio::test]
async fn sqlite_complete_roles_include_candidate_and_other_scope_without_exemptions() {
    let (_root, platform, management) = database().await;
    // Insert in reverse order. The candidate sorts first, but cannot hide the
    // other binding even when the caller intends to exempt this exact candidate.
    let other = pending_at(
        &management,
        Processing::Original,
        &uuid::Uuid::from_u128(2).to_string(),
        "other-workspace",
        64,
    )
    .await;
    let candidate = pending_at(
        &management,
        Processing::Original,
        &uuid::Uuid::from_u128(1).to_string(),
        "candidate-workspace",
        32,
    )
    .await;
    let candidate_fixed = original_fixed(&candidate);
    let other_fixed = original_fixed(&other);
    let hash = &candidate_fixed.original.file.hash;
    assert_eq!(hash, &other_fixed.original.file.hash);
    assert_ne!(candidate_fixed.key, other_fixed.key);
    assert_ne!(
        candidate_fixed.original.item_id,
        other_fixed.original.item_id
    );
    assert_ne!(
        candidate_fixed.original.space(),
        other_fixed.original.space()
    );
    assert_ne!(
        candidate_fixed.original.file.size,
        other_fixed.original.file.size
    );
    let tx = management.begin().await.unwrap();
    for (binding, fixed) in [(&other, &other_fixed), (&candidate, &candidate_fixed)] {
        seed_state(
            &tx,
            binding,
            ProcessingState::Fixed {
                artifact: Box::new(fixed.clone()),
            },
        )
        .await;
    }
    for role in [PlacementFileRole::Original, PlacementFileRole::Output] {
        assert_eq!(
            management
                .placement_file_obligations_in_transaction(&tx, hash, role, 2)
                .await
                .unwrap(),
            vec![
                expected_hit(&candidate, &candidate_fixed, role),
                expected_hit(&other, &other_fixed, role),
            ]
        );
        assert!(matches!(
            management
                .placement_file_obligations_in_transaction(&tx, hash, role, 1)
                .await,
            Err(Error::Capacity)
        ));
    }
    tx.rollback().await.unwrap();
    drop(management);
    platform.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_complete_roles_reject_bounds_and_a_bad_nonfirst_row() {
    let (_root, platform, management) = database().await;
    let first = pending_at(
        &management,
        Processing::Original,
        &uuid::Uuid::from_u128(1).to_string(),
        "first-space",
        32,
    )
    .await;
    let second = pending_at(
        &management,
        Processing::Original,
        &uuid::Uuid::from_u128(2).to_string(),
        "second-space",
        32,
    )
    .await;
    let first_fixed = original_fixed(&first);
    let second_fixed = original_fixed(&second);
    let hash = &first_fixed.original.file.hash;
    let tx = management.begin().await.unwrap();
    for role in [PlacementFileRole::Original, PlacementFileRole::Output] {
        for limit in [0, 129, u32::MAX] {
            assert!(matches!(
                management
                    .placement_file_obligations_in_transaction(&tx, hash, role, limit)
                    .await,
                Err(Error::Invalid(_))
            ));
        }
        for limit in [1, 128] {
            assert!(
                management
                    .placement_file_obligations_in_transaction(&tx, hash, role, limit)
                    .await
                    .unwrap()
                    .is_empty()
            );
        }
    }
    for (binding, fixed) in [(&first, &first_fixed), (&second, &second_fixed)] {
        seed_state(
            &tx,
            binding,
            ProcessingState::Fixed {
                artifact: Box::new(fixed.clone()),
            },
        )
        .await;
    }
    let good = binding::Entity::find_by_id(second.request.key.command_id.clone())
        .one(&tx)
        .await
        .unwrap()
        .unwrap();
    tx.commit().await.unwrap();
    for case in 0..4 {
        let tx = management.begin().await.unwrap();
        let mut bad = good.clone().into_active_model();
        match case {
            0 => bad.payload = Set(b"{".to_vec()),
            1 => {
                let mut json: serde_json::Value = serde_json::from_slice(&good.payload).unwrap();
                json["request"]["unknown_field"] = true.into();
                bad.payload = Set(serde_json::to_vec(&json).unwrap());
            }
            // Original queries must decode Output too, rather than validating
            // just the projected role that happened to match the hash.
            2 => bad.output_size = Set(Some(33)),
            3 => bad.digest = Set("b".repeat(64)),
            _ => unreachable!(),
        }
        bad.update(&tx).await.unwrap();
        for role in [PlacementFileRole::Original, PlacementFileRole::Output] {
            assert!(matches!(
                management
                    .placement_file_obligations_in_transaction(&tx, hash, role, 2)
                    .await,
                Err(Error::Schema)
            ));
            // The same bad row is the limit+1 witness here. Capacity refuses
            // the entire result before decoding; no first-row-only success.
            assert!(matches!(
                management
                    .placement_file_obligations_in_transaction(&tx, hash, role, 1)
                    .await,
                Err(Error::Capacity)
            ));
        }
        tx.rollback().await.unwrap();
    }
    let tx = management.begin().await.unwrap();
    for role in [PlacementFileRole::Original, PlacementFileRole::Output] {
        assert_eq!(
            management
                .placement_file_obligations_in_transaction(&tx, hash, role, 2)
                .await
                .unwrap(),
            vec![
                expected_hit(&first, &first_fixed, role),
                expected_hit(&second, &second_fixed, role),
            ]
        );
    }
    tx.rollback().await.unwrap();
    drop(management);
    platform.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_complete_roles_accept_128_and_refuse_129_matches() {
    let (_root, platform, management) = database().await;
    let mut bindings = Vec::new();
    for n in 1..=129 {
        bindings.push(
            pending_at(
                &management,
                Processing::Original,
                &uuid::Uuid::from_u128(n).to_string(),
                &format!("bounded-space-{n}"),
                32,
            )
            .await,
        );
    }
    let fixed: Vec<_> = bindings.iter().map(original_fixed).collect();
    let hash = &fixed[0].original.file.hash;
    let tx = management.begin().await.unwrap();
    for (binding, fixed) in bindings.iter().zip(&fixed).take(128) {
        seed_state(
            &tx,
            binding,
            ProcessingState::Fixed {
                artifact: Box::new(fixed.clone()),
            },
        )
        .await;
    }
    for role in [PlacementFileRole::Original, PlacementFileRole::Output] {
        let hits = management
            .placement_file_obligations_in_transaction(&tx, hash, role, 128)
            .await
            .unwrap();
        assert_eq!(hits.len(), 128);
        let expected: Vec<_> = bindings
            .iter()
            .zip(&fixed)
            .take(128)
            .map(|(binding, fixed)| expected_hit(binding, fixed, role))
            .collect();
        assert_eq!(hits, expected);
        assert!(matches!(
            management
                .placement_file_obligations_in_transaction(&tx, hash, role, 127)
                .await,
            Err(Error::Capacity)
        ));
    }
    seed_state(
        &tx,
        &bindings[128],
        ProcessingState::Fixed {
            artifact: Box::new(fixed[128].clone()),
        },
    )
    .await;
    for role in [PlacementFileRole::Original, PlacementFileRole::Output] {
        assert!(matches!(
            management
                .placement_file_obligations_in_transaction(&tx, hash, role, 128)
                .await,
            Err(Error::Capacity)
        ));
    }
    tx.rollback().await.unwrap();
    drop(management);
    platform.close().await.unwrap();
}
