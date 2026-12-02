use super::*;
use crate::account_inventory as inventory;
use inventory::{Action, BillingReview, BillingUpdate, CancellationReceipt, CancellationState};
use wire::{AccountAccess, InventoryAction, InventoryRequest, InventoryResult};

impl Management {
    pub async fn account_inventory(
        &self,
        input: inventory::Command,
    ) -> std::result::Result<inventory::Reply, Failure> {
        let result = || {
            let fingerprint = wire::digest(&input)?;
            self.external_admit(
                input.command_id,
                None,
                fingerprint,
                Command::AccountInventory(Box::new(input.action)),
            )
        };
        match result()
            .map_err(|error| Failure::record(error, "account_inventory_admit"))?
            .await?
        {
            Reply::AccountInventory(value) => *value,
            _ => Err(Failure::record(Error::Schema, "account_inventory_reply")),
        }
    }
}

struct Session {
    access: AccountAccess,
    credentials: store::CredentialSnapshot,
    client: Client,
}

impl Worker {
    pub(super) async fn account_inventory(
        &self,
        id: Uuid,
        fingerprint: wire::Digest,
        action: Action,
    ) -> Result<inventory::Reply> {
        use inventory::Reply as R;
        match action {
            Action::Describe { account_id } => {
                let session = self.inventory_session(account_id).await?;
                Ok(R::Capabilities(session.client.descriptor().clone()))
            }
            Action::Refresh {
                account_id,
                collection,
                page_size,
                route,
            } => {
                Box::pin(self.refresh(id, fingerprint, account_id, &collection, page_size, &route))
                    .await
                    .map(R::Batch)
            }
            Action::Candidates {
                account_id,
                collection,
                rows,
            } => self
                .candidates(id, fingerprint, account_id, &collection, rows)
                .await
                .map(R::Batch),
            Action::GetBatch { batch_id } => {
                self.store.inventory_batch(batch_id).await.map(R::Batch)
            }
            Action::Apply {
                batch_id,
                base_revision,
            } => self
                .store
                .apply_inventory(batch_id, base_revision)
                .await
                .map(R::Batch),
            Action::List {
                account_id,
                collection,
                after,
                limit,
            } => self
                .store
                .list_inventory(account_id, &collection, after, limit)
                .await
                .map(R::Observations),
            Action::ReviewCancellation {
                account_id,
                key,
                route,
            } => self
                .review_cancellation(id, account_id, key, route)
                .await
                .map(R::Cancellation),
            Action::ConfirmCancellation {
                preview_id,
                digest,
                reason,
            } => Box::pin(self.confirm_cancellation(id, fingerprint, preview_id, &digest, reason))
                .await
                .map(R::Cancellation),
            Action::VerifyCancellation { preview_id, route } => {
                let review = self.store.billing_review(preview_id).await?;
                Box::pin(self.verify_cancellation(review, &route))
                    .await
                    .map(R::Cancellation)
            }
            Action::GetCancellation { preview_id } => self
                .store
                .billing_review(preview_id)
                .await
                .map(|value| R::Cancellation(value.receipt)),
        }
    }

    async fn inventory_session(&self, id: Uuid) -> Result<Session> {
        let (account, credentials) = self.store.inventory_account(id).await?;
        let client = self.client(&account.provider).await?;
        let descriptor = client.descriptor();
        descriptor.capability(wire::Capability::AccountInventory)?;
        let access = AccountAccess {
            provider: descriptor.provider.clone(),
            account: wire::RecordRef {
                id,
                revision: credentials.account_revision,
            },
            credential_revision: credentials.credential_revision,
            remote_account: wire::TypedRef {
                format: descriptor.account_format.clone(),
                key: account.remote_id,
            },
        };
        Ok(Session {
            access,
            credentials,
            client,
        })
    }

    async fn prepare_inventory(
        &self,
        session: &Session,
        route: &RouteChoice,
    ) -> Result<(Attempt, Vec<u8>, RoutePermit)> {
        let attempt = Attempt::new(Uuid::now_v7().to_string(), 1)?;
        attempt.bind_account_ref(Some(&session.access.account.id.to_string()))?;
        let (context, permit) = self
            .route_context(
                &session.access.provider.provider_id,
                store::json_context(&session.credentials.payload)?,
                route,
                attempt.invocation(),
                self.cancel.clone(),
            )
            .await?;
        Ok((attempt, context, permit))
    }

    async fn verify_session(&self, session: &Session, permit: &RoutePermit) -> Result<()> {
        if self.cancel.is_cancelled() || permit.cancellation().is_cancelled() {
            return Err(Error::Closed);
        }
        let (current, credentials) = self
            .store
            .inventory_account(session.access.account.id)
            .await?;
        if credentials != session.credentials
            || current.remote_id != session.access.remote_account.key
        {
            return Err(Error::Conflict);
        }
        Ok(())
    }

    async fn observe_inventory(
        &self,
        session: &Session,
        action: InventoryAction,
        route: &RouteChoice,
    ) -> Result<InventoryResult> {
        let (attempt, context, permit) = self.prepare_inventory(session, route).await?;
        let result = async {
            self.verify_session(session, &permit).await?;
            let response = self
                .call(
                    &attempt,
                    &permit,
                    session.client.account_inventory(
                        &attempt,
                        InventoryRequest {
                            access: session.access.clone(),
                            action,
                        },
                        context,
                        Duration::from_secs(30),
                    ),
                )
                .await?;
            self.verify_session(session, &permit).await?;
            Ok(response.result)
        }
        .await;
        Error::combine(result, permit.release().await.map_err(Error::from))
    }

    async fn refresh(
        &self,
        id: Uuid,
        fingerprint: wire::Digest,
        account_id: Uuid,
        collection: &str,
        limit: u32,
        route: &RouteChoice,
    ) -> Result<inventory::BatchReceipt> {
        inventory::collection_id(collection)?;
        let session = self.inventory_session(account_id).await?;
        let action = InventoryAction::Page {
            collection: collection.into(),
            after: None,
            limit,
        };
        wire::validate_request(
            &wire::Request::AccountInventory(InventoryRequest {
                access: session.access.clone(),
                action,
            }),
            session.client.descriptor(),
        )?;
        let (existing, start) = self
            .store
            .begin_inventory(id, fingerprint, &session.access, collection)
            .await?;
        if !start {
            return Ok(existing);
        }
        let result = self
            .read_inventory_pages(id, &session, collection, limit, route)
            .await;
        match result {
            Ok(complete) => self.store.seal_inventory(id, complete, None).await,
            Err(error) => {
                self.store
                    .seal_inventory(id, false, Some(error.code().as_str()))
                    .await
            }
        }
    }

    async fn read_inventory_pages(
        &self,
        id: Uuid,
        session: &Session,
        collection: &str,
        limit: u32,
        route: &RouteChoice,
    ) -> Result<bool> {
        let mut after = None;
        let mut proof = None;
        let mut cursors = std::collections::BTreeSet::new();
        loop {
            let page = self
                .observe_inventory(
                    session,
                    InventoryAction::Page {
                        collection: collection.into(),
                        after: after.clone(),
                        limit,
                    },
                    route,
                )
                .await?;
            let InventoryResult::Page(page) = page else {
                return Err(Error::Schema);
            };
            if after.is_none() {
                proof = page.snapshot;
            } else if page.snapshot != proof {
                return Err(Error::Conflict);
            }
            if let Some(next) = &page.next
                && !cursors.insert(next.clone())
            {
                return Err(Error::Conflict);
            }
            self.store
                .stage_inventory_page(id, &session.access, page.rows)
                .await?;
            if page.next.is_none() {
                return Ok(proof.is_some());
            }
            after = page.next;
        }
    }

    async fn candidates(
        &self,
        id: Uuid,
        fingerprint: wire::Digest,
        account_id: Uuid,
        collection: &str,
        rows: Vec<wire::InventoryObservation>,
    ) -> Result<inventory::BatchReceipt> {
        if rows.len() > wire::MAX_PAGE_ROWS {
            return Err(Error::Capacity);
        }
        let session = self.inventory_session(account_id).await?;
        let spec = session
            .client
            .descriptor()
            .capability(wire::Capability::AccountInventory)?;
        let wire::CapabilitySpec::AccountInventory { collections, .. } = spec else {
            return Err(Error::Schema);
        };
        if !collections
            .iter()
            .any(|entry| entry.id == collection && entry.mode == wire::InventoryMode::CandidateOnly)
        {
            return Err(Error::Invalid("candidate-only collection required"));
        }
        for row in &rows {
            if !matches!(row, wire::InventoryObservation::Follow { .. }) {
                return Err(Error::Invalid(
                    "candidates require public target identities",
                ));
            }
            wire::validate_inventory_observation(row, spec)?;
        }
        let (existing, start) = self
            .store
            .begin_inventory(id, fingerprint, &session.access, collection)
            .await?;
        if !start {
            return Ok(existing);
        }
        self.store
            .stage_inventory_page(id, &session.access, rows)
            .await?;
        self.store.seal_inventory(id, false, None).await
    }

    async fn review_cancellation(
        &self,
        id: Uuid,
        account_id: Uuid,
        key: wire::MembershipKey,
        route: RouteChoice,
    ) -> Result<CancellationReceipt> {
        match self.store.billing_review(id).await {
            Ok(review) => {
                if review.access.account.id != account_id
                    || review.route != route
                    || review.receipt.terms.membership.key != key
                {
                    return Err(Error::Conflict);
                }
                return Ok(review.receipt);
            }
            Err(Error::NotFound) => {}
            Err(error) => return Err(error),
        }
        let session = self.inventory_session(account_id).await?;
        let result = self
            .observe_inventory(&session, InventoryAction::Review { key }, &route)
            .await?;
        let InventoryResult::Review(terms) = result else {
            return Err(Error::Schema);
        };
        let terms = terms.ok_or(Error::NotFound)?;
        let digest = wire::digest(&(
            "account_cancellation_v1",
            id,
            &session.access,
            &route,
            &terms,
        ))?
        .to_hex();
        self.store
            .save_billing_review(BillingReview {
                access: session.access,
                route,
                confirm: None,
                receipt: CancellationReceipt {
                    preview_id: id,
                    account_id,
                    digest,
                    terms,
                    confirmed_at_ms: None,
                    state: CancellationState::Reviewed,
                    verified: None,
                },
            })
            .await
    }

    async fn confirm_cancellation(
        &self,
        id: Uuid,
        fingerprint: wire::Digest,
        preview_id: Uuid,
        digest: &str,
        reason: Option<String>,
    ) -> Result<CancellationReceipt> {
        let review = self.store.billing_review(preview_id).await?;
        if review.receipt.digest != digest
            || !review.receipt.terms.accepts_reason(reason.as_deref())
        {
            return Err(Error::Conflict);
        }
        if let Some((original, saved)) = review.confirm {
            if original == id && saved != fingerprint {
                return Err(Error::Conflict);
            }
            let route = review.route.clone();
            return Box::pin(self.verify_cancellation(review, &route)).await;
        }
        let session = self.inventory_session(review.access.account.id).await?;
        if review.access != session.access {
            return Err(Error::Conflict);
        }
        let route = review.route.clone();
        let (attempt, context, permit) = self.prepare_inventory(&session, &route).await?;
        let result = async {
            self.verify_session(&session, &permit).await?;
            let (review, send) = self
                .store
                .fence_billing(preview_id, id, fingerprint, digest, reason.as_deref())
                .await?;
            if !send {
                return Ok(review.receipt);
            }
            let invoked = self
                .call(
                    &attempt,
                    &permit,
                    session.client.account_inventory(
                        &attempt,
                        InventoryRequest {
                            access: session.access.clone(),
                            action: InventoryAction::Cancel {
                                terms: review.receipt.terms.clone(),
                                reason,
                            },
                        },
                        context,
                        Duration::from_secs(30),
                    ),
                )
                .await;
            match invoked {
                Ok(response)
                    if response.result
                        == InventoryResult::Cancel(
                            wire::CancellationDispatch::TermsChangedBeforeSend,
                        ) =>
                {
                    self.store
                        .update_billing(
                            preview_id,
                            &session.access,
                            BillingUpdate::ChangedBeforeSend,
                        )
                        .await
                }
                Ok(_) => Ok(review.receipt),
                Err(error) => {
                    let _ = Failure::record(error, "account_cancellation_observation");
                    Ok(review.receipt)
                }
            }
        }
        .await;
        Error::combine(result, permit.release().await.map_err(Error::from))
    }

    async fn verify_cancellation(
        &self,
        review: BillingReview,
        route: &RouteChoice,
    ) -> Result<CancellationReceipt> {
        if review.receipt.state != CancellationState::PendingVerification {
            return Ok(review.receipt);
        }
        let session = self.inventory_session(review.access.account.id).await?;
        if session.access.provider != review.access.provider
            || session.access.remote_account != review.access.remote_account
        {
            return Err(Error::Conflict);
        }
        let result = self
            .observe_inventory(
                &session,
                InventoryAction::Verify {
                    key: review.receipt.terms.membership.key.clone(),
                },
                route,
            )
            .await?;
        let InventoryResult::Verify(result) = result else {
            return Err(Error::Schema);
        };
        Box::pin(self.store.update_billing(
            review.receipt.preview_id,
            &session.access,
            BillingUpdate::Verified(result),
        ))
        .await
    }
}
