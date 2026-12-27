//! Directory listing and import consent are independent. Never expose the
//! leaf, credentials, ETag or a fetchable URL to the paired controller.
use super::super::{
    Slot,
    manual::{Order, Request},
};
use super::*;
use crate::media_schedule::{
    Claim, ImportCandidate, ImportState, NasRefresh, Release, ReleaseKind, Target, Transfer,
};
use std::collections::BTreeSet;

#[derive(Clone, Serialize, Deserialize)]
pub(in crate::media_schedule::storage) struct Pick {
    pub target: Target,
    pub identity: String,
    pub length: u64,
    pub order: Order,
}

#[derive(Default, Serialize, Deserialize)]
pub(super) struct Imports {
    enabled: bool,
    current: Vec<Pick>,
    // A revoked transfer can only reconcile its original local command.
    // It is never eligible for another network read.
    retired: Vec<Pick>,
}

impl Pick {
    pub fn release(&self) -> Release {
        Release {
            source: SOURCE.to_owned(),
            object: self.identity.clone(),
            revision: self.identity.clone(),
            length: self.length,
            kind: ReleaseKind::Single,
            height: 0,
            simplified_chinese: false,
            subtitle_group: None,
        }
    }

    pub fn matches(&self, claim: &Claim) -> bool {
        claim.expected == Transfer::Missing
            && self.target == claim.target
            && self.release() == claim.release
            && self
                .order
                .publication
                .as_ref()
                .is_none_or(|cmd| cmd == &claim.command)
    }

    fn candidate(&self, state: &State, item: &SubscriptionItem) -> Result<ImportCandidate> {
        let published = state
            .slots
            .get(&self.target.key()?)
            .is_some_and(|s| s.published.is_some());
        Ok(ImportCandidate {
            subscription: item.item_id.clone(),
            title: item.subscription.title.clone(),
            season: self.target.episode.season,
            number: self.target.episode.number,
            edition: self.target.edition.clone(),
            ticket: self.order.ticket.clone(),
            state: if published {
                ImportState::Published
            } else {
                match self.order.request {
                    None => ImportState::Available,
                    Some(Request::Pending) => ImportState::Pending,
                    Some(Request::Failed) => ImportState::Failed,
                }
            },
        })
    }
}

impl Imports {
    fn retire_if_claimed(&mut self, pick: Pick, slots: &BTreeMap<String, Slot>) -> Result<()> {
        if pick.order.request == Some(Request::Pending)
            && slots
                .get(&pick.target.key()?)
                .and_then(|s| s.pending.as_ref())
                .is_some_and(|c| pick.matches(c))
        {
            self.retired.push(pick);
        }
        Ok(())
    }

    fn revoke_tickets(&mut self, slots: &BTreeMap<String, Slot>) -> Result<()> {
        for choice in std::mem::take(&mut self.current) {
            self.retire_if_claimed(choice, slots)?;
        }
        Ok(())
    }

    pub(super) fn disable(&mut self, slots: &BTreeMap<String, Slot>) -> Result<()> {
        self.enabled = false;
        self.revoke_tickets(slots)
    }

    pub(super) fn pending(&self, ticket: &str) -> Result<(&Pick, bool)> {
        let active = self.current.iter().map(|pick| (pick, false));
        let retired = self.retired.iter().map(|pick| (pick, true));
        retired
            .chain(active)
            .find(|(p, r)| {
                (*r || self.enabled)
                    && p.order.ticket == ticket
                    && p.order.request == Some(Request::Pending)
            })
            .ok_or(Error::Disabled)
    }

    pub(super) fn abort(&mut self, ticket: &str) -> Result<()> {
        if let Some(i) = self.retired.iter().position(|p| p.order.ticket == ticket) {
            self.retired.remove(i);
        } else {
            let pick = self
                .current
                .iter_mut()
                .find(|p| p.order.ticket == ticket)
                .ok_or(Error::Conflict)?;
            pick.order.publication = None;
            pick.order.request = Some(Request::Failed);
        }
        Ok(())
    }
}

impl Grant {
    pub(super) fn refresh_imports(
        &mut self,
        index: &DirectoryIndex,
        slots: &BTreeMap<String, Slot>,
        changed: Option<&str>,
    ) -> Result<BTreeSet<String>> {
        let mut revoked = BTreeSet::new();
        if !self.imports.enabled {
            return Ok(revoked);
        }
        let scan = self.scan.as_ref().ok_or(Error::Disabled)?;
        let map = scan.whole_files();
        // Periodic scans may finish while an order is waiting in the NAS
        // queue. A request survives only for this exact release and target.
        let mut pending = std::mem::take(&mut self.imports.current)
            .into_iter()
            .filter(|p| p.order.request == Some(Request::Pending))
            .map(|p| (p.identity.clone(), p))
            .collect::<BTreeMap<_, _>>();
        let mut unique = BTreeSet::new();
        let duplicates = index
            .hits
            .iter()
            .filter(|hit| !unique.insert(&hit.source_id))
            .map(|hit| &hit.source_id)
            .collect::<BTreeSet<_>>();
        for hit in &index.hits {
            let Some(&length) = map.get(hit.source_id.as_str()) else {
                continue;
            };
            if hit.annotation.as_ref().is_some_and(|cut| {
                cut.part != mapping::Part::Episode || cut.start_ms != 0 || cut.end_ms.is_some()
            }) || !(1..=999).contains(&hit.episode.season)
                || !(1..=99_999).contains(&hit.episode.number)
                || !valid_edition(&hit.edition)
                || duplicates.contains(&hit.source_id)
            {
                continue;
            }
            let target = Target {
                episode: hit.episode,
                edition: hit.edition.clone(),
            };
            if changed != Some(hit.source_id.as_str())
                && pending
                    .get(&hit.source_id)
                    .is_some_and(|p| p.target == target && p.length == length)
            {
                self.imports
                    .current
                    .push(pending.remove(&hit.source_id).ok_or(Error::Schema)?);
                continue;
            }
            self.imports.current.push(Pick {
                target,
                identity: hit.source_id.clone(),
                length,
                order: Order::new(),
            });
        }
        for (_, pick) in pending {
            revoked.insert(pick.order.ticket.clone());
            self.imports.retire_if_claimed(pick, slots)?;
        }
        Ok(revoked)
    }

    pub(in crate::media_schedule::storage) fn acknowledge(&mut self, claim: &Claim) {
        self.imports.retired.retain(|p| !p.matches(claim));
        for pick in &mut self.imports.current {
            if pick.target == claim.target {
                pick.order.acknowledge();
            }
        }
    }

    pub(in crate::media_schedule::storage) fn mark_submitting(
        &mut self,
        ticket: &str,
        claim: &Claim,
    ) -> Result<()> {
        let pick = self
            .imports
            .current
            .iter_mut()
            .find(|p| p.order.ticket == ticket)
            .ok_or(Error::Disabled)?;
        if pick.order.request != Some(Request::Pending)
            || pick.order.publication.is_some()
            || !pick.matches(claim)
        {
            return Err(Error::Conflict);
        }
        pick.order.publication = Some(claim.command.clone());
        Ok(())
    }
}

impl MediaSchedule {
    pub async fn set_directory_imports(&self, enabled: bool) -> Result<()> {
        self.change(|state, item, _| {
            self.local_executor(item)?;
            binding(state, item)?;
            let grant = state.directory.as_mut().ok_or(Error::Disabled)?;
            if enabled {
                grant.next_ms.ok_or(Error::Disabled)?;
                if !grant.imports.enabled {
                    grant.imports.enabled = true;
                    if let Some(scan) = &grant.scan {
                        grant.refresh_imports(
                            &scan.resolve(&grant.corrections)?,
                            &state.slots,
                            None,
                        )?;
                    }
                }
            } else {
                grant.imports.disable(&state.slots)?;
            }
            Ok(())
        })
        .await?;
        if !enabled {
            self.store.directory_reads.drain(&self.subscription).await;
        }
        self.store.directory_reads.changed.notify_one();
        Ok(())
    }

    pub(in crate::media_schedule::storage) fn authorized_directory<'a>(
        &self,
        state: &'a State,
        item: &SubscriptionItem,
    ) -> Result<&'a Pick> {
        let grant = binding(state, item)?;
        let ticket = self.import_ticket.as_deref().ok_or(Error::Disabled)?;
        let (pick, retired) = grant.imports.pending(ticket)?;
        if retired || grant.next_ms.is_none() || pick.order.publication.is_some() {
            return Err(Error::Disabled);
        }
        Ok(pick)
    }
}

pub(in crate::media_schedule::storage) fn request(
    state: &mut State,
    item: &SubscriptionItem,
    ticket: &str,
) -> Result<ImportCandidate> {
    let grant = binding(state, item)?;
    if !grant.imports.enabled || grant.next_ms.is_none() {
        return Err(Error::Disabled);
    }
    let i = grant
        .imports
        .current
        .iter()
        .position(|p| p.order.ticket == ticket)
        .ok_or(Error::Disabled)?;
    let pick = &grant.imports.current[i];
    if grant
        .imports
        .retired
        .iter()
        .any(|v| v.target == pick.target)
    {
        return Err(Error::Conflict);
    }
    let mut result = pick.candidate(state, item)?;
    if result.state == ImportState::Available {
        state
            .directory
            .as_mut()
            .ok_or(Error::Disabled)?
            .imports
            .current[i]
            .order
            .request = Some(Request::Pending);
        result.state = ImportState::Pending;
    }
    Ok(result)
}

pub(in crate::media_schedule::storage) async fn candidates(
    store: &ManagementStore,
    workspace: &str,
    result: &mut Vec<ImportCandidate>,
    limit: usize,
) -> Result<()> {
    MediaSchedule::visit_local(store, workspace, SOURCE, |_, state, item, _| {
        let Ok(grant) = binding(state, item) else {
            return Ok(());
        };
        if grant.imports.enabled && grant.next_ms.is_some() {
            for pick in &grant.imports.current {
                if result.len() >= limit {
                    return Err(Error::Capacity);
                }
                result.push(pick.candidate(state, item)?)
            }
        }
        Ok(())
    })
    .await
}

pub(in crate::media_schedule::storage) async fn collect_pending(
    store: &ManagementStore,
    workspace: &str,
    pending: &mut Vec<(String, NasRefresh)>,
) -> Result<()> {
    MediaSchedule::visit_local(store, workspace, SOURCE, |s, state, item, _| {
        let Ok(grant) = binding(state, item) else {
            return Ok(());
        };
        for pick in grant.imports.retired.iter().chain(&grant.imports.current) {
            if pick.order.request == Some(Request::Pending) {
                pending.push((
                    s.subscription.clone(),
                    NasRefresh::DirectoryImport(pick.order.ticket.clone()),
                ));
            }
        }
        Ok(())
    })
    .await
}
