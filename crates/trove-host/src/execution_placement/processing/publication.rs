use super::*;
use trove_management::placement::PublishedFile;
use weft_core::{
    files::FileReader,
    items::{GetItem, LocalFileStatus},
};
use weft_ingest::{JobRecord, JobState, SubmitJob};

impl Processor {
    pub(super) async fn publication(
        &self,
        request: &SubmitJob,
        cancelled_original: bool,
    ) -> Result<PublishedFile> {
        let JobRecord::Full(job) = self.ingest.jobs().query(&request.key).await? else {
            return Err(Error::Evidence("detailed publication is unavailable"));
        };
        if job.request != *request
            || job.request_digest != request.digest()?
            || !(job.state == JobState::Completed
                || cancelled_original && job.state == JobState::Cancelled)
            || job.targets != 1
            || job.published_files != 1
            || request.target_node != self.owner.identity()
        {
            return Err(Error::Evidence(
                "one terminal job with a complete file publication is required",
            ));
        }
        let targets = self.ingest.jobs().targets(&request.key, "", 2).await?;
        let [target] = targets.as_slice() else {
            return Err(Error::Evidence("one actual file target is required"));
        };
        let receipt = target
            .publication
            .as_ref()
            .ok_or(Error::Evidence("publication receipt is missing"))?;
        let file = target
            .intent
            .as_ref()
            .and_then(|value| value.file.clone())
            .ok_or(Error::Evidence("published file is missing"))?;
        let item_id = target
            .item_id
            .clone()
            .ok_or(Error::Evidence("published item is missing"))?;
        if target.source.directory
            || !target.sealed
            || job.root_target.as_ref() != Some(&target.key)
            || job.published_bytes != file.size
            || target.source.size != Some(file.size)
            || receipt.object.item_id != item_id
            || receipt.object.file.as_ref() != Some(&file)
            || receipt.object.source_version != target.source.version
        {
            return Err(Error::Evidence(
                "ingest target publication conflicts with artifact",
            ));
        }
        let state = self
            .owner
            .item_state(request.space.clone())
            .await
            .map_err(rpc)?;
        let published = PublishedFile {
            publication: request.clone(),
            target_key: target.key.clone(),
            target: target.source.clone(),
            item_id,
            file,
            required_applied: state.applied_version,
        };
        published.validate()?;
        self.verify_file(&published).await?;
        // Compaction or replacement during CAS verification cannot be accepted
        // as a fresh detailed publication proof.
        let JobRecord::Full(after) = self.ingest.jobs().query(&request.key).await? else {
            return Err(Error::Evidence("publication compacted during verification"));
        };
        if after.request != job.request || after.state != job.state {
            return Err(Error::Conflict);
        }
        Ok(published)
    }

    pub(super) async fn verify_published(
        &self,
        expected: &PublishedFile,
        cancelled_original: bool,
    ) -> Result<()> {
        let actual = self
            .publication(&expected.publication, cancelled_original)
            .await?;
        // The current causal frontier may advance. Frozen publication identity
        // and bytes must remain exact; never rewrite its original fence.
        if actual.target != expected.target
            || actual.target_key != expected.target_key
            || actual.item_id != expected.item_id
            || actual.file != expected.file
            || !expected.required_applied.iter().all(|required| {
                actual.required_applied.iter().any(|peer| {
                    peer.peer_id == required.peer_id && peer.counter >= required.counter
                })
            })
        {
            return Err(Error::Conflict);
        }
        Ok(())
    }

    pub(super) async fn verify_file(&self, file: &PublishedFile) -> Result<FileReader> {
        let get = GetItem {
            space: file.space().clone(),
            item_id: file.item_id.clone(),
        };
        if self
            .owner
            .item_get_file_meta(get.clone())
            .await
            .map_err(rpc)?
            != file.file
        {
            return Err(Error::Conflict);
        }
        let files = self
            .owner
            .files()
            .map_err(|_| Error::Evidence("same-owner CAS is unavailable"))?;
        let reader = files
            .open_reader(&file.file.hash)
            .await
            .map_err(|error| Error::Ingest(weft_ingest::Error::Cas(Arc::new(error))))?;
        if reader.manifest().hash != file.file.hash || reader.manifest().size != file.file.size {
            return Err(Error::Conflict);
        }
        files
            .ready_path(&file.file.hash)
            .await
            .map_err(|error| Error::Ingest(weft_ingest::Error::Cas(Arc::new(error))))?;
        let local = self
            .owner
            .item_file_state(file.space().clone(), file.item_id.clone())
            .await
            .map_err(rpc)?;
        if local.hash != file.file.hash
            || local.status != LocalFileStatus::Ready
            || local.verified_bytes != file.file.size
            || self.owner.item_get_file_meta(get).await.map_err(rpc)? != file.file
        {
            return Err(Error::Evidence("exact local published bytes are not Ready"));
        }
        Ok(reader)
    }
}
