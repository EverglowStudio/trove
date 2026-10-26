//! A standalone HTTP directory provider using only the public Weft plugin SDK.

#[cfg(not(unix))]
compile_error!("this example requires the SDK's native Unix process transport");

mod http;
mod model;
mod read;

use std::collections::HashSet;

use http::Session;
use model::{Cursor, Entry, Page, validate_id};
use weft_plugin_sdk::{
    Call, ConnectError, DiscoverRequest, DiscoverResponse, MAX_PAGE_RECORDS, Manifest,
    PROTOCOL_VERSION, Plugin, PluginStream, ReadRequest, ResolveRequest, ResolveResponse,
    check_control, check_page,
};

pub const PLUGIN_ID: &str = "example.http-directory";
pub const ARTIFACT: &str = env!(
    "WEFT_EXTERNAL_EXAMPLE_ARTIFACT",
    "set WEFT_EXTERNAL_EXAMPLE_ARTIFACT to an immutable build identifier"
);

pub struct HttpDirectory;

impl Plugin for HttpDirectory {
    fn manifest(&self) -> Manifest {
        Manifest {
            protocol_version: PROTOCOL_VERSION,
            plugin_id: PLUGIN_ID.into(),
            artifact: ARTIFACT.into(),
            capabilities: vec!["discover".into(), "resolve".into(), "read".into()],
            ..Default::default()
        }
    }

    async fn discover(
        &self,
        call: Call,
        request: DiscoverRequest,
    ) -> Result<DiscoverResponse, ConnectError> {
        check_control(&request)?;
        validate_id(&request.target)?;
        if request.page_size == 0 || request.page_size as usize > MAX_PAGE_RECORDS {
            return Err(ConnectError::invalid_argument(
                "page size must be in 1..=128",
            ));
        }
        let session = Session::new(&request.context, &call)?;
        let previous = Cursor::decode(&request, session.base.as_str())?;
        let mut url = session.url(&["directories", &request.target, "entries"])?;
        {
            let mut query = url.query_pairs_mut();
            query.append_pair("limit", &request.page_size.to_string());
            if let Some(token) = &previous {
                query.append_pair("cursor", token);
            }
        }
        let page: Page = session.json(url).await?;
        if page.entries.len() > request.page_size as usize {
            return Err(ConnectError::resource_exhausted(
                "directory page exceeds requested limit",
            ));
        }
        let next_cursor = Cursor::encode(&request, session.base.as_str(), &page, previous)?;
        let mut ids = HashSet::new();
        let mut targets = Vec::with_capacity(page.entries.len());
        for entry in page.entries {
            if !ids.insert(entry.id.clone()) {
                return Err(ConnectError::data_loss(
                    "duplicate identity in directory page",
                ));
            }
            targets.push(entry.target()?);
        }
        let response = DiscoverResponse {
            invocation: call.invocation.into(),
            targets,
            next_cursor,
            ..Default::default()
        };
        check_page(&response, request.page_size)?;
        Ok(response)
    }

    async fn resolve(
        &self,
        call: Call,
        request: ResolveRequest,
    ) -> Result<ResolveResponse, ConnectError> {
        check_control(&request)?;
        validate_id(&request.target)?;
        let session = Session::new(&request.context, &call)?;
        let entry: Entry = session
            .json(session.url(&["entries", &request.target])?)
            .await?;
        if entry.id != request.target {
            return Err(ConnectError::data_loss(
                "resolved identity does not match request",
            ));
        }
        let response = ResolveResponse {
            invocation: call.invocation.into(),
            target: entry.target()?.into(),
            ..Default::default()
        };
        check_control(&response)?;
        Ok(response)
    }

    async fn read(&self, call: Call, request: ReadRequest) -> Result<PluginStream, ConnectError> {
        read::read(call, request)
    }
}

#[cfg(test)]
#[path = "../tests/support/route.rs"]
mod route_fixture;
