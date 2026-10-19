//! Public HTML queries share the browser route, redirect and cancellation owner.

use scraper::{Html, Selector};
use trove_browser_contract::{
    http_url,
    metadata::{ACTION, PageMetadata, PageMetadataRequest, TitleSource},
};
use trove_plugin_metadata::normalize_title;
use url::Url;
use weft_plugin_sdk::{
    ActionRequest, ActionResponse, Call, ConnectError, check_action_request, check_action_response,
    check_echo,
};

use crate::{
    context::contract_error,
    transport::{BrowserHttp, status_error},
};

pub const MAX_HTML_BYTES: usize = 2 * 1024 * 1024;
pub type UrlValidator<'a> = dyn Fn(&Url) -> Result<(), ConnectError> + Send + Sync + 'a;

pub struct HtmlPage {
    pub url: Url,
    pub bytes: Vec<u8>,
}

/// Open Graph takes precedence over the document title. A page without either
/// usable value stays untitled; adapters choose their own media fallback names.
pub fn extract_title(document: &Html) -> Result<Option<(String, TitleSource)>, ConnectError> {
    let og = Selector::parse("meta[property='og:title']")
        .map_err(|_| ConnectError::internal("invalid metadata selector"))?;
    if let Some(title) = document
        .select(&og)
        .next()
        .and_then(|element| element.value().attr("content"))
        .and_then(normalize_title)
    {
        return Ok(Some((title, TitleSource::OpenGraph)));
    }
    let title =
        Selector::parse("title").map_err(|_| ConnectError::internal("invalid title selector"))?;
    Ok(document
        .select(&title)
        .next()
        .and_then(|element| normalize_title(&element.text().collect::<String>()))
        .map(|title| (title, TitleSource::Document)))
}

pub fn title_from_html(bytes: &[u8]) -> Result<Option<(String, TitleSource)>, ConnectError> {
    if bytes.len() > MAX_HTML_BYTES {
        return Err(ConnectError::resource_exhausted("page HTML exceeds 2 MiB"));
    }
    let html = std::str::from_utf8(bytes)
        .map_err(|_| ConnectError::data_loss("invalid page HTML encoding"))?;
    extract_title(&Html::parse_document(html))
}

/// Generic public-page Action. Site adapters can fetch the same HTML and add a
/// source key only after validating the site's own identity evidence.
pub async fn query(
    call: Call,
    request: ActionRequest,
    provider: &str,
    validate_url: &UrlValidator<'_>,
) -> Result<ActionResponse, ConnectError> {
    let input = parse_request(&call, &request)?;
    let http = BrowserHttp::for_query(&request.context, &call, provider)?;
    let url = http_url(&input.url).map_err(contract_error)?;
    let page = fetch_page(&http, &url, validate_url).await?;
    let (title, title_source) = title_from_html(&page.bytes)?
        .ok_or_else(|| ConnectError::not_found("page has no title"))?;
    http.check()?;
    response(
        &call,
        &PageMetadata {
            url: page.url.to_string(),
            title,
            title_source,
            source_key: None,
        },
    )
}

/// Validate the existing SDK Action envelope before any network request.
pub fn parse_request(
    call: &Call,
    request: &ActionRequest,
) -> Result<PageMetadataRequest, ConnectError> {
    check_action_request(request)?;
    if request.action != ACTION {
        return Err(ConnectError::unimplemented(
            "page metadata action unavailable",
        ));
    }
    check_echo(request.invocation.as_option(), &call.invocation)?;
    if call.invocation.lease_id == 0 || call.invocation.instance_id.is_empty() {
        return Err(ConnectError::failed_precondition(
            "page metadata requires an open SDK lease",
        ));
    }
    PageMetadataRequest::parse(&request.payload).map_err(contract_error)
}

/// Encode exactly the public metadata DTO inside the existing Action response.
pub fn response(call: &Call, metadata: &PageMetadata) -> Result<ActionResponse, ConnectError> {
    let response = ActionResponse {
        invocation: call.invocation.clone().into(),
        payload: metadata
            .encode()
            .map_err(|_| ConnectError::data_loss("invalid fetched page metadata"))?,
        ..Default::default()
    };
    check_action_response(&response)?;
    Ok(response)
}

/// Fetch HTML only. The callback constrains the initial URL, every redirect and
/// the final response. No embedded resource or browser credential is requested.
pub async fn fetch_page(
    http: &BrowserHttp,
    url: &Url,
    validate_url: &UrlValidator<'_>,
) -> Result<HtmlPage, ConnectError> {
    let url = http_url(url.as_str()).map_err(contract_error)?;
    let mut response = http.get_page(&url, validate_url).await?;
    if response.status().as_u16() != 200 {
        return Err(match response.status().as_u16() {
            403 => ConnectError::permission_denied("page metadata forbidden by upstream"),
            status => status_error(status),
        });
    }
    validate_url(response.final_url())?;
    {
        let header = |name| {
            response
                .headers()
                .get(name)
                .and_then(|value| value.to_str().ok())
        };
        let content_type = header("content-type")
            .unwrap_or_default()
            .split(';')
            .next()
            .unwrap_or_default()
            .trim();
        if !content_type.eq_ignore_ascii_case("text/html")
            && !content_type.eq_ignore_ascii_case("application/xhtml+xml")
        {
            return Err(ConnectError::failed_precondition(
                "page metadata requires an HTML response",
            ));
        }
        if header("content-encoding").is_some_and(|value| !value.eq_ignore_ascii_case("identity")) {
            return Err(ConnectError::data_loss(
                "page HTML has an unsupported encoding",
            ));
        }
        if let Some(length) = header("content-length") {
            let length = length
                .parse::<u64>()
                .map_err(|_| ConnectError::data_loss("invalid page HTML length"))?;
            if length > MAX_HTML_BYTES as u64 {
                return Err(ConnectError::resource_exhausted("page HTML exceeds 2 MiB"));
            }
        }
    }
    let url = response.final_url().clone();
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await? {
        if bytes.len().saturating_add(chunk.len()) > MAX_HTML_BYTES {
            return Err(ConnectError::resource_exhausted("page HTML exceeds 2 MiB"));
        }
        bytes.extend_from_slice(&chunk);
    }
    http.check()?;
    Ok(HtmlPage { url, bytes })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn html_title_selects_og_then_document_without_inventing_a_title() {
        assert_eq!(
            title_from_html(b"<title>Document title</title><meta property='og:title' content='  Open\n Graph &amp; title  '>").unwrap(),
            Some(("Open Graph & title".into(), TitleSource::OpenGraph)),
        );
        assert_eq!(
            title_from_html(
                b"<meta property='og:title' content=' \t '><title> Document\n title </title>"
            )
            .unwrap(),
            Some(("Document title".into(), TitleSource::Document)),
        );
        assert_eq!(
            title_from_html(b"<title> \t </title><body>Article</body>").unwrap(),
            None
        );
    }

    #[test]
    fn unicode_html_title_fits_the_public_contract() {
        let html = format!(
            "<meta property='og:title' content='{}'>",
            "题🌏".repeat(300)
        );
        let (title, title_source) = title_from_html(html.as_bytes()).unwrap().unwrap();
        assert!(title.chars().count() <= trove_browser_contract::metadata::MAX_TITLE_CHARS);
        let value = PageMetadata {
            url: "https://example.test/page".into(),
            title,
            title_source,
            source_key: None,
        };
        assert_eq!(
            PageMetadata::parse(&value.encode().unwrap()).unwrap(),
            value
        );
    }
}
