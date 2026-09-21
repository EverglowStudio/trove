use crate::{Capture, CapturedMedia, Error, http_url};

fn digest(parts: &[&str]) -> String {
    let mut hash = blake3::Hasher::new();
    for part in parts {
        hash.update(&(part.len() as u64).to_le_bytes());
        hash.update(part.as_bytes());
    }
    hash.finalize().to_hex().to_string()
}

pub fn page_id(capture: &Capture) -> Result<String, Error> {
    let normalized = http_url(&capture.page.url)?.to_string();
    let key = capture.page.source_key.as_deref().unwrap_or(&normalized);
    Ok(format!(
        "page:{}",
        digest(&["trove-browser-v1", &capture.provider, key])
    ))
}

pub fn media_id(capture: &Capture, media: &CapturedMedia) -> Result<String, Error> {
    let normalized = http_url(&media.url)?.to_string();
    let key = media.source_key.as_deref().unwrap_or(&normalized);
    Ok(format!(
        "media:{}",
        digest(&["trove-browser-v1", &page_id(capture)?, key])
    ))
}
