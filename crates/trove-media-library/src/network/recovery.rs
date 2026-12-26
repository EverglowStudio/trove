use super::*;
use std::io::ErrorKind;
use tokio::time::{Instant, sleep, timeout};

const IDLE: Duration = Duration::from_secs(2);
const RECOVERY: Duration = Duration::from_secs(15);

enum Failure {
    Retry,
    Stop(Error),
}

impl From<Error> for Failure {
    fn from(error: Error) -> Self {
        Self::Stop(error)
    }
}

// Retry only known transport failures. In particular, a TLS, DNS policy,
// framing or decoding error is not transient just because send/chunk failed.
fn classify(error: reqwest::Error) -> Failure {
    use std::error::Error as _;
    let mut cause = error.source();
    while let Some(err) = cause {
        if let Some(io) = err.downcast_ref::<std::io::Error>() {
            return match io.kind() {
                ErrorKind::ConnectionReset
                | ErrorKind::ConnectionAborted
                | ErrorKind::ConnectionRefused
                | ErrorKind::BrokenPipe
                | ErrorKind::TimedOut
                | ErrorKind::UnexpectedEof
                | ErrorKind::NetworkUnreachable
                | ErrorKind::HostUnreachable => Failure::Retry,
                _ => Failure::Stop(Error::Transport),
            };
        }
        cause = err.source();
    }
    Failure::Stop(Error::Transport)
}

impl Remote {
    // Transport::run holds the drain guard across attempts and backoff. No
    // detached task may outlive the session's read or keep a partial buffer.
    pub(super) async fn recover_range(&self, offset: u64, length: usize) -> Result<RangeResponse> {
        let last = offset
            .checked_add(length as u64)
            .and_then(|v| v.checked_sub(1))
            .ok_or(Error::Invalid)?;
        let mut deadline = None;
        let mut delay = Duration::from_millis(250);
        loop {
            match self.attempt(offset, last, length).await {
                Err(Failure::Retry) => (),
                Err(Failure::Stop(error)) => return Err(error),
                Ok(response) => return Ok(response),
            }
            let until = *deadline.get_or_insert_with(|| Instant::now() + RECOVERY);
            if Instant::now() + delay >= until {
                return Err(Error::Transport);
            }
            sleep(delay).await;
            if Instant::now() >= until {
                return Err(Error::Transport);
            }
            delay = (delay * 2).min(Duration::from_secs(1));
        }
    }

    async fn attempt(
        &self,
        offset: u64,
        last: u64,
        length: usize,
    ) -> std::result::Result<RangeResponse, Failure> {
        let url = self.url.read().await.clone();
        // Allow a progressing download window to outlive the JSON client's
        // total timeout. Only silence between chunks triggers recovery.
        let request = self
            .http
            .range_request(&url, offset, last)
            .header(IF_MATCH, &self.version)
            .timeout(Duration::from_secs(300));
        let mut resp = timeout(IDLE, request.send())
            .await
            .map_err(|_| Failure::Retry)?
            .map_err(classify)?;
        let status = resp.status().as_u16();
        if matches!(status, 503 | 504) && !resp.headers().contains_key(RETRY_AFTER) {
            return Err(Failure::Retry);
        }
        let mut result = RangeResponse {
            status,
            content_range: None,
            content_length: None,
            revision: None,
            bytes: Default::default(),
        };
        if status != 206 {
            return Ok(result);
        }
        result.revision = header(&resp, ETAG)?;
        if result.revision.as_ref() != Some(&self.version) {
            return Ok(result);
        }
        result.content_range = header(&resp, CONTENT_RANGE)?;
        result.content_length = header(&resp, CONTENT_LENGTH)?.and_then(|s| s.parse().ok());
        if result.content_range.as_deref() != Some(&format!("bytes {offset}-{last}/{}", self.size))
            || result.content_length != Some(length as u64)
            || header(&resp, CONTENT_ENCODING)?.is_some_and(|v| !v.eq_ignore_ascii_case("identity"))
        {
            return Err(Error::Invalid.into());
        }
        let mut bytes = Vec::with_capacity(length);
        while let Some(chunk) = timeout(IDLE, resp.chunk())
            .await
            .map_err(|_| Failure::Retry)?
            .map_err(classify)?
        {
            if chunk.len() > length - bytes.len() {
                return Err(Error::Budget.into());
            }
            bytes.extend_from_slice(&chunk);
        }
        result.bytes = bytes.into();
        Ok(result)
    }
}
