//! One authenticated loopback claim into an already-established private pipe.
#[cfg(unix)]
mod native {
    use clap::Parser;
    use reqwest::{Client, header::HeaderValue};
    use std::{
        io::{self, IsTerminal, Read, Write},
        os::{fd::AsFd, unix::fs::FileTypeExt},
        process::ExitCode,
        time::Duration,
    };
    use trove_browser_contract::{Capture, media_id, unix_ms};

    const LIMIT: usize = 64 * 1024;
    const CLAIM_BASE: &str = "http://127.0.0.1:19281/v1/browser/captures/";

    #[derive(Parser)]
    #[command(
        about = "Claim one browser Capture; token on private stdin, Capture on a private stdout pipe"
    )]
    struct Args {
        #[arg(long)]
        capture_id: String,
        #[arg(long)]
        media_id: String,
    }

    type Result<T> = std::result::Result<T, &'static str>;

    fn bearer() -> Result<HeaderValue> {
        if io::stdin().is_terminal() {
            return Err("consumer_token_requires_private_stdin");
        }
        let mut bytes = Vec::new();
        io::stdin()
            .lock()
            .take(259)
            .read_to_end(&mut bytes)
            .map_err(|_| "consumer_token_read_failed")?;
        let token = match bytes.strip_suffix(b"\n") {
            Some(line) => line.strip_suffix(b"\r").unwrap_or(line),
            None => &bytes,
        };
        if !(32..=256).contains(&token.len()) || !token.iter().all(u8::is_ascii_graphic) {
            return Err("consumer_token_invalid");
        }
        let mut value = b"Bearer ".to_vec();
        value.extend_from_slice(token);
        let mut header = HeaderValue::from_bytes(&value).map_err(|_| "consumer_token_invalid")?;
        header.set_sensitive(true);
        Ok(header)
    }

    fn output_pipe() -> Result<()> {
        let fd = io::stdout()
            .as_fd()
            .try_clone_to_owned()
            .map_err(|_| "capture_output_unavailable")?;
        let kind = std::fs::File::from(fd)
            .metadata()
            .map_err(|_| "capture_output_unavailable")?
            .file_type();
        if !kind.is_fifo() {
            return Err("capture_output_requires_private_pipe");
        }
        Ok(())
    }

    async fn claim(args: Args) -> Result<Vec<u8>> {
        // Neither a credential nor an arbitrary URL can be an argument.
        if args.capture_id.is_empty()
            || args.capture_id.len() > 128
            || !args
                .capture_id
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || b"-_.".contains(&c))
            || args.media_id.len() != 70
            || !args.media_id.starts_with("media:")
            || !args.media_id[6..]
                .bytes()
                .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
        {
            return Err("capture_identity_invalid");
        }
        output_pipe()?;
        let authorization = bearer()?;
        let client = Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .timeout(Duration::from_secs(30))
            .read_timeout(Duration::from_secs(30))
            .pool_max_idle_per_host(0)
            .build()
            .map_err(|_| "claim_client_unavailable")?;
        // Exactly one POST, with no Origin. Any response loss is unknown claim
        // disposition; the caller must not replay this command automatically.
        let mut response = client
            .post(format!("{CLAIM_BASE}{}/claim", args.capture_id))
            .header(reqwest::header::AUTHORIZATION, authorization)
            .send()
            .await
            .map_err(|_| "claim_transport_unknown")?;
        if response.status() != reqwest::StatusCode::OK {
            return Err("claim_rejected");
        }
        if response.content_length().is_some_and(|n| n > LIMIT as u64) {
            return Err("capture_budget_exceeded");
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(|_| "claim_body_unknown")? {
            // Retain at most LIMIT+1 bytes, even for a large transport chunk.
            let take = chunk.len().min(LIMIT + 1 - bytes.len());
            bytes.extend_from_slice(&chunk[..take]);
            if bytes.len() > LIMIT {
                return Err("capture_budget_exceeded");
            }
        }
        let now = unix_ms().map_err(|_| "capture_clock_invalid")?;
        let capture = Capture::parse(&bytes, now).map_err(|_| "capture_rejected")?;
        if capture.capture_id != args.capture_id
            || capture.provider != "browser"
            || capture.media.len() != 1
            || capture.page.source_key.is_some()
            || capture.media[0].source_key.is_some()
            || media_id(&capture, &capture.media[0]).map_err(|_| "capture_rejected")?
                != args.media_id
        {
            return Err("capture_binding_rejected");
        }
        let encoded = capture.encode(now).map_err(|_| "capture_rejected")?;
        if encoded.len() > LIMIT {
            return Err("capture_budget_exceeded");
        }
        Ok(encoded)
    }

    pub async fn main() -> ExitCode {
        let args = match Args::try_parse() {
            Ok(args) => args,
            Err(error)
                if matches!(
                    error.kind(),
                    clap::error::ErrorKind::DisplayHelp | clap::error::ErrorKind::DisplayVersion
                ) =>
            {
                let _ = error.print();
                return ExitCode::SUCCESS;
            }
            Err(_) => {
                eprintln!("consumer_arguments_invalid");
                return ExitCode::FAILURE;
            }
        };
        let result = async {
            let bytes = claim(args).await?;
            let mut stdout = io::stdout().lock();
            stdout
                .write_all(&bytes)
                .and_then(|_| stdout.flush())
                .map_err(|_| "capture_output_unknown")
        }
        .await;
        match result {
            Ok(()) => ExitCode::SUCCESS,
            Err(category) => {
                eprintln!("{category}");
                ExitCode::FAILURE
            }
        }
    }
}

#[cfg(unix)]
#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> std::process::ExitCode {
    native::main().await
}

#[cfg(not(unix))]
fn main() -> std::process::ExitCode {
    eprintln!("browser_consumer_requires_unix");
    std::process::ExitCode::FAILURE
}
