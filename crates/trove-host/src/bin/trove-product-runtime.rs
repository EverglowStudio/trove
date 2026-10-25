#![forbid(unsafe_code)]

#[cfg(unix)]
fn main() -> std::process::ExitCode {
    use clap::Parser;
    use filedescriptor::FileDescriptor;
    use nix::fcntl::{FcntlArg, FdFlag, fcntl};
    use std::{fs::File, io::Read};
    use trove_host::{
        Error, Result,
        product_runtime::{JSON_LIMIT, Request, execute, inherit_source_locks},
    };

    #[derive(Parser)]
    #[command(about = "Run a fixed Trove artifact through the product runtime request-FD contract")]
    struct Args {
        #[arg(long)]
        product_runtime_request_fd: i32,
    }
    fn inherited(raw: i32) -> Result<FileDescriptor> {
        if raw < 3 {
            return Err(Error::Invalid("inherited descriptor must not be stdio"));
        }
        // filedescriptor::new TAKES the descriptor; it does not dup or reopen.
        // Consume only before building Tokio or starting threads. This binary
        // has no other owner of the two explicitly inherited descriptors.
        let descriptor = FileDescriptor::new(raw);
        let flags = fcntl(&descriptor, FcntlArg::F_GETFD)
            .map_err(|_| Error::Invalid("inherited descriptor unavailable"))?;
        if FdFlag::from_bits_truncate(flags).contains(FdFlag::FD_CLOEXEC) {
            return Err(Error::Invalid("descriptor was not inherited"));
        }
        fcntl(&descriptor, FcntlArg::F_SETFD(FdFlag::FD_CLOEXEC))
            .map_err(|_| Error::Invalid("descriptor close-on-exec failed"))?;
        let stat = nix::sys::stat::fstat(&descriptor)
            .map_err(|_| Error::Invalid("descriptor metadata unavailable"))?;
        if nix::sys::stat::SFlag::from_bits_truncate(stat.st_mode) != nix::sys::stat::SFlag::S_IFREG
        {
            return Err(Error::Invalid("inherited regular file required"));
        }
        Ok(descriptor)
    }
    fn execute_main() -> Result<()> {
        let args = Args::parse();
        let mut descriptor = inherited(args.product_runtime_request_fd)?;
        let mut bytes = Vec::new();
        (&mut descriptor)
            .take(JSON_LIMIT as u64 + 1)
            .read_to_end(&mut bytes)?;
        if bytes.len() > JSON_LIMIT {
            return Err(Error::Invalid("request exceeds 64 KiB"));
        }
        let request: Request = serde_json::from_slice(&bytes)
            .map_err(|_| Error::Invalid("invalid product runtime request"))?;
        if request.writer_lock_fd == Some(args.product_runtime_request_fd) {
            return Err(Error::Invalid("request and writer descriptors must differ"));
        }
        // Take source gates exactly once, before creating Tokio or any threads.
        let sources = inherit_source_locks(&request, args.product_runtime_request_fd)?;
        // as_file duplicates with CLOEXEC and retains the SAME open file
        // description (and flock). The temporary owner then closes exactly once.
        let writer: Option<File> = request
            .writer_lock_fd
            .map(|raw| {
                inherited(raw)?
                    .as_file()
                    .map_err(|_| Error::Invalid("writer descriptor duplication failed"))
            })
            .transpose()?;
        drop(descriptor);
        request.validate()?;
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()?;
        if let Some(response) = runtime.block_on(execute(request, writer, sources))? {
            let bytes = serde_json::to_vec(&response)
                .map_err(|_| Error::Invalid("response encoding failed"))?;
            if bytes.len() > JSON_LIMIT {
                return Err(Error::Invalid("response exceeds 64 KiB"));
            }
            use std::io::Write;
            let mut stdout = std::io::stdout().lock();
            stdout.write_all(&bytes)?;
            stdout.write_all(b"\n")?;
            stdout.flush()?;
        }
        Ok(())
    }
    match execute_main() {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("Trove product runtime failed: {error}");
            std::process::ExitCode::FAILURE
        }
    }
}

#[cfg(not(unix))]
fn main() -> std::process::ExitCode {
    eprintln!("trove-product-runtime requires a native Unix host");
    std::process::ExitCode::FAILURE
}
