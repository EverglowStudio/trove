use super::{Failure, connection::read_file, output};
use std::path::PathBuf;
use trove_management::account_inventory::{Reply, reader};
use weft_core::client::Client;

#[derive(clap::Args)]
pub(super) struct Args {
    #[arg(long, value_name = "HTTPS_URL", help = "NAS 私有账号端点")]
    issuer: String,
    #[arg(long, value_name = "FILE", help = "私有账号端点的传输凭据文件（0600）")]
    issuer_token_file: PathBuf,
    #[arg(long, value_name = "PEM", help = "信任的 NAS PEM 证书")]
    issuer_cert_file: PathBuf,
    #[arg(long, value_name = "FILE", help = "NAS 签发的账号清单读取回执（0600）")]
    credential_file: PathBuf,
    #[arg(long)]
    after: Option<String>,
    #[arg(long, default_value_t = 32, value_parser = clap::value_parser!(u32).range(1..=64))]
    limit: u32,
}

pub(super) async fn run(args: Args) -> Result<(), Failure> {
    const INVALID: Failure = Failure::Local("账号清单读取回执无效");
    let credential = read_file(&args.credential_file, 4096, true)?;
    let Reply::ReadCredential(credential) =
        serde_json::from_str(&credential).map_err(|_| INVALID)?
    else {
        return Err(INVALID);
    };
    let token = read_file(&args.issuer_token_file, 514, true)?;
    let certificate = read_file(&args.issuer_cert_file, 64 * 1024, false)?;
    let client = Client::peer(&args.issuer, &certificate, &token)?;
    let page = reader::list_remote(&client, credential, args.after, args.limit).await;
    client.close().await;
    output(&page?)
}
