use super::{Failure, MediaFeedAdminInput, output, rpc, stdin_bytes};
use std::path::Path;

pub(super) async fn run(socket: &Path) -> Result<(), Failure> {
    let private_json = stdin_bytes(rpc::MEDIA_FEED_MAX_BYTES)?;
    let reply = rpc::connect(socket)
        .await?
        .media_feed_admin(MediaFeedAdminInput {
            private_json,
            ..Default::default()
        })
        .await?
        .into_owned();
    output(&reply)
}

#[cfg(test)]
mod tests {
    use super::super::Cli;

    #[test]
    fn media_feed_requires_private_socket_and_stdin() {
        let args = ["trove", "--socket", "/fixture.sock", "media-feed"];
        assert!(Cli::try_parse_from(args).is_err());
        assert!(Cli::try_parse_from(args.into_iter().chain(["--stdin"])).is_ok());
        for connection in [["--remote", "https://nas.invalid"], ["--profile", "nas"]] {
            assert!(
                Cli::try_parse_from(
                    ["trove"]
                        .into_iter()
                        .chain(connection)
                        .chain(["media-feed", "--stdin"])
                )
                .is_err()
            );
        }
        for extra in [
            "https://feed.invalid/private-marker",
            "--title=private-marker",
        ] {
            let error = Cli::try_parse_from(args.into_iter().chain(["--stdin", extra]))
                .err()
                .unwrap();
            assert!(!error.to_string().contains("private-marker"));
        }
    }
}
