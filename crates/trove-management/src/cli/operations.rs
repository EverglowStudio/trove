use super::*;

#[derive(Args)]
pub(super) struct DigestArgs {
    #[arg(long, default_value = "")]
    after_subscription: String,
    #[arg(long, default_value = "")]
    after_account: String,
    #[arg(long, default_value_t = 32, value_parser = clap::value_parser!(u32).range(0..=128))]
    limit: u32,
}

impl From<DigestArgs> for StatusDigestRequest {
    fn from(args: DigestArgs) -> Self {
        Self {
            after_subscription: args.after_subscription,
            after_account: args.after_account,
            limit: args.limit,
            ..Default::default()
        }
    }
}

#[derive(Args)]
pub(super) struct LogArgs {
    #[arg(long, help = "含起点的 Unix 毫秒时间戳")]
    since_ms: Option<i64>,
    #[arg(long, help = "含终点的 Unix 毫秒时间戳")]
    until_ms: Option<i64>,
    #[arg(long, value_parser = log_level, value_name = "trace|debug|info|warn|error")]
    level: Option<LogLevel>,
    #[arg(long)]
    provider_id: Option<String>,
    #[arg(long)]
    subscription_id: Option<String>,
    #[arg(long)]
    job_id: Option<String>,
    #[arg(
        long,
        default_value = "",
        help = "从给定游标之后读取；tail 省略时只跟随新日志"
    )]
    after: String,
}

fn log_level(value: &str) -> Result<LogLevel, &'static str> {
    match value {
        "trace" => Ok(LogLevel::Trace),
        "debug" => Ok(LogLevel::Debug),
        "info" => Ok(LogLevel::Info),
        "warn" => Ok(LogLevel::Warn),
        "error" => Ok(LogLevel::Error),
        _ => Err("日志级别必须为 trace、debug、info、warn 或 error"),
    }
}

impl LogArgs {
    pub fn into_filter_and_cursor(self) -> (HostLogFilter, String) {
        (
            HostLogFilter {
                since_ms: self.since_ms,
                until_ms: self.until_ms,
                level: self.level.map(Into::into),
                provider_id: self.provider_id,
                subscription_id: self.subscription_id,
                job_id: self.job_id,
                ..Default::default()
            },
            self.after,
        )
    }
}

pub(super) async fn tail<T>(
    client: &ManagementServiceClient<T>,
    args: LogArgs,
) -> Result<(), Failure>
where
    T: ClientTransport<ResponseBody: Body<Error: std::fmt::Display> + Unpin>,
{
    let (filter, after) = args.into_filter_and_cursor();
    let follow = async {
        let mut entries = client
            .tail_logs(TailLogsRequest {
                filter: Some(filter).into(),
                after,
                ..Default::default()
            })
            .await?;
        while let Some(entry) = entries.message().await? {
            output(&entry.to_owned_message())?;
        }
        Ok(())
    };
    tokio::select! {
        result = follow => result,
        signal = tokio::signal::ctrl_c() => signal.map_err(|_| Failure::Local("无法监听中断")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn log_query_preserves_all_filters_and_the_exclusive_cursor() {
        let cli = Cli::try_parse_from([
            "trove",
            "--socket",
            "fixture.sock",
            "logs",
            "query",
            "--since-ms",
            "3",
            "--until-ms",
            "5",
            "--level",
            "warn",
            "--provider-id",
            "example",
            "--subscription-id",
            "subscription",
            "--job-id",
            "job",
            "--after",
            "opaque",
            "--limit",
            "1",
        ])
        .unwrap();
        let Command::Logs(LogCommand::Query { filters, limit }) = cli.command else {
            panic!("expected log query")
        };
        let (filter, after) = filters.into_filter_and_cursor();
        assert_eq!((after.as_str(), limit), ("opaque", 1));
        assert_eq!((filter.since_ms, filter.until_ms), (Some(3), Some(5)));
        assert_eq!(
            filter.level.and_then(|level| level.as_known()),
            Some(LogLevel::Warn)
        );
        assert_eq!(filter.provider_id.as_deref(), Some("example"));
        assert_eq!(filter.subscription_id.as_deref(), Some("subscription"));
        assert_eq!(filter.job_id.as_deref(), Some("job"));
    }
}
