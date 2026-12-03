use super::Failure;
use buffa::ExtensionSet;
use trove_integration_protocol::FrozenBinding;
use trove_management::api::*;

pub(super) fn binding(value: &IntegrationBinding) -> Result<(), Failure> {
    let binding =
        FrozenBinding::try_from(value.clone()).map_err(|_| Failure::Local("外部操作绑定无效"))?;
    if !binding.is_one_time_source() {
        return Err(Failure::Local("外部操作需要一次性 Source 绑定"));
    }
    Ok(())
}

pub(super) fn operation(value: &ExternalReceipt) -> Result<(), Failure> {
    binding(&value.binding)
}

pub(super) fn operations(page: &ExternalOperations) -> Result<(), Failure> {
    page.operations.iter().try_for_each(operation)
}

pub(super) fn record(value: &Record) -> Result<(), Failure> {
    let representable = match &value.value {
        Some(record::Value::Account(account)) => account.unknown_fields().is_empty(),
        Some(record::Value::Source(source)) => source.unknown_fields().is_empty(),
        Some(record::Value::SubscriptionProviderRoute(route)) => {
            route.unknown_fields().is_empty()
                && route
                    .route
                    .as_option()
                    .is_none_or(|choice| choice.unknown_fields().is_empty())
        }
        None => false,
    };
    if !representable || !value.unknown_fields().is_empty() {
        return Err(Failure::Local("无法完整输出 Management 记录"));
    }
    Ok(())
}

pub(super) fn receipt(value: &Receipt) -> Result<(), Failure> {
    record(&value.record)
}

pub(super) fn records(page: &Records) -> Result<(), Failure> {
    page.records.iter().try_for_each(record)
}

pub(super) fn changes(page: &Changes) -> Result<(), Failure> {
    page.changes
        .iter()
        .try_for_each(|change| record(&change.mutation.record))
}
