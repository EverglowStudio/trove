use super::{api as pb, *};
use buffa::Message;
use weft_core::{ConnectError, items::ItemFile};

mod events;
mod records;

fn checked<M: Message + buffa::ExtensionSet>(
    value: &M,
    max_bytes: usize,
) -> Result<(), ConnectError> {
    if !value.unknown_fields().is_empty() {
        return Err(ConnectError::invalid_argument(
            "unknown remote remux fields",
        ));
    }
    if value.compute_size(&mut Default::default()) as usize > max_bytes {
        return Err(ConnectError::resource_exhausted(
            "remote remux message budget",
        ));
    }
    Ok(())
}

fn missing() -> ConnectError {
    ConnectError::invalid_argument("missing remote remux field")
}
