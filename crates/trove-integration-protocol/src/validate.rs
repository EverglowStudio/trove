use crate::*;

mod external;

pub(crate) fn text(value: &str, max: usize, field: &'static str) -> Result<()> {
    if value.is_empty() || value.len() > max || value.chars().any(char::is_control) {
        Err(Error::Invalid(field))
    } else {
        Ok(())
    }
}
pub fn validate_format(value: &Format) -> Result<()> {
    text(&value.name, 128, "format name")?;
    if value.version == 0 {
        return Err(Error::Invalid("format version"));
    }
    Ok(())
}
pub(crate) fn reference(value: &TypedRef) -> Result<()> {
    validate_format(&value.format)?;
    text(&value.key, MAX_KEY_BYTES, "typed reference")
}
pub(crate) fn provider(value: &ProviderIdentity) -> Result<()> {
    text(&value.provider_id, 256, "provider")?;
    text(&value.artifact, 256, "artifact")
}
pub(crate) fn record_ref(value: &RecordRef) -> Result<()> {
    id(value.id)?;
    if value.revision == 0 {
        return Err(Error::Invalid("record revision"));
    }
    Ok(())
}
pub(crate) fn id(value: uuid::Uuid) -> Result<()> {
    if value.is_nil() {
        Err(Error::Invalid("nil identity"))
    } else {
        Ok(())
    }
}
pub(crate) fn page_len(value: usize) -> Result<()> {
    if value > MAX_PAGE_ROWS {
        Err(Error::Limit("page rows"))
    } else {
        Ok(())
    }
}
impl CapabilitySpec {
    pub fn capability(&self) -> Capability {
        match self {
            Self::Session { .. } => Capability::Session,
            Self::ExternalOperation { .. } => Capability::ExternalOperation,
            Self::AccountInventory { .. } => Capability::AccountInventory,
            Self::MetadataLookup { .. } => Capability::MetadataLookup,
        }
    }
    pub fn version(&self) -> u32 {
        match self {
            Self::Session { version, .. }
            | Self::ExternalOperation { version, .. }
            | Self::AccountInventory { version, .. }
            | Self::MetadataLookup { version, .. } => *version,
        }
    }
    pub fn formats(&self) -> &[Format] {
        match self {
            Self::Session { formats, .. }
            | Self::ExternalOperation { formats, .. }
            | Self::AccountInventory { formats, .. }
            | Self::MetadataLookup { formats, .. } => formats,
        }
    }
}
impl Descriptor {
    pub fn capability(&self, capability: Capability) -> Result<&CapabilitySpec> {
        self.capabilities
            .iter()
            .find(|spec| spec.capability() == capability)
            .ok_or(Error::Unsupported("capability"))
    }
    pub fn supports_whoami(&self) -> bool {
        matches!(
            self.capability(Capability::AccountInventory),
            Ok(CapabilitySpec::AccountInventory { whoami: true, .. })
        )
    }
    pub fn validate(&self) -> Result<()> {
        crate::codec::version(self.version)?;
        provider(&self.provider)?;
        validate_format(&self.identity_format)?;
        validate_format(&self.account_format)?;
        if self.capabilities.is_empty() || self.capabilities.len() > 4 {
            return Err(Error::Invalid("capability count"));
        }
        for (index, spec) in self.capabilities.iter().enumerate() {
            crate::codec::version(spec.version())?;
            if self.capabilities[..index]
                .iter()
                .any(|s| s.capability() == spec.capability())
            {
                return Err(Error::Invalid("duplicate capability"));
            }
            formats(spec.formats())?;
            if let CapabilitySpec::ExternalOperation {
                reference_formats, ..
            } = spec
            {
                formats(reference_formats)?;
            }
            if let CapabilitySpec::AccountInventory { collections, .. } = spec {
                if collections.is_empty() || collections.len() > 16 {
                    return Err(Error::Invalid("inventory collections"));
                }
                for (index, collection) in collections.iter().enumerate() {
                    text(&collection.id, 64, "inventory collection")?;
                    if !collection
                        .id
                        .bytes()
                        .all(|byte| byte.is_ascii_lowercase() || byte == b'_')
                        || collections[..index]
                            .iter()
                            .any(|row| row.id == collection.id)
                    {
                        return Err(Error::Invalid("inventory collection identity"));
                    }
                }
            }
            if matches!(spec, CapabilitySpec::MetadataLookup { .. }) {
                metadata::validate_lookup_spec(spec)?;
            }
        }
        encode_bounded(self, MAX_PAYLOAD_BYTES)?;
        Ok(())
    }
}
fn formats(values: &[Format]) -> Result<()> {
    if values.is_empty() {
        return Err(Error::Invalid("empty formats"));
    }
    page_len(values.len())?;
    for (i, value) in values.iter().enumerate() {
        validate_format(value)?;
        if values[..i].contains(value) {
            return Err(Error::Invalid("duplicate format"));
        }
    }
    Ok(())
}
pub(crate) fn declared(format: &Format, spec: &CapabilitySpec) -> Result<()> {
    if !spec.formats().contains(format) {
        return Err(Error::Unsupported("state/material format"));
    }
    Ok(())
}
pub(crate) fn state(part: &StatePart, scope: Digest, spec: &CapabilitySpec) -> Result<()> {
    part.validate(scope)?;
    declared(&part.format, spec)
}
pub(crate) fn material(part: &Material, scope: Digest, spec: &CapabilitySpec) -> Result<()> {
    part.validate(scope)?;
    declared(&part.format, spec)
}
pub(crate) fn target(target: &weft_plugin_sdk::Target) -> Result<()> {
    weft_plugin_sdk::check_target(target).map_err(|_| Error::Invalid("file target"))?;
    if !target.directory && (target.version.is_empty() || target.size.is_none()) {
        return Err(Error::Invalid("file target requires version and size"));
    }
    if target.version.len() > MAX_KEY_BYTES {
        return Err(Error::Limit("target version"));
    }
    Ok(())
}

pub(crate) fn validate_frozen_binding<'a>(
    b: &FrozenBinding,
    capability: Capability,
    descriptor: &'a Descriptor,
) -> Result<&'a CapabilitySpec> {
    text(&b.workspace_id, 256, "workspace")?;
    if b.node_id.is_empty()
        || b.node_id.len() > 128
        || !b
            .node_id
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"-_.".contains(&c))
    {
        return Err(Error::Invalid("execution node"));
    }
    record_ref(&b.source)?;
    record_ref(&b.account)?;
    if !b.is_one_time_source() {
        return Err(Error::Invalid(
            "session and external operations require a one-time source",
        ));
    }
    if b.provider != descriptor.provider
        || b.identity_format != descriptor.identity_format
        || b.capability != capability
        || b.capability_version != VERSION
    {
        return Err(Error::Mismatch("execution identity/capability"));
    }
    if b.credential_revision == 0 {
        return Err(Error::Invalid("credential revision"));
    }
    if let Some(account) = &b.remote_account {
        reference(&account.reference)?;
        if account.revision == 0 || account.reference.format != descriptor.account_format {
            return Err(Error::Mismatch("remote account"));
        }
    } else if capability == Capability::ExternalOperation {
        return Err(Error::Invalid("authenticated remote account required"));
    }
    let spec = descriptor.capability(capability)?;
    declared(&b.state_format, spec)?;
    Ok(spec)
}

pub fn validate_execution<'a>(
    execution: &Execution,
    capability: Capability,
    descriptor: &'a Descriptor,
) -> Result<&'a CapabilitySpec> {
    let b = &execution.binding;
    let spec = validate_frozen_binding(b, capability, descriptor)?;
    let scope = binding_digest(b)?;
    state(&execution.source, scope, spec)?;
    state(&execution.selection, scope, spec)?;
    if execution.selection.digest != b.selection_digest {
        return Err(Error::Mismatch("selection digest"));
    }
    Ok(spec)
}

pub fn validate_request(request: &Request, descriptor: &Descriptor) -> Result<()> {
    descriptor.validate()?;
    encode_bounded(request, MAX_PAYLOAD_BYTES)?;
    match request {
        Request::Describe(request) => {
            if request.expected != descriptor.provider {
                return Err(Error::Mismatch("Describe provider"));
            }
        }
        Request::Session(request) => {
            let spec = validate_execution(&request.execution, Capability::Session, descriptor)?;
            if request.mode == SessionMode::Refresh
                && !matches!(spec, CapabilitySpec::Session { refresh: true, .. })
            {
                return Err(Error::Unsupported("session refresh"));
            }
        }
        Request::Quote(request) => external::quote_request(request, descriptor)?,
        Request::Dispatch(request) => external::dispatch_request(request, descriptor)?,
        Request::InspectExternal(request) => external::inspect_request(request, descriptor)?,
        Request::AccountInventory(request) => inventory::request(request, descriptor)?,
        Request::LookupMetadata(request) => metadata::validate_lookup_request(request, descriptor)?,
    }
    Ok(())
}

pub fn validate_response(
    request: &Request,
    response: &Response,
    descriptor: &Descriptor,
) -> Result<()> {
    validate_request(request, descriptor)?;
    encode_bounded(response, MAX_PAYLOAD_BYTES)?;
    match (request, response) {
        (Request::Describe(request), Response::Describe(value)) => {
            value.validate()?;
            if value != descriptor || value.provider != request.expected {
                return Err(Error::Mismatch("descriptor"));
            }
        }
        (Request::Session(request), Response::Session(value)) => {
            let scope = binding_digest(&request.execution.binding)?;
            if value.binding_digest != scope || value.mode != request.mode {
                return Err(Error::Mismatch("session reply"));
            }
            let spec = descriptor.capability(Capability::Session)?;
            if let SessionObservation::Authenticated {
                remote_account,
                facts,
                renewal,
            } = &value.observation
            {
                reference(remote_account)?;
                if remote_account.format != descriptor.account_format {
                    return Err(Error::Mismatch("account format"));
                }
                if request
                    .execution
                    .binding
                    .remote_account
                    .as_ref()
                    .is_some_and(|a| &a.reference != remote_account)
                {
                    return Err(Error::Mismatch("authenticated account changed"));
                }
                state(facts, scope, spec)?;
                if let Some(renewal) = renewal {
                    if request.mode != SessionMode::Refresh
                        || renewal.expected_revision
                            != request.execution.binding.credential_revision
                    {
                        return Err(Error::Mismatch("credential renewal revision/mode"));
                    }
                    state(&renewal.credentials, scope, spec)?;
                }
            }
        }
        (Request::Quote(request), Response::Quote(value)) => {
            external::quote_response(request, value, descriptor)?
        }
        (Request::Dispatch(request), Response::Dispatch(value)) => {
            external::dispatch_response(request, value, descriptor)?
        }
        (Request::InspectExternal(request), Response::InspectExternal(value)) => {
            external::inspect_response(request, value, descriptor)?
        }
        (Request::AccountInventory(request), Response::AccountInventory(value)) => {
            inventory::response(request, value, descriptor)?
        }
        (Request::LookupMetadata(request), Response::LookupMetadata(value)) => {
            metadata::validate_lookup_response(request, value, descriptor)?
        }
        _ => return Err(Error::Mismatch("response method")),
    }
    Ok(())
}
