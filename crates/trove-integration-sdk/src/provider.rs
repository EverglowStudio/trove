use std::future::Future;
use std::result::Result;
use trove_integration_protocol::*;
use weft_plugin_sdk::{Call, ConnectError};

/// Implement alongside Weft Plugin on the same provider. Delegate Plugin::action
/// to dispatch; keep Plugin::finish_call and close on the original resource owner.
pub trait Integration: Send + Sync + 'static {
    fn descriptor(&self) -> Descriptor;

    fn account_inventory(
        &self,
        _call: Call,
        _request: InventoryRequest,
        _context: Vec<u8>,
    ) -> impl Future<Output = Result<InventoryResponse, ConnectError>> + Send {
        async { Err(ConnectError::unimplemented("account inventory unavailable")) }
    }

    fn session(
        &self,
        _call: Call,
        _request: SessionRequest,
        _context: Vec<u8>,
    ) -> impl Future<Output = Result<SessionResponse, ConnectError>> + Send {
        async {
            Err(ConnectError::unimplemented(
                "integration session unavailable",
            ))
        }
    }
    fn quote(
        &self,
        _call: Call,
        _request: QuoteRequest,
        _context: Vec<u8>,
    ) -> impl Future<Output = Result<QuoteResponse, ConnectError>> + Send {
        async { Err(ConnectError::unimplemented("integration quote unavailable")) }
    }
    fn dispatch(
        &self,
        _call: Call,
        _request: DispatchRequest,
        _context: Vec<u8>,
    ) -> impl Future<Output = Result<DispatchResponse, ConnectError>> + Send {
        async {
            Err(ConnectError::unimplemented(
                "integration dispatch unavailable",
            ))
        }
    }
    fn inspect_external(
        &self,
        _call: Call,
        _request: InspectExternalRequest,
        _context: Vec<u8>,
    ) -> impl Future<Output = Result<InspectExternalResponse, ConnectError>> + Send {
        async {
            Err(ConnectError::unimplemented(
                "integration inspection unavailable",
            ))
        }
    }

    fn lookup_metadata(
        &self,
        _call: Call,
        _request: MetadataLookupRequest,
        _context: Vec<u8>,
    ) -> impl Future<Output = Result<MetadataLookupResponse, ConnectError>> + Send {
        async {
            Err(ConnectError::unimplemented(
                "integration metadata lookup unavailable",
            ))
        }
    }
}
