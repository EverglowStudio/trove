# Trove Integration SDK

Typed provider dispatch and an optional typed host client on Weft's existing
Action transport. There is no new process, server, router, scheduler, lease,
retry loop or durable actor.

Implement `Integration` alongside the existing `weft_plugin_sdk::Plugin`:

```rust,ignore
async fn action(&self, call: Call, request: ActionRequest)
    -> Result<ActionResponse, ConnectError>
{
    trove_integration_sdk::dispatch(self, call, request).await
}
```

Advertise `action` in the existing manifest and return a precise `Descriptor`.
Only implement the supported typed methods. Unimplemented methods stay
Unimplemented; a file-only plugin need not depend on either Integration crate.
The provider receives the original exact Call plus typed input and private
context. Context, method, version, descriptor, scope, request digest and response
correlation are validated around the provider future.

Keep `Plugin::finish_call(Call)` on the existing resource owner. Provider future
drop requests stop; the original SDK-owned finalizer calls finish after drop,
joins real cleanup and retains the first cleanup failure. This crate neither
invokes a second hook nor converts business errors into cleanup errors.

Enable the `client` feature for host use (default features are empty):

```rust,ignore
let integration = Client::attach(existing_handle, &describe_attempt, timeout).await?;
let response = integration.session(&inspect_attempt, request, private_context, timeout).await?;
```

Attach performs one Describe and checks the existing handle's registered
provider/artifact. Each method takes a separate caller-owned Attempt; durable
run/command IDs are independent of these invocation IDs. All methods delegate
once to `PluginHandle::action`, retaining its queue/admission/deadline/delivery
checks, cancellation and owned cleanup. File methods can continue through the
same `handle()` and instance. No automatic reattach or Action replay occurs.

`CallError` retains a boxed CallCorrelation (requested invocation, delivered
invocation when available, request digest and dispatch association) plus typed
`CallFailure::Protocol` or `CallFailure::Transport`. A requested invocation has
lease_id=0 before the original host Open; this is never represented as an
accepted lease. The transport error retains Cleanup and its original cause.
After a durable external fence, the actor treats every outer error as uncertain;
only a validated typed NotSent response can assert execute never started.

The existing global8/plugin2/queue128 and whole Action1MiB limits remain.
Protocol payload512KiB/state64KiB/material32KiB/page128 limits add no time budget.
Dropping the typed observer leaves the existing host's owned work to cancel and
drain; typed validation itself owns no background tasks.

`tests/lifecycle.rs` contains real Unix Connect contracts using the original
Server/Host, OS child kill/wait, pipe joins, descriptor EOF and temporary scratch
cleanup. The provider is a real UDS server in the test process and its tool is a
real child process; these contracts do not claim to test a second provider
executable launcher or authenticate an upstream account. They exercise shared
file/Action leases, observer loss, repeated Cancel/Open, Shutdown, real unlink
failure retention, business-error separation and non-replayed external errors.
They are source-only, uncompiled and unexecuted in this worktree.
