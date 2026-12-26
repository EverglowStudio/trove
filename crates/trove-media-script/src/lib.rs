//! One isolated ES module per invocation. Only the supplied HTTP callback
//! crosses the boundary. No filesystem, module loader or process bindings.
use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    rc::Rc,
    time::{Duration, Instant},
};

use rquickjs::{
    Context, Ctx, Function, Module, Object, Runtime, function::Opt, promise::MaybePromise,
};
use serde_json::Value;
use tokio::{runtime::Handle, sync::Semaphore};
pub use tokio_util::sync::CancellationToken;

static SLOTS: Semaphore = Semaphore::const_new(4);

#[derive(Debug, Clone, Copy)]
pub struct Limits {
    pub timeout: Duration,
    pub heap_bytes: usize,
    pub stack_bytes: usize,
    pub response_bytes: usize,
    pub json_bytes: usize,
    pub max_requests: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            timeout: Duration::from_secs(5),
            heap_bytes: 16 << 20,
            stack_bytes: 256 << 10,
            response_bytes: 1 << 20,
            json_bytes: 1 << 20,
            max_requests: 8,
        }
    }
}

pub struct HttpRequest {
    pub method: &'static str,
    pub url: String,
    pub options: Value,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ScriptError {
    #[error("script cancelled")]
    Cancelled,
    #[error("script deadline exceeded")]
    Timeout,
    #[error("script budget exceeded")]
    Limit,
    #[error("HTTP permission denied")]
    Denied,
    #[error("HTTP request failed")]
    Http,
    #[error("script execution failed")]
    Execution,
    #[error("expected JSON")]
    InvalidJson,
}

impl From<rquickjs::Error> for ScriptError {
    fn from(_: rquickjs::Error) -> Self {
        // Exceptions may include private arguments or URL parameters.
        Self::Execution
    }
}

type Result<T> = std::result::Result<T, ScriptError>;

struct Budget {
    deadline: Instant,
    cancel: CancellationToken,
}

impl Budget {
    fn request<Fut: Future<Output = Result<Value>>>(
        &self,
        http: &impl Fn(HttpRequest) -> Fut,
        request: HttpRequest,
    ) -> Result<Value> {
        self.check()?;
        let response = Handle::current().block_on(async {
            tokio::select! {
                biased;
                _ = self.cancel.cancelled() => Err(ScriptError::Cancelled),
                _ = tokio::time::sleep_until(self.deadline.into()) => Err(ScriptError::Timeout),
                response = async { http(request).await } => response,
            }
        });
        self.check()?;
        response
    }

    fn check(&self) -> Result<()> {
        if self.cancel.is_cancelled() {
            Err(ScriptError::Cancelled)
        } else if Instant::now() >= self.deadline {
            Err(ScriptError::Timeout)
        } else {
            Ok(())
        }
    }
}

fn encode(value: Value, limit: usize) -> Result<Vec<u8>> {
    struct Buffer(Vec<u8>, usize);
    impl std::io::Write for Buffer {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            if bytes.len() > self.1 - self.0.len() {
                return Err(std::io::ErrorKind::FileTooLarge.into());
            }
            self.0.extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut output = Buffer(Vec::new(), limit);
    serde_json::to_writer(&mut output, &value).map_err(|_| ScriptError::Limit)?;
    Ok(output.0)
}

fn decode<'js>(ctx: &Ctx<'js>, value: rquickjs::Value<'js>, limit: usize) -> Result<Value> {
    let json = ctx
        .json_stringify(value)?
        .ok_or(ScriptError::InvalidJson)?
        .to_cstring()?;
    if json.len() > limit {
        return Err(ScriptError::Limit);
    }
    serde_json::from_str(&json).map_err(|_| ScriptError::InvalidJson)
}

/// Invoke an authorized export with public configuration on a Tokio runtime
/// with time enabled. The callback must verify each method, URL, options and
/// redirect against the live grant, cap the body before parsing, return only
/// public JSON and cancel its I/O on drop. Await cancellation to observe drain.
pub async fn run<F, Fut>(
    source: &str,
    entry: &str,
    query: Value,
    config: Value,
    limits: Limits,
    cancel: CancellationToken,
    http: F,
) -> Result<Value>
where
    F: Fn(HttpRequest) -> Fut + Send + 'static,
    Fut: Future<Output = Result<Value>> + Send + 'static,
{
    let deadline = Instant::now()
        .checked_add(limits.timeout)
        .ok_or(ScriptError::Limit)?;
    let budget = Budget {
        deadline,
        cancel: cancel.child_token(),
    };
    budget.check()?;
    if source.len() > 1 << 20
        || entry.len() > 128
        || limits.stack_bytes == 0
        || limits.stack_bytes > 512 << 10
        || limits.heap_bytes < 1 << 20
    {
        return Err(ScriptError::Limit);
    }
    let _guard = budget.cancel.clone().drop_guard();
    let permit = tokio::select! {
        biased;
        _ = budget.cancel.cancelled() => return Err(ScriptError::Cancelled),
        _ = tokio::time::sleep_until(deadline.into()) => return Err(ScriptError::Timeout),
        permit = SLOTS.acquire() => permit.map_err(|_| ScriptError::Execution)?,
    };
    let source = source.to_owned();
    let entry = entry.to_owned();
    // Keep all engine handles on one thread, including across HTTP waits.
    let result = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        budget.check()?;
        let query = encode(query, limits.json_bytes)?;
        let config = encode(config, limits.json_bytes)?;
        let runtime = Runtime::new()?;
        runtime.set_max_stack_size(limits.stack_bytes);
        runtime.set_memory_limit(limits.heap_bytes);
        let context = Context::full(&runtime)?;
        let token = budget.cancel.clone();
        runtime.set_interrupt_handler(Some(Box::new(move || {
            token.is_cancelled() || Instant::now() >= deadline
        })));
        let result = context.with(|ctx| {
            let (module, ready) = Module::declare(ctx.clone(), "main.js", source)?.eval()?;
            loop {
                if let Some(result) = ready.result::<()>() {
                    result?;
                    break;
                }
                budget.check()?;
                if !ctx.execute_pending_job() {
                    return Err(ScriptError::Execution);
                }
            }
            let function: Function = module.get(entry.as_str())?;
            let args = Object::new(ctx.clone())?;
            args.set("config", ctx.json_parse(config)?)?;
            let queue = Rc::new(Queue::default());
            args.set("http", queue.bind(&ctx, limits)?)?;
            let promise = function.call::<_, MaybePromise>((ctx.json_parse(query)?, args));
            if let Some(error) = queue.error.get() {
                return Err(error);
            }
            let promise = promise?;
            let http_error = Object::new(ctx.clone())?;
            http_error.set("message", "HTTP request failed")?;
            loop {
                budget.check()?;
                if let Some(error) = queue.error.get() {
                    return Err(error);
                }
                if let Some(output) = promise.result() {
                    let value = match output {
                        Ok(value) => value,
                        Err(rquickjs::Error::Exception)
                            if ctx.catch() == *http_error.as_value() =>
                        {
                            return Err(ScriptError::Http);
                        }
                        Err(error) => return Err(error.into()),
                    };
                    return decode(&ctx, value, limits.json_bytes);
                }
                if ctx.execute_pending_job() {
                    continue;
                }
                let (request, resolve, reject) = queue
                    .pending
                    .borrow_mut()
                    .pop_front()
                    .ok_or(ScriptError::Execution)?;
                let response = budget.request(&http, request);
                match response {
                    Ok(json) => resolve
                        .call::<_, ()>((ctx.json_parse(encode(json, limits.response_bytes)?)?,))?,
                    Err(ScriptError::Http) => reject.call::<_, ()>((http_error.clone(),))?,
                    Err(error) => return Err(error),
                }
            }
        });
        budget.check()?;
        result
    })
    .await
    .map_err(|_| ScriptError::Execution)?;
    if cancel.is_cancelled() {
        return Err(ScriptError::Cancelled);
    }
    result
}

#[derive(Default)]
struct Queue<'js> {
    pending: RefCell<VecDeque<(HttpRequest, Function<'js>, Function<'js>)>>,
    count: Cell<usize>,
    error: Cell<Option<ScriptError>>,
}

impl<'js> Queue<'js> {
    fn bind(self: &Rc<Self>, ctx: &Ctx<'js>, limits: Limits) -> Result<Object<'js>> {
        let http = Object::new(ctx.clone())?;
        for (name, method) in [("getJson", "GET"), ("postJson", "POST")] {
            // Resolvers can retain the HTTP functions. A weak reference breaks
            // that cycle even when the script abandons a pending request.
            let weak = Rc::downgrade(self);
            http.set(
                name,
                Function::new(
                    ctx.clone(),
                    move |ctx: Ctx<'js>, url: String, options: Opt<rquickjs::Value<'js>>| {
                        let queue = weak.upgrade().ok_or(rquickjs::Error::Unknown)?;
                        if queue.count.get() >= limits.max_requests || url.len() > 8192 {
                            queue.error.set(Some(ScriptError::Limit));
                            return Err(rquickjs::Error::Unknown);
                        }
                        queue.count.set(queue.count.get() + 1);
                        let options = match options.0 {
                            Some(value) => decode(&ctx, value, limits.json_bytes).map_err(|e| {
                                queue.error.set(Some(e));
                                rquickjs::Error::Unknown
                            })?,
                            None => Value::Object(Default::default()),
                        };
                        let (promise, resolve, reject) = ctx.promise()?;
                        queue.pending.borrow_mut().push_back((
                            HttpRequest {
                                method,
                                url,
                                options,
                            },
                            resolve,
                            reject,
                        ));
                        Ok(promise)
                    },
                )?,
            )?;
        }
        Ok(http)
    }
}
