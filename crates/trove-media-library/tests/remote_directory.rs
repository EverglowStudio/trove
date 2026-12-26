use serde_json::{Value, json};
use std::sync::Arc;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};
use trove_media_library::{Approval, Credential, Error, Package, Source};
use weft_media::{MediaError, MediaSession, ReadTask, WorkPriority};

const SCRIPT: &str = r#"
export async function catalog({title},ctx) {
    if (title === "renew") return {items:[{key:"file:d:item",title:"movie",folder:false}]};
    if (title) return ctx.http.postJson(title,{body:{}});
    const account = await ctx.http.postJson("/info",{body:{}});
    const page = await ctx.http.postJson("/list",{body:{}});
    if (JSON.stringify([account,page]).includes("private")) throw Error();
    return {items:page.items.map(i=>({key:i.type+":d:"+i.file_id,title:i.name,folder:i.type==="folder"}))};
}
export function detail({key,cursor}) {
    return {key,items:cursor ? [{key:"file:d:item",folder:false,title:"second"}]
        : [{key:"folder:d:sub",folder:true,title:"sub"}],cursor:cursor?null:"next"};
}
export function resolveStream({key},ctx) {
    return {request:{url:ctx.config.baseUrl+"download",method:"POST",
        body:{drive_id:"d",file_id:"item",expire_sec:60}},urlPointer:"/url"};
}
"#;

fn source(base: &str, post: bool, directory: Value, script: &str) -> Arc<Source> {
    let manifest = json!({"id":"directory","version":"1","apiVersion":1,"entry":"main.js",
        "permissions":{"network":["127.0.0.1"]},"capabilities":["catalog","resolveStream","detail"],
        "directory":directory});
    let package = Package::parse(&manifest.to_string(), Some(script)).unwrap();
    let grant = Approval {
        digest: package.preview().digest.clone(),
        instance: "local".into(),
        base: base.into(),
        allow_local: true,
        allow_post: post,
        scraper_id: None,
    };
    package
        .with_credential(grant, Some(Credential::Bearer("synthetic".into())))
        .unwrap()
}

fn drive(base: &str, post: bool) -> Arc<Source> {
    source(
        base,
        post,
        json!({"info":"/info","list":"/list","download":"/download"}),
        SCRIPT,
    )
}

async fn reply(listener: &TcpListener, expected: &str, body: &str, range: bool) {
    respond(
        listener,
        expected,
        body,
        if range {
            "206 Partial Content\r\nETag: \"one\"\r\nContent-Range: bytes 0-0/1"
        } else {
            "200 OK"
        },
        None,
    )
    .await;
}

async fn respond(
    listener: &TcpListener,
    expected: &str,
    body: &str,
    status: &str,
    conditional: Option<&str>,
) {
    let mut socket = request(listener, expected, conditional).await;
    socket
        .write_all(
            format!(
                "HTTP/1.1 {status}\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            )
            .as_bytes(),
        )
        .await
        .unwrap();
}

async fn request(
    listener: &TcpListener,
    expected: &str,
    conditional: Option<&str>,
) -> tokio::net::TcpStream {
    let (mut socket, _) =
        tokio::time::timeout(std::time::Duration::from_secs(3), listener.accept())
            .await
            .unwrap()
            .unwrap();
    let mut request = Vec::new();
    while !request.ends_with(b"\r\n\r\n") {
        request.push(socket.read_u8().await.unwrap());
    }
    let request = String::from_utf8(request).unwrap().to_ascii_lowercase();
    assert!(request.starts_with(expected));
    assert!(request.contains("authorization: bearer synthetic\r\n"));
    if let Some(length) = request
        .lines()
        .find_map(|s| s.strip_prefix("content-length: "))
    {
        let mut body = vec![0; length.parse().unwrap()];
        socket.read_exact(&mut body).await.unwrap();
        if expected == "post /download " {
            assert_eq!(
                serde_json::from_slice::<Value>(&body).unwrap(),
                json!({"drive_id":"d","file_id":"item","expire_sec":60})
            );
        }
    }
    if expected.starts_with("get ") {
        assert!(request.contains(&format!(
            "range: bytes={}\r\n",
            conditional.unwrap_or("0-0")
        )));
        if conditional.is_some() {
            assert!(request.contains("if-match: \"one\"\r\n"));
        }
    }
    socket
}

#[tokio::test]
async fn mixed_rows_nested_cursor_and_native_only_download() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let other = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let foreign = format!("http://{}", other.local_addr().unwrap());
    let source = drive(&base, true);
    let server = tokio::spawn(async move {
        reply(
            &listener,
            "post /info ",
            r#"{"default_drive_id":"d","token":"private"}"#,
            false,
        )
        .await;
        reply(&listener,"post /list ",r#"{"items":[
          {"drive_id":"d","parent_file_id":"root","file_id":"f","type":"folder","name":"group","thumbnail":"private"},
          {"drive_id":"d","parent_file_id":"root","file_id":"item","type":"file","name":"movie","url":"private"}
        ],"sign":"private"}"#,false).await;
        for origin in [&base, &foreign] {
            reply(
                &listener,
                "post /download ",
                &json!({"url":format!("{origin}/bytes?temporary=private")}).to_string(),
                false,
            )
            .await;
            if origin == &base {
                for _ in 0..2 {
                    reply(&listener, "get /bytes?temporary=private ", "x", true).await;
                }
            }
        }
    });
    let root = source.catalog("", None).await.unwrap();
    let folder = &root.items[0];
    assert_eq!(folder.folder(), Some(true));
    assert!(matches!(folder.open().await, Err(Error::Unsupported)));
    let page = folder.chapters().await.unwrap();
    assert_eq!(page.items[0].folder(), Some(true));
    let next = folder.chapters_page(page.cursor.as_deref()).await.unwrap();
    assert_eq!(next.items[0].title, "second");
    assert!(next.cursor.is_none());
    let file = &root.items[1];
    assert_eq!(file.folder(), Some(false));
    assert!(matches!(file.chapters().await, Err(Error::Unsupported)));
    let opened = file.open().await.unwrap();
    assert_eq!(opened.source.source, "file:d:item");
    let session = opened.session;
    let result = session
        .read_at(session.snapshot().generation, 0, 1, WorkPriority::Visible)
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(result.bytes().unwrap(), b"x");
    drop(result);
    session.close().await.unwrap();
    assert!(matches!(file.open().await, Err(Error::Denied)));
    server.await.unwrap();
    source.disable().await;
    assert!(matches!(file.open().await, Err(Error::Disabled)));
}

#[tokio::test]
async fn scripts_cannot_call_resolver_or_unapproved_routes() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    for (post, path) in [
        (true, "/download"),
        (true, "/info?more"),
        (true, "/other"),
        (false, "/list"),
    ] {
        let error = drive(&base, post).catalog(path, None).await.err().unwrap();
        assert!(matches!(
            error,
            Error::Script(trove_media_script::ScriptError::Denied)
        ));
    }
}

#[tokio::test]
async fn mount_filters_nested_fields_and_rejects_objects_in_scalar_slots() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let source = source(
        &base,
        true,
        json!({"list":"/list","files":"/files"}),
        r#"
        export async function catalog(_,ctx) {
            const response=await ctx.http.postJson("/list",{body:{}});
            if(JSON.stringify(response).includes("private")) throw Error();
            return {items:[{key:"file:item",title:response.data.content[0].name,folder:false}]};
        }"#,
    );
    let server = tokio::spawn(async move {
        for name in [json!("movie"), json!({"url":"private"})] {
            let page = json!({"code":200,"data":{"total":1,"content":[{"name":name,"is_dir":false,"sign":"private"}],"url":"private"}});
            reply(&listener, "post /list ", &page.to_string(), false).await;
        }
    });
    assert_eq!(
        source.catalog("", None).await.unwrap().items[0].title,
        "movie"
    );
    assert!(source.catalog("", None).await.is_err());
    server.await.unwrap();
}

#[test]
fn directory_routes_are_distinct_literal_paths() {
    for list in [
        "/DOWNLOAD",
        "//remote",
        "/list?full",
        "/%2f",
        "/../list",
        "list",
    ] {
        let manifest = json!({"id":"directory","version":"1","apiVersion":1,"entry":"main.js",
            "permissions":{"network":[]},"capabilities":["catalog","resolveStream","detail"],
            "directory":{"list":list,"info":"/info","download":"/download"}});
        assert!(matches!(
            Package::parse(&manifest.to_string(), Some(SCRIPT)),
            Err(Error::Invalid)
        ));
    }
}

#[tokio::test]
async fn direct_streams_and_unbound_plans_cannot_replace_directory_resolution() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let script = r#"
        export function catalog({title}) {
            if (title === "direct") return {items:[{key:"file:d:item",title,folder:false,stream:"/file"}]};
            if (title === "mismatch") return {items:[{key:"file:d:item",title,folder:true}]};
            return {items:[{key:"file:d:"+title,title,folder:false}]};
        }
        export function resolveStream({key}, ctx) {
            return {request:{url:ctx.config.baseUrl+(key.endsWith("path")?"info":"download"),method:"POST",
                body:{drive_id:"d",file_id:"path",expire_sec:60}},urlPointer:"/url"};
        }"#;
    let provider = source(
        &base,
        true,
        json!({"info":"/info","list":"/list","download":"/download"}),
        script,
    );
    for title in ["direct", "mismatch"] {
        assert!(matches!(
            provider.catalog(title, None).await,
            Err(Error::Invalid)
        ));
    }
    for title in ["path", "item"] {
        let page = provider.catalog(title, None).await.unwrap();
        assert!(matches!(page.items[0].open().await, Err(Error::Denied)));
    }
}

#[tokio::test]
async fn fingerprints_are_explicit_validated_and_package_scoped() {
    use trove_media_library::MetadataLookupKey::{ContentHash, Url};
    let scraper = |keys: Value| {
        let manifest = json!({"id":"lookup","version":"1","apiVersion":1,"entry":"main.js",
            "permissions":{"network":[]},"capabilities":["lookupMetadata"],"lookupKeys":keys});
        let script = r#"export function lookupMetadata({key}) {
            return [{id:key.kind,title:key.algorithm+" "+key.digest}];
        }"#;
        let package = Package::parse(&manifest.to_string(), Some(script)).unwrap();
        let digest = package.preview().digest.clone();
        package
            .approve(Approval {
                digest,
                instance: "lookup".into(),
                base: "https://example.invalid".into(),
                allow_local: false,
                allow_post: false,
                scraper_id: None,
            })
            .unwrap()
    };
    let source = scraper(json!(["content_hash", "url"]));
    let key = |algorithm: &str, digest: &str| ContentHash {
        algorithm: algorithm.into(),
        digest: digest.into(),
    };
    let sample = "aBCd0123456789Ef";
    for (algorithm, digest) in [
        ("sha-256", sample.to_string()),
        ("a".repeat(32).as_str(), sample.repeat(8)),
    ] {
        let rows = source.lookup(key(algorithm, &digest)).await.unwrap();
        assert_eq!(rows[0].id, "content_hash");
        assert_eq!(rows[0].title, format!("{algorithm} {digest}"));
    }
    for algorithm in ["", "a/b", "not ascii", "é", &"a".repeat(33)] {
        assert_eq!(
            source.lookup(key(algorithm, sample)).await,
            Err(Error::Invalid)
        );
    }
    for digest in [
        "abc",
        "g123456789abcdef",
        "0123456789abcdef0",
        &"f".repeat(130),
    ] {
        assert_eq!(
            source.lookup(key("sha256", digest)).await,
            Err(Error::Invalid)
        );
    }
    assert_eq!(
        scraper(json!(["url"])).lookup(key("sha256", sample)).await,
        Err(Error::Unsupported)
    );
    assert_eq!(
        source
            .lookup(Url {
                url: "https://example.invalid/path?private".into()
            })
            .await,
        Err(Error::Invalid)
    );
}

const SAME: &str = "206 Partial Content\r\nETag: \"one\"\r\nContent-Range: bytes 0-0/3";

async fn issue(listener: &TcpListener, token: &str) {
    let url = format!("http://{}/bytes?t={token}", listener.local_addr().unwrap());
    reply(
        listener,
        "post /download ",
        &json!({"url":url}).to_string(),
        false,
    )
    .await;
}

async fn expired(listener: &TcpListener) -> (Arc<Source>, Arc<MediaSession>, ReadTask) {
    let base = format!("http://{}", listener.local_addr().unwrap());
    let source = drive(&base, true);
    let file = &source.catalog("renew", None).await.unwrap().items[0];
    let (opened, ()) = tokio::join!(file.open(), async {
        issue(listener, "old").await;
        respond(listener, "get /bytes?t=old ", "x", SAME, None).await;
    });
    let session = opened.unwrap().session;
    let read = session
        .read_at(session.snapshot().generation, 1, 2, WorkPriority::Visible)
        .unwrap();
    respond(
        listener,
        "get /bytes?t=old ",
        "",
        "403 Forbidden",
        Some("1-2"),
    )
    .await;
    (source, session, read)
}

#[tokio::test]
async fn expired_original_recovers_with_the_same_revision() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (_source, session, read) = expired(&listener).await;
    issue(&listener, "new").await;
    respond(&listener, "get /bytes?t=new ", "x", SAME, Some("0-0")).await;
    respond(
        &listener,
        "get /bytes?t=new ",
        "yz",
        "206 Partial Content\r\nETag: \"one\"\r\nContent-Range: bytes 1-2/3",
        Some("1-2"),
    )
    .await;
    let result = read.wait().await.unwrap();
    assert_eq!(result.bytes().unwrap(), b"yz");
    drop(result);
    session.close().await.unwrap();
}

#[tokio::test]
async fn renewed_original_requires_the_pinned_revision_and_size_before_retry() {
    for status in [
        "206 Partial Content\r\nETag: \"two\"\r\nContent-Range: bytes 0-0/3",
        "206 Partial Content\r\nContent-Range: bytes 0-0/3",
        "206 Partial Content\r\nETag: \"one\"\r\nContent-Range: bytes 0-0/4",
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (_source, session, read) = expired(&listener).await;
        issue(&listener, "new").await;
        respond(&listener, "get /bytes?t=new ", "y", status, Some("0-0")).await;
        drop(listener);
        assert!(matches!(read.wait().await, Err(MediaError::SourceChanged)));
        session.close().await.unwrap();
    }
}

#[tokio::test]
async fn renewed_original_retries_only_once() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (_source, session, read) = expired(&listener).await;
    issue(&listener, "new").await;
    respond(&listener, "get /bytes?t=new ", "x", SAME, Some("0-0")).await;
    respond(
        &listener,
        "get /bytes?t=new ",
        "",
        "401 Unauthorized",
        Some("1-2"),
    )
    .await;
    let result = tokio::time::timeout(std::time::Duration::from_secs(3), read.wait())
        .await
        .unwrap();
    assert!(matches!(result, Err(MediaError::Io)));
    session.close().await.unwrap();
}

#[tokio::test]
async fn cancellation_and_disable_drain_pending_renewal() {
    for disable in [false, true] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (source, session, read) = expired(&listener).await;
        let _pending = request(&listener, "post /download ", None).await;
        tokio::time::timeout(std::time::Duration::from_secs(3), async {
            if disable {
                source.disable().await;
            } else {
                read.cancel();
            }
            assert!(matches!(read.wait().await, Err(MediaError::Cancelled)));
            session.close().await.unwrap();
        })
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn renewal_rejects_another_origin_without_contacting_it() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let other = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (_source, session, read) = expired(&listener).await;
    let url = format!("http://{}/bytes?t=new", other.local_addr().unwrap());
    reply(
        &listener,
        "post /download ",
        &json!({"url":url}).to_string(),
        false,
    )
    .await;
    tokio::select! {
        _ = other.accept() => panic!("contacted a different origin"),
        result = read.wait() => assert!(result.is_err()),
    }
    session.close().await.unwrap();
}

#[tokio::test]
async fn approved_scraper_scores_conflicting_ids_and_keeps_provenance() {
    use trove_core::library::media::metadata::scoring::Recommendation;
    let manifest = json!({"id":"lookup","version":"1","apiVersion":1,"entry":"main.js",
        "permissions":{"network":[]},"capabilities":["lookupMetadata"],"lookupKeys":["title_hints"]});
    let script = r#"export function lookupMetadata({key}) {
        const author={external_id:"actor.1",display_name:"Lee",role:"actor"};
        return ["a","b"].map(id=>({id,title:key.hints.title,year:2026,authors:[author]}));
    }"#;
    let package = Package::parse(&manifest.to_string(), Some(script)).unwrap();
    let digest = package.preview().digest.clone();
    let source = package
        .approve(Approval {
            digest: digest.clone(),
            instance: "lookup".into(),
            base: "https://example.invalid".into(),
            allow_local: false,
            allow_post: false,
            scraper_id: None,
        })
        .unwrap();
    let key=serde_json::from_value(json!({"kind":"title_hints","hints":{"title":"Harbor","published_year":2026,"authors":["Lee"]}})).unwrap();
    let rows = source.lookup(key).await.unwrap();
    assert_eq!(rows.len(), 2);
    for row in &rows {
        assert_eq!(row.score.confidence_bps, 9400);
        assert_eq!(row.score.recommendation, Recommendation::Medium);
        assert_eq!(row.patch.authors[0].display_name, "Lee");
        assert_eq!(row.approved(&digest).unwrap().provider, source.id());
    }
    assert_ne!(
        rows[0].approved(&digest).unwrap().revision,
        rows[1].approved(&digest).unwrap().revision
    );
}
