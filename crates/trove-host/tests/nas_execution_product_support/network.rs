use super::*;
use inputs::{Bootstrap, NasInput, NasRun, Preflight, require};
use serde::Serialize;
use std::net::{IpAddr, SocketAddr};
use subtle::ConstantTimeEq;
use trove_host::execution_placement::{
    control::{PlacementClient, PlacementScope},
    replication::{RetentionAccess, RetentionReceiver, control::RetentionControl},
};
use trove_management::{api as common, rpc::Authorizer};
use weft_core::{items::ItemSpaceKey, peer::PeerScope, proto::weft::items::v1 as wire};

pub(super) const SOURCE_PAIR: &str = "p25-execution-nas";
pub(super) const TARGET_PAIR: &str = "p25-save-local";

pub(super) fn space() -> ItemSpaceKey {
    ItemSpaceKey {
        app_id: "trove".into(),
        workspace_id: "p25".into(),
    }
}
fn scope() -> PeerScope {
    PeerScope {
        app_id: "trove".into(),
        workspace_id: "p25".into(),
    }
}

#[derive(Clone, PartialEq, Eq, Serialize)]
pub(super) struct PeerFact {
    pub app_id: String,
    pub workspace_id: String,
    pub node_id: String,
    pub service_generation: String,
}
impl From<weft_core::proto::weft::peers::v1::PeerIdentity> for PeerFact {
    fn from(value: weft_core::proto::weft::peers::v1::PeerIdentity) -> Self {
        Self {
            app_id: value.app_id,
            workspace_id: value.workspace_id,
            node_id: value.node_id,
            service_generation: value.service_generation,
        }
    }
}

fn routed(ip: IpAddr) -> bool {
    let ip = match ip {
        IpAddr::V6(v) => v.to_ipv4_mapped().map(IpAddr::V4).unwrap_or(ip),
        _ => ip,
    };
    !ip.is_loopback() && !ip.is_unspecified() && !ip.is_multicast()
}
fn origin(text: &str) -> TestResult<()> {
    let url = url::Url::parse(text).map_err(|_| Check("invalid explicit HTTPS origin"))?;
    let ip = match url.host() {
        Some(url::Host::Ipv4(ip)) => IpAddr::V4(ip),
        Some(url::Host::Ipv6(ip)) => IpAddr::V6(ip),
        _ => return Err(Box::new(Check("literal routed IP endpoint required"))),
    };
    require(
        url.scheme() == "https"
            && routed(ip)
            && url.username().is_empty()
            && url.password().is_none()
            && url.query().is_none()
            && url.fragment().is_none()
            && url.path() == "/"
            && url.port_or_known_default().is_some_and(|p| p != 0),
        "explicit non-loopback HTTPS origin required",
    )
}
fn token(reference: &FileRef) -> TestResult<String> {
    let text = reference.text(514)?;
    Ok(text
        .strip_suffix("\r\n")
        .or_else(|| text.strip_suffix('\n'))
        .unwrap_or(&text)
        .to_owned())
}

// The same validated read feeds both LAN and its RetentionControl authorizer.
fn authorizer(token: &str) -> Authorizer {
    let token = token.to_owned();
    Arc::new(move |context| {
        if context.header("x-weft-remote").is_some() || context.header("x-weft-pair").is_some() {
            return Err(weft_core::ConnectError::permission_denied(
                "retention cannot be forwarded",
            ));
        }
        let denied = || weft_core::ConnectError::unauthenticated("local retention bearer required");
        let mut values = context.headers().get_all("authorization").iter();
        let value = values.next().ok_or_else(denied)?;
        if values.next().is_some() {
            return Err(denied());
        }
        let (scheme, supplied) = value
            .to_str()
            .ok()
            .and_then(|v| v.split_once(' '))
            .ok_or_else(denied)?;
        if !scheme.eq_ignore_ascii_case("Bearer")
            || !bool::from(supplied.as_bytes().ct_eq(token.as_bytes()))
        {
            return Err(denied());
        }
        Ok(())
    })
}

pub(super) struct Server {
    pub url: String,
    pub listen: SocketAddr,
    pub peer: PeerFact,
    pub receiver: RetentionReceiver,
    pub stop: weft_core::CancellationToken,
    pub task: tokio::task::JoinHandle<std::io::Result<()>>,
}
impl Server {
    pub async fn start(
        host: &Arc<TroveHost>,
        input: &Bootstrap,
        nas_node: &str,
    ) -> TestResult<Self> {
        require(
            routed(input.local_advertise_ip),
            "explicit routable local target address required",
        )?;
        require(
            input.local_bind_ip.is_unspecified() || routed(input.local_bind_ip),
            "loopback listener refused",
        )?;
        let certificate = input.local_certificate_ref.text(64 * 1024)?;
        let key = input.local_private_key_ref.text(64 * 1024)?;
        let bearer = token(&input.local_token_ref)?;
        let config =
            weft_core::lan::LanConfig::from_pem(certificate.as_bytes(), key.as_bytes(), &bearer)?;
        let peer_scope = scope();
        let config = host.files().with_lan_files(
            config,
            peer_scope.app_id.clone(),
            peer_scope.workspace_id.clone(),
        )?;
        let owner = host.files().owner();
        require(
            owner.identity() != nas_node,
            "NAS and local target must be distinct owners",
        )?;
        let access = RetentionAccess {
            execution_node_id: nas_node.into(),
            space: space(),
            reverse_pairing_id: Some(SOURCE_PAIR.into()),
        };
        let receiver = RetentionReceiver::new(host.management(), owner.clone(), access.clone())?;
        let control = RetentionControl::new(receiver.clone(), access, authorizer(&bearer))?;
        let router = weft_core::rpc::router(weft_core::rpc::Handler::for_workspace(
            owner.clone(),
            false,
            peer_scope.app_id.clone(),
            peer_scope.workspace_id.clone(),
        ));
        let peer = weft_core::peer::PeerService::new(owner, peer_scope)?;
        let identity = PeerFact::from(peer.identity());
        let router = control.register(peer.register(router));
        let listener =
            tokio::net::TcpListener::bind(SocketAddr::new(input.local_bind_ip, 0)).await?;
        let listen = listener.local_addr()?;
        let url = format!(
            "https://{}",
            SocketAddr::new(input.local_advertise_ip, listen.port())
        );
        origin(&url)?;
        let stop = weft_core::CancellationToken::new();
        let task = tokio::spawn(weft_core::lan::serve_lan_service(
            listener,
            weft_core::rpc::configured_service(router),
            stop.clone(),
            config,
        ));
        Ok(Self {
            url,
            listen,
            peer: identity,
            receiver,
            stop,
            task,
        })
    }
}

pub(super) struct Connected {
    pub input: NasInput,
    pub peer: PeerFact,
    pub client: Client,
    pub control: PlacementClient,
}
impl Fixture {
    pub(super) async fn connect_nas(&mut self, input: NasInput) -> TestResult<Connected> {
        let run: NasRun = input.nas_run_ref.json()?;
        require(
            run.listen.port() != 0
                && run.management_socket.is_absolute()
                && run.platform_socket.is_absolute()
                && !run.writeback_enabled
                && !run.image_preview_enabled
                && run.remote_remux_enabled,
            "actual NAS remux-enabled readiness required",
        )?;
        origin(&input.endpoint.base_url)?;
        let certificate = input.endpoint.trusted_cert_ref.text(64 * 1024)?;
        let bearer = token(&input.endpoint.token_ref)?;
        let probe = Client::peer(&input.endpoint.base_url, &certificate, &bearer)?;
        self.clients.push(probe.clone());
        let peer = PeerFact::from(bounded("nas_peer", probe.peer_identity(scope())).await?);
        require(
            peer.app_id == "trove"
                && peer.workspace_id == "p25"
                && peer.node_id == self.nas_node
                && uuid::Uuid::parse_str(&peer.service_generation).is_ok(),
            "actual NAS Peer must match off-init",
        )?;
        preflight(&input.preflight, &peer.node_id)?;
        let owner = self.nodes[0].host.files().owner();
        bounded(
            "local_reverse_pair",
            owner.item_pair(wire::PairRequest {
                scope: Some(wire::ItemSpaceKey {
                    app_id: "trove".into(),
                    workspace_id: "p25".into(),
                    ..Default::default()
                })
                .into(),
                pairing_id: SOURCE_PAIR.into(),
                base_url: input.endpoint.base_url.clone(),
                trusted_cert_pem: certificate,
                bearer_token: bearer,
                enabled: true,
                ssh_loopback: false,
                ..Default::default()
            }),
        )
        .await?;
        let paired = bounded(
            "local_pair_client",
            Client::direct(owner).via_pair("trove", "p25", SOURCE_PAIR),
        )
        .await?;
        self.clients.push(paired.clone());
        let paired_peer =
            PeerFact::from(bounded("paired_nas_peer", paired.peer_identity(scope())).await?);
        require(
            peer == paired_peer,
            "reverse Pair reached a different NAS incarnation",
        )?;
        let control = PlacementClient::new(
            probe.clone(),
            PlacementScope {
                execution_node_id: peer.node_id.clone(),
                space: space(),
            },
        )?;
        Ok(Connected {
            input,
            peer,
            client: probe,
            control,
        })
    }
}

fn preflight(input: &Preflight, nas_node: &str) -> TestResult<()> {
    input.owner_record_ref.shape()?;
    let plugin: common::Plugin = input.plugin_registration_ref.json()?;
    require(
        plugin.plugin_id == "p25-fixture"
            && plugin.artifact == "v1"
            && !plugin.instance_id.is_empty()
            && plugin.capabilities.iter().any(|v| v == "discover")
            && plugin.capabilities.iter().any(|v| v == "read"),
        "actual original fixture registration required",
    )?;
    let mutation: common::Receipt = input.source_mutation_ref.json()?;
    let current: common::Record = input.source_get_ref.json()?;
    require(
        input.source_revision > 0
            && input.source.enabled
            && input.source.workspace_id == "p25"
            && input.source.execution_node_id == nas_node
            && input.source.provider == plugin.plugin_id
            && input.source.remote_id == "file",
        "Source must belong to the real NAS execution node",
    )?;
    let created = mutation
        .record
        .as_option()
        .ok_or(Check("mutation Source record missing"))?;
    for record in [created, &current] {
        let Some(common::record::Value::Source(source)) = &record.value else {
            return Err(Box::new(Check("actual Source DTO required")));
        };
        require(
            record.revision == input.source_revision && source.as_ref() == &input.source,
            "Source DTO/revision differs from original Mutation/Get",
        )?;
    }
    require(
        uuid::Uuid::parse_str(&mutation.command_id).is_ok() && mutation.sequence > 0,
        "actual mutation identity required",
    )
}
