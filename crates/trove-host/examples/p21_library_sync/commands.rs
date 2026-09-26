//! Bounded file control for the two owned child processes; never a sync engine.
use super::{Result, Role, Session, Stop, audit, bodies, check, evidence, io, ms, scenario};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    sync::atomic::Ordering,
    time::{Duration, Instant},
};
use trove_core::library::Library;
use weft_core::items::*;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
pub enum Command {
    FullCheck,
    Prepare,
    Offline,
    Network { zero_payload: bool },
    WaitGate,
    OpenGate,
    Pair,
    Gap,
    WaitOrganization,
    Select,
    WaitBodies,
    Disable,
    VerifyOffline,
    Enable,
    SaveFinal,
    Stop,
}

pub async fn serve(session: &mut Session, stop: &Stop) -> Result<Value> {
    let directory = session.path("control").join(session.args.role.label());
    let mut completed = 0_u64;
    for sequence in 1..=128 {
        let path = directory.join(format!("{sequence:04}.json"));
        while !path.try_exists()? {
            stop.check()?;
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let command: Command = io::read(&path, 2048)?;
        let at = Instant::now();
        let result = execute(session, &command, stop).await;
        let report = json!({"schema":1,"pid":std::process::id(),"sequence":sequence,
            "role":session.args.role,"command":command,"elapsed_ms":ms(at),
            "status":if result.is_ok(){"complete"}else{"failed"},
            "value":result.as_ref().ok(),"error":result.as_ref().err().map(ToString::to_string)});
        io::write(
            &directory.join(format!("{sequence:04}.result.json")),
            &report,
        )?;
        result?;
        completed += 1;
        if matches!(command, Command::Stop) {
            return Ok(json!({"commands_completed":completed,"terminal_stage":session.stage}));
        }
    }
    Err("control command bound exhausted".into())
}

async fn execute(s: &mut Session, command: &Command, stop: &Stop) -> Result<Value> {
    stop.check()?;
    match command {
        Command::FullCheck => {
            let source = s.args.role == Role::Source;
            check(
                matches!(
                    s.stage,
                    "source-original"
                        | "source-offline"
                        | "initial-converged"
                        | "offline-bodies-ready"
                ),
                "full check stage",
            )?;
            let offline = matches!(s.stage, "source-offline" | "offline-bodies-ready");
            let value = audit::projection(&s.owner, &s.corpus, stop).await?;
            let filename = if offline {
                "source-offline-projection.json"
            } else {
                "source-initial-projection.json"
            };
            if source {
                if !offline {
                    check(
                        value.ordered_projection_sha256 == s.corpus.original_projection,
                        "original full projection changed since raw-audit",
                    )?;
                }
                io::write(&s.path(filename), &value)?;
                s.stage = if offline {
                    "source-offline-audited"
                } else {
                    "source-audited"
                };
            } else {
                let expected: audit::Projection = io::read(&s.path(filename), 4096)?;
                check(
                    value == expected,
                    "full million Item/Entry/order identity mismatch",
                )?;
                let snapshot = s.expected(offline)?;
                check(
                    audit::witnesses(&s.owner, &s.corpus).await? == snapshot.witnesses,
                    "target witness mismatch",
                )?;
                if !offline {
                    bodies::verify(&s.client, &s.corpus.recipes, &snapshot.bodies, false).await?;
                }
                s.full_checked = true;
                s.stage = if offline {
                    "offline-audited"
                } else {
                    "initial-audited"
                };
            }
            Ok(
                json!({"projection":value,"cache":audit::cache(&s.owner).await?,
                "boundary":"Explicit complete identity/order scan; excluded from first-page and frontier timing."}),
            )
        }
        Command::Prepare => {
            check(
                s.stage == "source-audited",
                "source audit required before body preparation",
            )?;
            let value =
                scenario::prepare(&s.owner, &s.client, &s.corpus, &s.args.evidence_root, stop)
                    .await?;
            s.stage = "source-prepared";
            Ok(
                json!({"snapshot":value,"boundary":"Exactly three real nonempty source bodies, not all 99000."}),
            )
        }
        Command::Offline => {
            check(s.stage == "source-prepared", "source offline stage")?;
            let disabled: scenario::Snapshot =
                io::read(&s.path("disabled-target.json"), 1024 * 1024)?;
            check(
                scenario::converged(&disabled.state, &s.expected(false)?.state),
                "target disable witness does not match prepared source",
            )?;
            let value =
                scenario::offline(&s.owner, &s.client, &s.corpus, &s.args.evidence_root, stop)
                    .await?;
            s.stage = "source-offline";
            Ok(
                json!({"snapshot":value,"body_commands":66,"organization_commands":3,
                "boundary":"Real commit/retry receipts in offline-commands.ndjson; no manual Page/Import."}),
            )
        }
        Command::Network { zero_payload } => {
            let metrics = &s
                .service
                .as_ref()
                .ok_or("source network owner required")?
                .metrics;
            if *zero_payload {
                check(
                    metrics.payload_calls() == 0,
                    "unselected organization phase transferred body payload",
                )?;
            }
            Ok(metrics.snapshot())
        }
        Command::WaitGate => {
            check(s.stage == "source-prepared", "fragment gate source stage")?;
            let metrics = &s
                .service
                .as_ref()
                .ok_or("source network owner required")?
                .metrics;
            let began = Instant::now();
            while metrics.blocked.load(Ordering::SeqCst) == 0 || metrics.header_calls() == 0 {
                stop.check()?;
                check(
                    began.elapsed() <= s.limit(),
                    "operator gate wait limit reached",
                )?;
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            check(
                metrics.payload_calls() == 0,
                "body payload before selection",
            )?;
            let value = json!({"run_id":s.args.run_id,"network":metrics.snapshot()});
            io::write(&s.path("fragment-gate-witness.json"), &value)?;
            Ok(value)
        }
        Command::OpenGate => {
            check(s.stage == "source-prepared", "release gate stage")?;
            let closed: Value = io::read(&s.path("target-initial.json"), 1024 * 1024)?;
            check(
                closed["status"] == "complete"
                    && closed["operation"]["terminal_stage"] == "gap-observed",
                "target gap process must finish its owned close before releasing gate",
            )?;
            let metrics = &s
                .service
                .as_ref()
                .ok_or("source network owner required")?
                .metrics;
            check(
                metrics.blocked.load(Ordering::SeqCst) != 0,
                "no real blocked fragment",
            )?;
            metrics
                .remaining_fragments
                .store(u64::MAX, Ordering::SeqCst);
            Ok(metrics.snapshot())
        }
        Command::Pair => {
            check(
                s.stage == "target-new",
                "pair must be created only on the initial target",
            )?;
            s.organization_started = Instant::now();
            let status = scenario::pair(&s.client, &s.url, &s.token, &s.args.run_id, true).await?;
            s.stage = "target-paired";
            Ok(json!({"phase":status.phase,"pairing_id":status.pairing_id,
                "boundary":"Progress only; no durable/application assertion."}))
        }
        Command::Gap => {
            check(s.stage == "target-paired", "gap target stage")?;
            let gate: Value = io::read(&s.path("fragment-gate-witness.json"), 32 * 1024)?;
            check(gate["run_id"] == s.args.run_id, "gate run binding")?;
            let state = s.client.item_state(evidence::space()).await?;
            let pending = s
                .client
                .item_pending(PendingItems {
                    space: evidence::space(),
                    after: String::new(),
                    limit: 16,
                })
                .await?;
            check(
                state.head > 0
                    && state.pending > 0
                    && !scenario::converged(&state, &s.expected(false)?.state)
                    && pending
                        .entries
                        .iter()
                        .any(|p| !p.durable && !p.missing_fragments.is_empty()),
                "gate did not leave a real persisted missing-fragment operation",
            )?;
            let library = Library::local(s.owner.clone(), evidence::space().workspace_id);
            let page_at = Instant::now();
            let page = library.children(None, String::new(), 128).await?;
            let value = json!({"state":state,"pending":pending,"directory_page":page,
                "directory_query_ms":ms(page_at),"since_pair_ms":ms(s.organization_started),
                "boundary":"First sampled real page at the persisted gap; not a complete directory or full convergence."});
            io::write(&s.path("gap-target.json"), &value)?;
            s.stage = "gap-observed";
            Ok(value)
        }
        Command::WaitOrganization => {
            let offline = s.stage == "offline-catching";
            check(
                offline || s.stage == "target-resuming",
                "automatic organization wait stage",
            )?;
            let expected = s.expected(offline)?;
            let result = scenario::wait_organization(
                &s.owner,
                &expected,
                s.organization_started,
                s.limit(),
                stop,
            )
            .await?;
            s.stage = if offline {
                "offline-converged"
            } else {
                "initial-converged"
            };
            if !offline {
                bodies::verify(&s.client, &s.corpus.recipes, &expected.bodies, false).await?;
            }
            Ok(result)
        }
        Command::Select => {
            check(
                s.stage == "initial-audited" && s.full_checked,
                "initial full check required before selection",
            )?;
            s.body_started = Instant::now();
            for recipe in &s.corpus.recipes[..2] {
                let state = s
                    .client
                    .item_body_select(SelectItemBody {
                        key: bodies::key(recipe),
                        selected: true,
                    })
                    .await?;
                check(state.selected, "direct selection was not persisted")?;
            }
            s.stage = "selected";
            Ok(
                json!({"selected_ordinals":&evidence::DOC_ORDINALS[..2],"never_selected_ordinal":evidence::DOC_ORDINALS[2]}),
            )
        }
        Command::WaitBodies => {
            let offline = s.stage == "offline-converged";
            check(offline || s.stage == "selected", "body wait stage")?;
            let value = scenario::wait_bodies(
                &s.client,
                &s.corpus,
                &s.expected(offline)?,
                s.body_started,
                s.limit(),
                stop,
            )
            .await?;
            s.stage = if offline {
                "offline-bodies-ready"
            } else {
                "initial-bodies-ready"
            };
            Ok(value)
        }
        Command::Disable => {
            check(s.stage == "initial-bodies-ready", "disable stage")?;
            let phase = scenario::pair(&s.client, &s.url, &s.token, &s.args.run_id, false)
                .await?
                .phase;
            check(
                phase == "Disabled"
                    && scenario::peer(&s.client, &s.args.run_id).await? == "Disabled",
                "persistent disable did not finish old session close",
            )?;
            let expected = s.expected(false)?;
            bodies::verify(&s.client, &s.corpus.recipes, &expected.bodies, true).await?;
            let saved = scenario::Snapshot {
                state: s.client.item_state(evidence::space()).await?,
                witnesses: audit::witnesses(&s.owner, &s.corpus).await?,
                bodies: expected.bodies,
                organization_receipts: Vec::new(),
            };
            io::write(&s.path("disabled-target.json"), &saved)?;
            s.stage = "disabled";
            Ok(json!({"phase":phase,"snapshot":saved}))
        }
        Command::VerifyOffline => {
            check(s.stage == "disabled", "disabled stable observation stage")?;
            let saved: scenario::Snapshot = io::read(&s.path("disabled-target.json"), 1024 * 1024)?;
            let changed = s.expected(true)?;
            check(
                saved.state.applied_version != changed.state.applied_version
                    && changed.organization_receipts.len() == 3,
                "source did not commit the fixed offline backlog",
            )?;
            s.verify_target(&saved, false).await?;
            check(
                scenario::peer(&s.client, &s.args.run_id).await? == "Disabled",
                "offline pair changed",
            )?;
            s.stage = "offline-stable";
            Ok(
                json!({"state":saved.state,"offline_source":changed.state,"body_versions":saved.bodies}),
            )
        }
        Command::Enable => {
            check(
                s.stage == "target-disabled-reopened",
                "enable requires strict disabled reopen",
            )?;
            s.organization_started = Instant::now();
            s.body_started = s.organization_started;
            let phase = scenario::pair(&s.client, &s.url, &s.token, &s.args.run_id, true)
                .await?
                .phase;
            s.stage = "offline-catching";
            s.full_checked = false;
            Ok(
                json!({"phase":phase,"boundary":"Production pair resumes itself; transport scan cursor intentionally not persisted by driver."}),
            )
        }
        Command::SaveFinal => {
            check(
                s.stage == "offline-audited" && s.full_checked,
                "final checkpoint needs complete organization/body checks",
            )?;
            let expected = s.expected(true)?;
            let previous: scenario::Snapshot =
                io::read(&s.path("disabled-target.json"), 1024 * 1024)?;
            bodies::verify(&s.client, &s.corpus.recipes, &expected.bodies, true).await?;
            let changes = scenario::changes(&s.client, &previous.state, &expected).await?;
            let saved = scenario::Snapshot {
                state: s.client.item_state(evidence::space()).await?,
                witnesses: audit::witnesses(&s.owner, &s.corpus).await?,
                bodies: expected.bodies,
                organization_receipts: expected.organization_receipts,
            };
            io::write(&s.path("settled-target.json"), &saved)?;
            s.stage = "settled";
            Ok(json!({"snapshot":saved,"applied_changes":changes}))
        }
        Command::Stop => {
            check(
                matches!(
                    s.stage,
                    "source-offline-audited"
                        | "gap-observed"
                        | "offline-stable"
                        | "settled"
                        | "target-final"
                ),
                "stop before this process completed its assigned slice",
            )?;
            if let Some(service) = &s.service {
                check(
                    service.metrics.dropped_ack.load(Ordering::SeqCst) == 1,
                    "the one real post-commit lost ACK was not observed",
                )?;
            }
            Ok(json!({"terminal_stage":s.stage}))
        }
    }
}
