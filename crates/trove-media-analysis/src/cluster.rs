//! Anti-daisy-chain similarity clustering and within-cluster clarity ranking.
//!
//! Operates directly on unique `(media_kind, cas_hash)` groups (`CasGroup`):
//! - Every emitted cluster across ALL 4 tiers MUST span at least 2 distinct
//!   `cas_hash` values (pure byte-identical same-BLAKE3 files share one CAS
//!   object and occupy zero extra disk space, so they are never emitted as
//!   standalone clusters).
//! - Inside each emitted cluster, at most 1 canonical representative file
//!   (`groups[g].best_file_idx`) is emitted per unique `CasGroup` (`cas_hash`).
//! - Perceptual undirected tiers (`01-exact`, `02-high-similar`): connected
//!   components on `CasGroup` nodes with majority-degree pruning
//!   (`deg(v) >= ceil((|C| - 1) / 2)`), recursively splitting residual subgraphs
//!   so bridged clusters separate cleanly.
//! - Hub-centered tiers (`03-clip-overlap`, `04-edit-match`): group overlapping
//!   clips around their canonical longest source video, or re-edit matches around
//!   their highest-degree hub.
//! - Within-cluster clarity ranking:
//!   `(clarity_score DESC, effective_resolution DESC, bitrate_bps DESC, file_size DESC, file_item_id ASC)`.
//! - Reclaimable storage savings:
//!   sum of `file_size` across all unique `CasGroup`s in the cluster MINUS the
//!   `file_size` of rank #1 (the highest-clarity winning `CasGroup`).

use crate::{
    contract::{CLARITY_FLAG_UPSCALE_SUSPECTED, MediaKind, SimilarityTier, is_empty_media_file},
    index::PairMatch,
};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use trove_core::library::catalog::facts::{sim_ignore_signature, sim_savings_band};

/// File-level metadata supplied to the clusterer.
#[derive(Clone, Debug)]
pub struct ClusterInputItem {
    pub file_item_id: String,
    pub cas_hash: String,
    pub media_kind: MediaKind,
    pub file_size: u64,
    pub duration_ms: u64,
    pub clarity_score: i64,
    pub clarity_grade: String,
    pub clarity_flags: i64,
    pub effective_resolution: i64,
    pub bitrate_bps: u64,
}

/// One ranked member inside a computed similarity cluster.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RankedClusterMember {
    pub file_item_id: String,
    pub rank: i64,
    pub clarity_score: i64,
    pub clarity_grade: String,
    pub effective_resolution: i64,
    pub similarity_bps: i64,
    pub overlap_ms: Option<i64>,
    pub match_note: Option<String>,
}

/// One computed similarity cluster (before monotonic `cluster_num` assignment).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ComputedCluster {
    pub tier: SimilarityTier,
    pub media_kind: MediaKind,
    /// Deterministic BLAKE3 signature of `(tier, media_kind, sorted file_item_ids)`.
    pub signature: String,
    /// Reclaimable duplicate storage bytes (sum of unique CAS group sizes minus rank #1 size).
    pub reclaimable_bytes: u64,
    /// Fixed descending savings band directory key (`01-2GB+`..`05-under-50MB`).
    pub savings_band: String,
    /// Deterministic BLAKE3 signature of `(tier, unique cas_hashes)` for CRDT ignore matching.
    pub ignore_signature: String,
    pub members: Vec<RankedClusterMember>,
}

#[derive(Clone, Debug)]
struct CasGroup {
    /// Index of the best-ranked canonical representative file for this `cas_hash`.
    best_file_idx: usize,
    duration_ms: u64,
    clarity_score: i64,
}

#[derive(Clone, Debug)]
struct GroupEdge {
    u: usize,
    v: usize,
    similarity_bps: i64,
    overlap_ms: Option<i64>,
    match_note: Option<String>,
    /// For `ClipOverlap`, `CasGroup` index of the longer source hub.
    hub_group: Option<usize>,
}

type UndirectedGroupCluster = (Vec<usize>, HashMap<(usize, usize), GroupEdge>);

/// Compute all 4 tiers of similarity clusters from discovered files + MIH `PairMatch`es
/// keyed by `cas_hash` (in `PairMatch::id_a` / `id_b`), requiring `>= 2` distinct
/// `cas_hash` values per cluster and emitting 1 canonical representative file per `CasGroup`.
pub fn build_clusters(
    items: &[ClusterInputItem],
    cas_matches: &[PairMatch],
) -> Vec<ComputedCluster> {
    if items.len() < 2 || cas_matches.is_empty() {
        return Vec::new();
    }

    // 1. Group files by unique `(media_kind, cas_hash)` in O(N), strictly excluding
    //    0-byte and empty-BLAKE3 stubs, selecting 1 canonical representative per `CasGroup`.
    let mut group_id_by_key: HashMap<(MediaKind, String), usize> = HashMap::new();
    let mut groups: Vec<CasGroup> = Vec::new();
    let mut file_to_group: Vec<usize> = vec![usize::MAX; items.len()];

    for (f_idx, item) in items.iter().enumerate() {
        if is_empty_media_file(item.file_size, &item.cas_hash) {
            continue;
        }
        let key = (item.media_kind, item.cas_hash.clone());
        let g_idx = if let Some(&existing) = group_id_by_key.get(&key) {
            if compare_items(&items[f_idx], &items[groups[existing].best_file_idx]).is_lt() {
                groups[existing].best_file_idx = f_idx;
            }
            groups[existing].duration_ms = groups[existing].duration_ms.max(item.duration_ms);
            groups[existing].clarity_score = groups[existing].clarity_score.max(item.clarity_score);
            existing
        } else {
            let idx = groups.len();
            group_id_by_key.insert(key, idx);
            groups.push(CasGroup {
                best_file_idx: f_idx,
                duration_ms: item.duration_ms,
                clarity_score: item.clarity_score,
            });
            idx
        };
        file_to_group[f_idx] = g_idx;
    }

    if groups.len() < 2 {
        return Vec::new();
    }

    // 2. Map MIH CAS-level matches directly to `CasGroup` edges (zero file-pair expansion!).
    let mut exact_edges: Vec<GroupEdge> = Vec::new();
    let mut high_edges: Vec<GroupEdge> = Vec::new();
    let mut clip_edges: Vec<GroupEdge> = Vec::new();
    let mut edit_edges: Vec<GroupEdge> = Vec::new();

    for pm in cas_matches {
        let Some(&ga) = group_id_by_key.get(&(pm.media_kind, pm.id_a.clone())) else {
            continue;
        };
        let Some(&gb) = group_id_by_key.get(&(pm.media_kind, pm.id_b.clone())) else {
            continue;
        };
        if ga == gb {
            continue;
        }
        let hub_group = if pm.tier == SimilarityTier::ClipOverlap {
            Some(if pm.a_is_longer_hub { ga } else { gb })
        } else {
            None
        };
        let edge = GroupEdge {
            u: ga.min(gb),
            v: ga.max(gb),
            similarity_bps: pm.similarity_bps,
            overlap_ms: pm.overlap_ms,
            match_note: pm.match_note.clone(),
            hub_group,
        };
        match pm.tier {
            SimilarityTier::Exact => exact_edges.push(edge),
            SimilarityTier::HighSimilar => high_edges.push(edge),
            SimilarityTier::ClipOverlap => clip_edges.push(edge),
            SimilarityTier::EditMatch => edit_edges.push(edge),
        }
    }

    let mut out = Vec::new();
    // Coverage tracked strictly at unique `CasGroup` pair granularity (never k*(k-1)/2 file pairs).
    let mut covered_group_pairs: HashSet<(usize, usize)> = HashSet::new();
    // Map each `CasGroup` to its canonical `01-exact` representative `CasGroup` for clip-hub dedup.
    let mut exact_canonical_group: HashMap<usize, usize> = HashMap::new();

    // 3. Tier 1 (`01-exact`) perceptual clusters over `>= 2` distinct `CasGroup` nodes
    //    (1 canonical representative file per unique `cas_hash`).
    let exact_group_clusters = cluster_undirected_majority_degree(&exact_edges);
    for (g_nodes, g_edge_map) in exact_group_clusters {
        let rep_files: Vec<usize> = g_nodes.iter().map(|&g| groups[g].best_file_idx).collect();
        let Some(cluster) = finalize_cluster(
            SimilarityTier::Exact,
            items,
            &file_to_group,
            &rep_files,
            &g_edge_map,
            None,
        ) else {
            continue;
        };
        if let Some(best_id) = cluster.members.first().map(|m| m.file_item_id.as_str())
            && let Some(&best_f_idx) = rep_files
                .iter()
                .find(|&&fi| items[fi].file_item_id == best_id)
        {
            let rep_group = file_to_group[best_f_idx];
            for &g in &g_nodes {
                exact_canonical_group.insert(g, rep_group);
            }
        }
        mark_covered_group_pairs(&g_nodes, &mut covered_group_pairs);
        out.push(cluster);
    }

    // 4. Tier 2 (`02-high-similar`) over `CasGroup` nodes, excluding pairs already in `01-exact`.
    let filtered_high: Vec<GroupEdge> = high_edges
        .into_iter()
        .filter(|e| !covered_group_pairs.contains(&(e.u.min(e.v), e.u.max(e.v))))
        .collect();
    for (g_nodes, g_edge_map) in cluster_undirected_majority_degree(&filtered_high) {
        if all_group_pairs_covered(&g_nodes, &covered_group_pairs) {
            continue;
        }
        let rep_files: Vec<usize> = g_nodes.iter().map(|&g| groups[g].best_file_idx).collect();
        if let Some(cluster) = finalize_cluster(
            SimilarityTier::HighSimilar,
            items,
            &file_to_group,
            &rep_files,
            &g_edge_map,
            None,
        ) {
            out.push(cluster);
            mark_covered_group_pairs(&g_nodes, &mut covered_group_pairs);
        }
    }

    // 5. Tier 3 (`03-clip-overlap`): hub-centered on canonical longest source `CasGroup`.
    let mut clips_by_hub: BTreeMap<usize, Vec<(usize, GroupEdge)>> = BTreeMap::new();
    let mut clip_best_hub: HashMap<usize, (usize, GroupEdge)> = HashMap::new();
    for e in clip_edges {
        let pair = (e.u.min(e.v), e.u.max(e.v));
        if covered_group_pairs.contains(&pair) {
            continue;
        }
        let raw_hub = e.hub_group.unwrap_or_else(|| {
            if groups[e.u].duration_ms >= groups[e.v].duration_ms {
                e.u
            } else {
                e.v
            }
        });
        let clip_g = if raw_hub == e.u { e.v } else { e.u };
        let hub_g = *exact_canonical_group.get(&raw_hub).unwrap_or(&raw_hub);
        if hub_g == clip_g {
            continue;
        }
        clip_best_hub
            .entry(clip_g)
            .and_modify(|cur| {
                let better = (
                    groups[hub_g].duration_ms,
                    groups[hub_g].clarity_score,
                    e.similarity_bps,
                    std::cmp::Reverse(items[groups[hub_g].best_file_idx].file_item_id.as_str()),
                ) > (
                    groups[cur.0].duration_ms,
                    groups[cur.0].clarity_score,
                    cur.1.similarity_bps,
                    std::cmp::Reverse(items[groups[cur.0].best_file_idx].file_item_id.as_str()),
                );
                if better {
                    *cur = (hub_g, e.clone());
                }
            })
            .or_insert((hub_g, e));
    }
    for (clip_g, (hub_g, edge)) in clip_best_hub {
        clips_by_hub.entry(hub_g).or_default().push((clip_g, edge));
    }
    for (hub_g, clip_entries) in clips_by_hub {
        if clip_entries.is_empty() {
            continue;
        }
        let hub_file = groups[hub_g].best_file_idx;
        let mut g_nodes = vec![hub_g];
        let mut rep_files = vec![hub_file];
        let mut g_edge_map: HashMap<(usize, usize), GroupEdge> = HashMap::new();
        for (clip_g, edge) in clip_entries {
            g_nodes.push(clip_g);
            rep_files.push(groups[clip_g].best_file_idx);
            g_edge_map.insert((hub_g.min(clip_g), hub_g.max(clip_g)), edge);
        }
        if let Some(cluster) = finalize_cluster(
            SimilarityTier::ClipOverlap,
            items,
            &file_to_group,
            &rep_files,
            &g_edge_map,
            Some(hub_file),
        ) {
            out.push(cluster);
            mark_covered_group_pairs(&g_nodes, &mut covered_group_pairs);
        }
    }

    // 6. Tier 4 (`04-edit-match`): hub-centered greedy star grouping on `CasGroup` nodes.
    let mut edit_adj: BTreeMap<usize, Vec<(usize, GroupEdge)>> = BTreeMap::new();
    for e in edit_edges {
        let pair = (e.u.min(e.v), e.u.max(e.v));
        if covered_group_pairs.contains(&pair) {
            continue;
        }
        edit_adj.entry(e.u).or_default().push((e.v, e.clone()));
        edit_adj.entry(e.v).or_default().push((e.u, e));
    }
    let mut assigned_edit: HashSet<usize> = HashSet::new();
    loop {
        let best_hub = edit_adj
            .iter()
            .filter(|&(&g, _)| !assigned_edit.contains(&g))
            .filter_map(|(&g, nbrs)| {
                let deg = nbrs
                    .iter()
                    .filter(|(nb, _)| !assigned_edit.contains(nb))
                    .count();
                if deg == 0 {
                    None
                } else {
                    Some((
                        deg,
                        groups[g].duration_ms,
                        groups[g].clarity_score,
                        std::cmp::Reverse(items[groups[g].best_file_idx].file_item_id.as_str()),
                        g,
                    ))
                }
            })
            .max()
            .map(|t| t.4);
        let Some(hub_g) = best_hub else {
            break;
        };
        let hub_file = groups[hub_g].best_file_idx;
        let mut rep_files = vec![hub_file];
        let mut g_edge_map: HashMap<(usize, usize), GroupEdge> = HashMap::new();
        assigned_edit.insert(hub_g);
        if let Some(nbrs) = edit_adj.get(&hub_g) {
            for (nb, edge) in nbrs {
                if assigned_edit.insert(*nb) {
                    rep_files.push(groups[*nb].best_file_idx);
                    g_edge_map.insert((hub_g.min(*nb), hub_g.max(*nb)), edge.clone());
                }
            }
        }
        if let Some(cluster) = finalize_cluster(
            SimilarityTier::EditMatch,
            items,
            &file_to_group,
            &rep_files,
            &g_edge_map,
            Some(hub_file),
        ) {
            out.push(cluster);
        }
    }

    // Deterministic output ordering across runs (largest reclaimable savings first per tier).
    out.sort_by(|a, b| {
        a.tier
            .cmp(&b.tier)
            .then_with(|| a.media_kind.cmp(&b.media_kind))
            .then_with(|| b.reclaimable_bytes.cmp(&a.reclaimable_bytes))
            .then_with(|| b.members.len().cmp(&a.members.len()))
            .then_with(|| a.signature.cmp(&b.signature))
    });
    out
}

fn compare_items(a: &ClusterInputItem, b: &ClusterInputItem) -> std::cmp::Ordering {
    b.clarity_score
        .cmp(&a.clarity_score)
        .then_with(|| b.effective_resolution.cmp(&a.effective_resolution))
        .then_with(|| b.bitrate_bps.cmp(&a.bitrate_bps))
        .then_with(|| b.file_size.cmp(&a.file_size))
        .then_with(|| a.file_item_id.cmp(&b.file_item_id))
}

/// Majority-degree anti-daisy-chain clustering for undirected graphs:
/// every emitted cluster `C` (`|C| >= 2`) satisfies `deg_C(v) >= ceil((|C| - 1) / 2)`.
///
/// Nodes pruned from a sparse/bridged component are collected into a residual
/// subgraph and recursively clustered so bridged dense cores split cleanly.
fn cluster_undirected_majority_degree(edges: &[GroupEdge]) -> Vec<UndirectedGroupCluster> {
    if edges.is_empty() {
        return Vec::new();
    }
    let mut edge_map: HashMap<(usize, usize), GroupEdge> = HashMap::new();
    let mut adj: BTreeMap<usize, BTreeSet<usize>> = BTreeMap::new();
    for e in edges {
        let key = (e.u.min(e.v), e.u.max(e.v));
        edge_map
            .entry(key)
            .and_modify(|cur| {
                if e.similarity_bps > cur.similarity_bps {
                    *cur = e.clone();
                }
            })
            .or_insert_with(|| e.clone());
        adj.entry(e.u).or_default().insert(e.v);
        adj.entry(e.v).or_default().insert(e.u);
    }

    let initial_nodes: BTreeSet<usize> = adj.keys().copied().collect();
    let mut work_queue: VecDeque<BTreeSet<usize>> = VecDeque::new();
    for comp in connected_components(&initial_nodes, &adj) {
        if comp.len() >= 2 {
            work_queue.push_back(comp);
        }
    }

    let mut clusters = Vec::new();
    while let Some(mut comp) = work_queue.pop_front() {
        if comp.len() < 2 {
            continue;
        }
        let mut residual: BTreeSet<usize> = BTreeSet::new();

        loop {
            if comp.len() < 2 {
                break;
            }
            let min_required_deg = (comp.len() - 1).div_ceil(2);
            let mut worst_node: Option<(usize, i64, usize)> = None;

            for &v in &comp {
                let mut deg = 0usize;
                let mut sim_sum = 0i64;
                if let Some(nbrs) = adj.get(&v) {
                    for &nb in nbrs {
                        if comp.contains(&nb) {
                            deg += 1;
                            if let Some(e) = edge_map.get(&(v.min(nb), v.max(nb))) {
                                sim_sum += e.similarity_bps;
                            }
                        }
                    }
                }
                if deg < min_required_deg {
                    let mean_sim = if deg > 0 { sim_sum / (deg as i64) } else { 0 };
                    let cand = (deg, mean_sim, v);
                    if worst_node.is_none_or(|cur| cand < cur) {
                        worst_node = Some(cand);
                    }
                }
            }

            let Some((_, _, drop_v)) = worst_node else {
                break;
            };
            comp.remove(&drop_v);
            residual.insert(drop_v);

            let sub_comps = connected_components(&comp, &adj);
            if sub_comps.len() > 1 {
                let mut iter = sub_comps.into_iter();
                let mut largest = iter.next().unwrap();
                for sc in iter {
                    if sc.len() > largest.len() {
                        if largest.len() >= 2 {
                            work_queue.push_back(largest);
                        } else {
                            residual.extend(largest);
                        }
                        largest = sc;
                    } else if sc.len() >= 2 {
                        work_queue.push_back(sc);
                    } else {
                        residual.extend(sc);
                    }
                }
                comp = largest;
            }
        }

        if comp.len() >= 2 {
            let nodes: Vec<usize> = comp.iter().copied().collect();
            let mut local_edges = HashMap::new();
            for i in 0..nodes.len() {
                for j in (i + 1)..nodes.len() {
                    let key = (nodes[i].min(nodes[j]), nodes[i].max(nodes[j]));
                    if let Some(e) = edge_map.get(&key) {
                        local_edges.insert(key, e.clone());
                    }
                }
            }
            clusters.push((nodes, local_edges));
        }

        if residual.len() >= 2 {
            for r_comp in connected_components(&residual, &adj) {
                if r_comp.len() >= 2 {
                    work_queue.push_back(r_comp);
                }
            }
        }
    }

    clusters
}

fn connected_components(
    allowed: &BTreeSet<usize>,
    adj: &BTreeMap<usize, BTreeSet<usize>>,
) -> Vec<BTreeSet<usize>> {
    let mut visited: HashSet<usize> = HashSet::with_capacity(allowed.len());
    let mut comps = Vec::new();
    for &start in allowed {
        if !visited.insert(start) {
            continue;
        }
        let mut comp = BTreeSet::new();
        let mut queue = VecDeque::new();
        queue.push_back(start);
        comp.insert(start);
        while let Some(v) = queue.pop_front() {
            if let Some(nbrs) = adj.get(&v) {
                for &nb in nbrs {
                    if allowed.contains(&nb) && visited.insert(nb) {
                        comp.insert(nb);
                        queue.push_back(nb);
                    }
                }
            }
        }
        comps.push(comp);
    }
    comps
}

fn finalize_cluster(
    tier: SimilarityTier,
    items: &[ClusterInputItem],
    file_to_group: &[usize],
    file_indices: &[usize],
    group_edge_map: &HashMap<(usize, usize), GroupEdge>,
    explicit_hub_file: Option<usize>,
) -> Option<ComputedCluster> {
    if file_indices.len() < 2 {
        return None;
    }
    let media_kind = items[file_indices[0]].media_kind;
    let mut sorted_files = file_indices.to_vec();
    sorted_files.sort_by(|&ai, &bi| compare_items(&items[ai], &items[bi]));

    // Guarantee at most 1 canonical representative per unique `cas_hash` and `>= 2` distinct CAS hashes.
    let mut seen_cas: BTreeSet<&str> = BTreeSet::new();
    sorted_files.retain(|&fi| seen_cas.insert(items[fi].cas_hash.as_str()));
    if sorted_files.len() < 2 {
        return None;
    }

    let anchor_file = explicit_hub_file
        .filter(|&hub| sorted_files.contains(&hub))
        .unwrap_or(sorted_files[0]);
    let anchor_group = file_to_group[anchor_file];

    let distinct_groups: Vec<usize> = {
        let mut s = BTreeSet::new();
        for &fi in &sorted_files {
            s.insert(file_to_group[fi]);
        }
        s.into_iter().collect()
    };
    if distinct_groups.len() < 2 {
        return None;
    }

    // Reclaimable bytes = sum of file_size across all unique CasGroups minus rank #1 (sorted_files[0]).
    let reclaimable_bytes: u64 = sorted_files
        .iter()
        .skip(1)
        .fold(0u64, |acc, &fi| acc.saturating_add(items[fi].file_size));
    let savings_band = sim_savings_band(reclaimable_bytes).to_owned();
    let ignore_signature = sim_ignore_signature(
        tier.as_str(),
        sorted_files.iter().map(|&fi| items[fi].cas_hash.as_str()),
    );

    let mut members = Vec::with_capacity(sorted_files.len());
    for (pos, &f_idx) in sorted_files.iter().enumerate() {
        let item = &items[f_idx];
        let g_idx = file_to_group[f_idx];
        let rank = (pos + 1) as i64;
        let is_upscale = (item.clarity_flags & CLARITY_FLAG_UPSCALE_SUSPECTED) != 0;

        let (similarity_bps, overlap_ms, mut match_note) = if f_idx == anchor_file {
            if explicit_hub_file.is_some() {
                let max_ov = group_edge_map.values().filter_map(|e| e.overlap_ms).max();
                (10_000, max_ov, None)
            } else {
                let best_edge = best_incident_group_edge(g_idx, &distinct_groups, group_edge_map);
                let sim = best_edge.map(|e| e.similarity_bps).unwrap_or(10_000);
                let ov = best_edge.and_then(|e| e.overlap_ms);
                let note = best_edge.and_then(|e| e.match_note.clone());
                (sim, ov, note)
            }
        } else if let Some(e) =
            group_edge_map.get(&(g_idx.min(anchor_group), g_idx.max(anchor_group)))
        {
            (e.similarity_bps, e.overlap_ms, e.match_note.clone())
        } else if let Some(e) = best_incident_group_edge(g_idx, &distinct_groups, group_edge_map) {
            (e.similarity_bps, e.overlap_ms, e.match_note.clone())
        } else {
            (0, None, None)
        };

        if is_upscale {
            match_note = match match_note {
                None => Some("UPSCALE?".into()),
                Some(existing) if !existing.contains("UPSCALE?") => {
                    Some(format!("{existing},UPSCALE?"))
                }
                other => other,
            };
        }

        members.push(RankedClusterMember {
            file_item_id: item.file_item_id.clone(),
            rank,
            clarity_score: item.clarity_score,
            clarity_grade: item.clarity_grade.clone(),
            effective_resolution: item.effective_resolution,
            similarity_bps,
            overlap_ms,
            match_note,
        });
    }

    let signature = compute_cluster_signature(
        tier,
        media_kind,
        members.iter().map(|m| m.file_item_id.as_str()),
    );

    Some(ComputedCluster {
        tier,
        media_kind,
        signature,
        reclaimable_bytes,
        savings_band,
        ignore_signature,
        members,
    })
}

fn best_incident_group_edge<'a>(
    group: usize,
    cluster_groups: &[usize],
    edge_map: &'a HashMap<(usize, usize), GroupEdge>,
) -> Option<&'a GroupEdge> {
    cluster_groups
        .iter()
        .filter(|&&other| other != group)
        .filter_map(|&other| edge_map.get(&(group.min(other), group.max(other))))
        .max_by_key(|e| e.similarity_bps)
}

fn mark_covered_group_pairs(groups: &[usize], covered: &mut HashSet<(usize, usize)>) {
    for i in 0..groups.len() {
        for j in (i + 1)..groups.len() {
            covered.insert((groups[i].min(groups[j]), groups[i].max(groups[j])));
        }
    }
}

fn all_group_pairs_covered(groups: &[usize], covered: &HashSet<(usize, usize)>) -> bool {
    for i in 0..groups.len() {
        for j in (i + 1)..groups.len() {
            if !covered.contains(&(groups[i].min(groups[j]), groups[i].max(groups[j]))) {
                return false;
            }
        }
    }
    true
}

/// Deterministic canonical cluster signature (sorted member IDs).
pub fn compute_cluster_signature<'a>(
    tier: SimilarityTier,
    media_kind: MediaKind,
    member_ids: impl IntoIterator<Item = &'a str>,
) -> String {
    let mut sorted: Vec<&str> = member_ids.into_iter().collect();
    sorted.sort_unstable();
    let mut hasher = blake3::Hasher::new();
    hasher.update(tier.as_str().as_bytes());
    hasher.update(b"\0");
    hasher.update(media_kind.as_str().as_bytes());
    for id in sorted {
        hasher.update(b"\0");
        hasher.update(id.as_bytes());
    }
    hasher.finalize().to_hex().to_string()
}
