use super::*;

fn supported_leaf(node: &Node) -> bool {
    match &node.operation {
        Operation::Members {
            name,
            open: MemberOpen::Directory { .. },
        } => matches!(name.tokens.as_slice(), [names::NameToken::Title]),
        Operation::Representations { name, .. } => matches!(
            name.tokens.as_slice(),
            [names::NameToken::OriginalName | names::NameToken::WorkLeaf]
                | [
                    names::NameToken::DateSourceLabel,
                    names::NameToken::OriginalName
                ]
        ),
        _ => false,
    }
}

impl<R: ViewRead> Views<'_, R> {
    /// Return only buckets proved complete in *every* contributing branch.
    /// An absent base must be resolved by the ordinary single-name lookup.
    pub(super) async fn batch_name_buckets(
        &self,
        plan: &ViewPlan,
        directory: &DirectoryKey,
        node: &Node,
        selection: &Selection,
        bases: &[String],
    ) -> Result<BTreeMap<String, Vec<ViewEntry>>, ConnectError> {
        let mut proved = BTreeMap::new();
        let mut leaves = Vec::new();
        match &node.operation {
            Operation::Branch {
                directories: false,
                branches,
            } if branches.len() <= 8 && branches.iter().all(|b| supported_leaf(&b.next)) => {
                for branch in branches {
                    let child = plan::child_key(
                        directory,
                        node,
                        GroupValue::Branch {
                            id: branch.id.clone(),
                        },
                        &branch.next,
                    );
                    let (_, selected) = self.resolve(plan, &child).await?;
                    leaves.push((&branch.next, child, selected));
                }
            }
            _ if supported_leaf(node) => leaves.push((node, directory.clone(), selection.clone())),
            _ => return Ok(proved),
        }
        'chunk: for chunk in bases.chunks(8) {
            if chunk.len() == 1 {
                continue;
            }
            let mut groups: BTreeMap<_, Vec<ViewEntry>> = chunk
                .iter()
                .map(|base| (base.clone(), Vec::new()))
                .collect();
            for (leaf, parent, selected) in &leaves {
                let rows = match Box::pin(
                    self.merged_name_rows(plan, parent, leaf, selected, chunk),
                )
                .await
                {
                    Ok(Some(rows)) => rows,
                    Ok(None) => continue 'chunk,
                    // A merged request can run out of predicate or hydration
                    // budget even when the independent requests are admissible.
                    Err(e)
                        if matches!(
                            e.code,
                            weft_core::ErrorCode::InvalidArgument
                                | weft_core::ErrorCode::ResourceExhausted
                        ) =>
                    {
                        continue 'chunk;
                    }
                    Err(e) => return Err(e),
                };
                for row in rows {
                    if let Some(bucket) = groups.get_mut(&row.name) {
                        bucket.push(row);
                        // The transparent namespace still has one per-base
                        // bound across branches. Let exact lookup decide it.
                        if bucket.len() > readable_names::BUCKET_LIMIT as usize {
                            continue 'chunk;
                        }
                    }
                }
            }
            for (base, group) in groups {
                let numbered = number_entries(group, &base)?;
                proved.insert(base, numbered);
            }
        }
        Ok(proved)
    }

    async fn merged_name_rows(
        &self,
        plan: &ViewPlan,
        parent: &DirectoryKey,
        leaf: &Node,
        selection: &Selection,
        bases: &[String],
    ) -> Result<Option<Vec<ViewEntry>>, ConnectError> {
        let limit = readable_names::BUCKET_LIMIT;
        match &leaf.operation {
            Operation::Members { name, open } => {
                let mut predicates = Vec::new();
                for base in bases {
                    let ItemPredicate::Or {
                        predicates: alternatives,
                    } = readable_names::title_predicate(base, name)?
                    else {
                        return Ok(None);
                    };
                    predicates.extend(alternatives);
                    if predicates.len() > 32 {
                        return Ok(None);
                    }
                }
                let mut selected = selection.clone();
                selected.narrow_units(ItemPredicate::Or { predicates });
                let page =
                    Box::pin(
                        self.reader
                            .members(selected, Vec::new(), String::new(), limit),
                    )
                    .await?;
                if page.has_more || page.entries.len() > limit as usize {
                    return Ok(None);
                }
                Ok(Some(
                    Box::pin(self.member_entries(
                        DirectoryRead {
                            plan,
                            directory: parent,
                            node: leaf,
                        },
                        selection,
                        name,
                        open,
                        page.entries,
                    ))
                    .await?,
                ))
            }
            Operation::Representations { name, policy } => {
                let mut candidates = Vec::new();
                for base in bases {
                    candidates.extend(file_names::candidates_with(
                        base,
                        name,
                        file_names::Context::Binding,
                        &plan.definition.providers,
                    )?);
                    if candidates.len() > 16 {
                        return Ok(None);
                    }
                }
                if candidates.is_empty() {
                    return Ok(Some(Vec::new()));
                }
                // OriginalName and WorkLeaf predicates all have the same
                // binding owner. This union includes the cold query for every
                // base, including prefix/ordinal false positives before render.
                let page = Box::pin(self.reader.bindings(
                    selection.clone(),
                    policy.clone(),
                    Some(name_filter(&candidates)),
                    String::new(),
                    limit,
                ))
                .await?;
                if page.has_more || page.entries.len() > limit as usize {
                    return Ok(None);
                }
                Ok(Some(representation_entries(
                    page.entries,
                    name,
                    &plan.definition.providers,
                )?))
            }
            _ => Ok(None),
        }
    }
}
