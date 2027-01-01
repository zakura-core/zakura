//! Short-lived, coherent path and page reads that can finish while the chain advances.

use super::*;

/// Result of a target-first retained ancestry walk.
#[derive(Debug, Eq, PartialEq)]
pub(super) enum RetainedAncestry {
    /// Target-first path ending at the nearest retained locator or the finalized root.
    Path(Vec<Frontier>),
    /// No locator hash is on the target's retained ancestry, and none is finalized.
    NoLocator {
        /// Parents the walk read before it passed the lowest locator it holds.
        walked: u32,
    },
    /// Required retained history is missing.
    Pruned {
        /// Parents the walk read before it found the gap.
        walked: u32,
    },
    /// The walk passed the reserved range before it reached a locator or the finalized root.
    BeyondReserve,
}

/// The parents a target-first `path` holds: how many retained headers its walk
/// read below the target.
pub(super) fn walked(path: &[Frontier]) -> u32 {
    u32::try_from(path.len().saturating_sub(1)).unwrap_or(u32::MAX)
}

impl audit_snapshot::HeaderChainAuditSnapshot<'_> {
    /// Read target-first ancestry down to the nearest retained locator or the finalized root.
    ///
    /// The walk reads no parent below the lowest height where this node holds a locator
    /// hash, because no ancestor below it can be a locator. Every retained header descends
    /// from the finalized root, so a walk past that height could only end without an
    /// intersection. A locator this node holds none of costs one lookup per hash and no walk.
    ///
    /// `max_depth` bounds the walk for reserved capacity. The caller resolves finalized
    /// locators only when the walk ends at the finalized root.
    pub(super) fn retained_ancestry_to_nearest_locator(
        &self,
        target: HeaderNodeDisk,
        finalized: Frontier,
        locators: &HashSet<block::Hash>,
        max_depth: Option<u32>,
    ) -> Result<RetainedAncestry, HeaderChainStoreError> {
        let target_height = target.height;
        let floor = self.lowest_locator_height(target_height, finalized, locators)?;
        let mut path = vec![Frontier::new(target.height, target.hash)];
        let mut current = target;
        while current.height > floor && !locators.contains(&current.hash) {
            if max_depth.is_some_and(|max| target_height.0.saturating_sub(current.height.0) >= max)
            {
                return Ok(RetainedAncestry::BeyondReserve);
            }
            let Some(parent) = self.retained_path_node(current.parent_hash)? else {
                return Ok(RetainedAncestry::Pruned {
                    walked: walked(&path),
                });
            };
            if parent.height.next().ok() != Some(current.height) {
                return Err(StoreError::Incoherent(
                    "retained target path has non-contiguous heights",
                )
                .into());
            }
            path.push(Frontier::new(parent.height, parent.hash));
            current = parent;
        }
        if locators.contains(&current.hash) || path.last().copied() == Some(finalized) {
            return Ok(RetainedAncestry::Path(path));
        }
        // The walk stopped at `floor` above the root. A walk to the root would meet no
        // locator below `floor`, and it would pass the reserve if the root is deeper.
        if current.height > finalized.height {
            if max_depth.is_some_and(|max| target_height.0.saturating_sub(finalized.height.0) > max)
            {
                return Ok(RetainedAncestry::BeyondReserve);
            }
            return Ok(RetainedAncestry::NoLocator {
                walked: walked(&path),
            });
        }
        Ok(RetainedAncestry::Pruned {
            walked: walked(&path),
        })
    }

    /// The lowest height from the finalized root through `target_height` where a locator
    /// hash can lie on the target's ancestry, or `target_height` if none can.
    ///
    /// A retained locator gives its own height. A finalized locator gives the root's height,
    /// because the caller resolves it only after the walk reaches the root.
    fn lowest_locator_height(
        &self,
        target_height: block::Height,
        finalized: Frontier,
        locators: &HashSet<block::Hash>,
    ) -> Result<block::Height, HeaderChainStoreError> {
        let mut floor = target_height;
        for hash in locators {
            let retained = self
                .retained_path_node(*hash)?
                .map(|node| node.height)
                .filter(|height| *height >= finalized.height);
            let height = match retained {
                Some(height) => height,
                None if self
                    .finalized_frontier(*hash)?
                    .is_some_and(|frontier| frontier.height <= finalized.height) =>
                {
                    finalized.height
                }
                None => continue,
            };
            floor = floor.min(height);
        }
        Ok(floor)
    }
}

pub(super) struct HeaderPathReadSnapshot<'a> {
    disk: audit_snapshot::HeaderChainAuditSnapshot<'a>,
    auxiliary: HashMap<block::Hash, Vec<AuxDelivery>>,
}

impl HeaderChainReader {
    pub(super) fn capture_path_read(
        &self,
        cursor: &CanonicalHeaderPathCursor,
        max_count: u32,
    ) -> Result<HeaderPathReadSnapshot<'_>, HeaderChainStoreError> {
        let _writer = self
            .store
            .writer
            .lock()
            .map_err(|_| HeaderChainStoreError::WriterPoisoned)?;
        let engine = self
            .transition_engine
            .lock()
            .map_err(|_| HeaderChainStoreError::WriterPoisoned)?;
        let start = match cursor.position {
            CanonicalHeaderPathPosition::Retained { next } => next,
            CanonicalHeaderPathPosition::Finalized { .. } => 0,
            CanonicalHeaderPathPosition::Complete => cursor.retained_path.len(),
        };
        let count = usize::try_from(max_count).unwrap_or(usize::MAX);
        let auxiliary = cursor.retained_path[start..]
            .iter()
            .take(count)
            .map(|hash| (*hash, engine.aux_deliveries(*hash).to_vec()))
            .collect();
        // Capture authoritative outcomes and durable rows under the same commit barrier.
        // The snapshot lives only for this bounded page, never for an idle peer's lease.
        Ok(HeaderPathReadSnapshot {
            disk: self.store.audit_snapshot()?,
            auxiliary,
        })
    }
}

impl HeaderPathReadSnapshot<'_> {
    pub(super) fn read_page(
        &self,
        cursor: &CanonicalHeaderPathCursor,
        max_count: u32,
    ) -> Result<
        Option<(RetainedPathPage, CanonicalHeaderPathPosition, Frontier)>,
        HeaderChainStoreError,
    > {
        let count = usize::try_from(max_count).unwrap_or(usize::MAX);
        let mut headers = Vec::with_capacity(count);
        let mut aux_deliveries = Vec::with_capacity(count);
        let mut previous = cursor.last_frontier;
        let mut position = cursor.position;
        while headers.len() < count {
            let (frontier, header, deliveries) = match position {
                CanonicalHeaderPathPosition::Complete => break,
                CanonicalHeaderPathPosition::Finalized { next, end } => {
                    if next > end || previous.height.next().ok() != Some(next) {
                        return Err(StoreError::Incoherent(
                            "finalized header cursor has a non-contiguous height",
                        )
                        .into());
                    }
                    let hash = self
                        .disk
                        .finalized_hash(next)?
                        .ok_or(StoreError::Incoherent(
                            "finalized header cursor has a missing hash",
                        ))?;
                    let frontier = Frontier::new(next, hash);
                    let header = self.disk.finalized_header(frontier)?;
                    position = if next == end {
                        if cursor.retained_path.is_empty() {
                            CanonicalHeaderPathPosition::Complete
                        } else {
                            CanonicalHeaderPathPosition::Retained { next: 0 }
                        }
                    } else {
                        CanonicalHeaderPathPosition::Finalized {
                            next: next.next().map_err(|_| {
                                StoreError::Incoherent("finalized header cursor height overflowed")
                            })?,
                            end,
                        }
                    };
                    (frontier, header, Vec::new())
                }
                CanonicalHeaderPathPosition::Retained { next } => {
                    let hash = *cursor
                        .retained_path
                        .get(next)
                        .ok_or(StoreError::Incoherent(
                            "retained header cursor exceeded its immutable suffix",
                        ))?;
                    let item = if let Some(node) = self.disk.retained_path_node(hash)? {
                        let deliveries =
                            self.auxiliary.get(&hash).ok_or(StoreError::Incoherent(
                                "retained header cursor has no captured auxiliary state",
                            ))?;
                        let durable = self.disk.untrusted_aux_deliveries(hash)?;
                        if !auxiliary_rows_are_coherent(
                            &node.aux_delivery_ids,
                            deliveries,
                            &durable,
                        ) {
                            return Err(StoreError::Incoherent(
                                "retained node and auxiliary delivery index disagree",
                            )
                            .into());
                        }
                        (
                            Frontier::new(node.height, hash),
                            node.header,
                            deliveries.clone(),
                        )
                    } else if let Some(frontier) = self.disk.finalized_frontier(hash)? {
                        // Finalization can move a leased header out of the retained graph.
                        (frontier, self.disk.finalized_header(frontier)?, Vec::new())
                    } else {
                        // Full-state fork replacement may retire a leased losing branch.
                        return Ok(None);
                    };
                    position = if next.saturating_add(1) == cursor.retained_path.len() {
                        CanonicalHeaderPathPosition::Complete
                    } else {
                        CanonicalHeaderPathPosition::Retained {
                            next: next.saturating_add(1),
                        }
                    };
                    item
                }
            };
            if previous.height.next().ok() != Some(frontier.height)
                || header.previous_block_hash != previous.hash
            {
                return Err(
                    StoreError::Incoherent("header cursor has a non-contiguous item").into(),
                );
            }
            previous = frontier;
            headers.push(header);
            aux_deliveries.push(deliveries);
        }
        let complete = matches!(position, CanonicalHeaderPathPosition::Complete);
        if complete && previous != cursor.target {
            return Err(
                StoreError::Incoherent("header cursor completed before its exact target").into(),
            );
        }
        Ok(Some((
            RetainedPathPage {
                lease_id: cursor.lease_id,
                common_ancestor: cursor.last_frontier,
                target: cursor.target,
                scope: cursor.scope,
                headers,
                aux_deliveries,
                complete,
            },
            position,
            previous,
        )))
    }
}
