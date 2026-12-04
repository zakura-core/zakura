//! Prepared header insertion and atomic auxiliary delivery admission.

use super::super::{
    AuxiliaryViolation, HeaderPathKind, HeaderPathProblem, HeaderValidationCheck, HeaderViolation,
    InvalidTransitionEvidence, TransitionFailure,
};
use chrono::Duration;
use std::collections::{HashMap, HashSet};

use crate::graph::HeaderGraphView;
use crate::{BodyValidationState, Frontier, GraphError, HeaderValidationState, TargetCompletion};

use super::super::projected_state::ProjectedTransitionState;
use super::header_validation::{
    anchor_reasons, check_contextual_difficulty_and_time, retained_header_context,
};
use super::EventProjectionContext;

/// Admit a prepared header batch and any accompanying unauthenticated auxiliary deliveries.
pub(super) fn admit_prepared_headers(
    projected: &mut ProjectedTransitionState<'_>,
    event: &crate::InsertHeaders,
    event_context: &EventProjectionContext<'_>,
) -> Result<(), TransitionFailure> {
    let engine = event_context.engine;
    let facts = event_context.input.header_validation_facts();
    let context = event_context.transition;
    let receipt = event.batch.receipt();
    if receipt.parent().hash != event.parent_hash
        || receipt.trust_anchor_digest() != context.config.trust_anchor_digest()
    {
        return Err(TransitionFailure::StalePreparation);
    }
    let parent_node = projected
        .graph()
        .view_header_node(event.parent_hash)
        .ok_or(GraphError::UnknownParent {
            header: event.target_tip_hash,
            parent: event.parent_hash,
        })?;
    let parent_frontier = Frontier::new(parent_node.height, parent_node.hash);
    if receipt.parent() != parent_frontier
        || receipt.network() != context.config.network()
        || receipt.trust_anchor_digest() != context.config.trust_anchor_digest()
    {
        return Err(TransitionFailure::StalePreparation);
    }
    let common_ancestor = match event.completion {
        TargetCompletion::TargetComplete { common_ancestor }
        | TargetCompletion::TargetPrefix { common_ancestor }
        | TargetCompletion::SelectedAuxiliaryRepair {
            common_ancestor, ..
        } => common_ancestor,
    };
    if common_ancestor != parent_frontier {
        return Err(
            InvalidTransitionEvidence::Header(crate::HeaderViolation::Path {
                kind: HeaderPathKind::Completion,
                problem: HeaderPathProblem::AncestorMismatch,
            })
            .into(),
        );
    }
    let mut contextual = retained_header_context(
        projected.graph(),
        engine.finalized_context(),
        parent_frontier,
        facts,
        context,
    )?;
    let mut parent = parent_frontier;
    let admission_now = context.clock.now();
    let future_limit = admission_now.checked_add_signed(Duration::hours(2)).ok_or(
        InvalidTransitionEvidence::Header(HeaderViolation::Validation {
            source: crate::HeaderValidationSource::Prepared,
            check: HeaderValidationCheck::IdentityOrLocalTime,
        }),
    )?;
    for prepared in event.batch.headers() {
        if prepared.header.previous_block_hash != parent.hash
            || prepared.hash != prepared.header.hash()
            || prepared.height
                != parent
                    .height
                    .next()
                    .map_err(|_| GraphError::HeightOverflow {
                        parent: parent.hash,
                    })?
            || prepared.block_work
                != prepared.header.difficulty_threshold.to_work().ok_or(
                    TransitionFailure::InvalidEvidence(InvalidTransitionEvidence::header_path(
                        HeaderPathKind::Completion,
                        HeaderPathProblem::InvalidPreparedTarget,
                    )),
                )?
        {
            return Err(InvalidTransitionEvidence::header_path(
                HeaderPathKind::Completion,
                HeaderPathProblem::BatchInconsistent,
            )
            .into());
        }
        check_contextual_difficulty_and_time(
            prepared.header.time,
            prepared.header.difficulty_threshold,
            parent.height,
            context.config.network(),
            contextual.iter().copied(),
            crate::HeaderValidationSource::Prepared,
        )?;
        let validation = match prepared.validation {
            HeaderValidationState::Valid if prepared.header.time > future_limit => {
                HeaderValidationState::DeferredUntil(
                    prepared
                        .header
                        .time
                        .checked_sub_signed(Duration::hours(2))
                        .ok_or(InvalidTransitionEvidence::Header(
                            HeaderViolation::Validation {
                                source: crate::HeaderValidationSource::Prepared,
                                check: HeaderValidationCheck::IdentityOrLocalTime,
                            },
                        ))?,
                )
            }
            HeaderValidationState::DeferredUntil(until) if until <= admission_now => {
                HeaderValidationState::Valid
            }
            state => state,
        };
        let reasons = anchor_reasons(context, prepared.height, prepared.hash);
        parent = match projected.insert_header(
            prepared.header.clone(),
            validation,
            reasons,
            BodyValidationState::Unknown,
        )? {
            crate::InsertResult::Inserted(frontier)
            | crate::InsertResult::AlreadyPresent(frontier) => frontier,
        };
        contextual.insert(
            0,
            (prepared.header.difficulty_threshold, prepared.header.time),
        );
        contextual.truncate(crate::MAX_POW_ADJUSTMENT_BLOCK_SPAN);
    }
    if parent.hash != event.target_tip_hash {
        return Err(
            InvalidTransitionEvidence::Header(crate::HeaderViolation::Path {
                kind: HeaderPathKind::Completion,
                problem: HeaderPathProblem::TipMismatch,
            })
            .into(),
        );
    }
    match event.completion {
        TargetCompletion::SelectedAuxiliaryRepair {
            selected_target, ..
        } => {
            if event.owner.body_owner().is_none() {
                return Err(InvalidTransitionEvidence::Header(
                    HeaderViolation::RepairOwnerRoleMismatch,
                )
                .into());
            }
            // The selected projection is ordered by height, so the repair range must occupy one
            // contiguous slice of it. Locating that slice once keeps the check linear in the
            // repair range instead of scanning the whole projection for every repaired header.
            let repair_range: Vec<_> = event
                .batch
                .headers()
                .iter()
                .map(|header| Frontier::new(header.height, header.hash))
                .collect();
            let selected_range_matches = repair_range.first().is_some_and(|first| {
                event_context
                    .old_selected
                    .binary_search_by_key(&first.height, |frontier| frontier.height)
                    .is_ok_and(|start| {
                        event_context
                            .old_selected
                            .get(start..start.saturating_add(repair_range.len()))
                            == Some(repair_range.as_slice())
                    })
            });
            if event.batch.headers().is_empty()
                || event.aux.len() != event.batch.headers().len()
                || event.aux.iter().any(|delivery| delivery.tree_aux.is_none())
                || event
                    .aux
                    .iter()
                    .zip(event.batch.headers())
                    .any(|(delivery, header)| delivery.header_hash != header.hash)
                || selected_target != parent
                || event.owner.header_authority().branch.target_tip_hash
                    != event_context
                        .snapshot_before_commit
                        .frontiers
                        .header_best
                        .hash
                || !selected_range_matches
                || projected.graph().view_header_ancestor(
                    event.owner.header_authority().branch.target_tip_hash,
                    selected_target.height,
                )? != Some(selected_target)
            {
                return Err(InvalidTransitionEvidence::Header(
                    HeaderViolation::AuxiliaryRepairShape,
                )
                .into());
            }
        }
        TargetCompletion::TargetComplete { .. } | TargetCompletion::TargetPrefix { .. } => {
            if event.owner.header_owner().is_none() {
                return Err(InvalidTransitionEvidence::Header(
                    HeaderViolation::OrdinaryOwnerRoleMismatch,
                )
                .into());
            }
            if event.owner.header_authority().branch.target_tip_hash != event.target_tip_hash {
                return Err(
                    InvalidTransitionEvidence::Header(crate::HeaderViolation::Path {
                        kind: HeaderPathKind::Completion,
                        problem: HeaderPathProblem::TipMismatch,
                    })
                    .into(),
                );
            }
        }
    }
    let batch_headers: HashMap<_, _> = event
        .batch
        .headers()
        .iter()
        .map(|header| (header.hash, header.height))
        .collect();
    let mut delivery_ids = HashSet::new();
    let mut admitted_semantic_payloads = HashMap::new();
    let mut admitted_root_sources = HashSet::new();
    for delivery in &event.aux {
        let expected_height = batch_headers.get(&delivery.header_hash).copied();
        if !delivery_ids.insert(delivery.delivery_id)
            || delivery.owner != event.owner
            || delivery.source != event.source
            || delivery.scheduling_body_size().is_some()
            || delivery.outcome().status() != crate::AuxOutcomeStatus::Unauthenticated
            || expected_height.is_none()
            || delivery
                .tree_aux
                .is_some_and(|aux| Some(aux.height) != expected_height)
        {
            return Err(InvalidTransitionEvidence::Auxiliary(
                AuxiliaryViolation::AdmittedTargetMismatch,
            )
            .into());
        }
        let indexed_count = projected
            .graph()
            .view_header_node(delivery.header_hash)
            .expect("the auxiliary header was checked above")
            .aux_delivery_ids
            .iter()
            .filter(|delivery_id| **delivery_id == delivery.delivery_id)
            .count();
        let stored = engine.aux_delivery(delivery.delivery_id).copied();
        match (stored, indexed_count) {
            (Some(stored), 1) if stored.without_scheduling_body_size() == *delivery => continue,
            (None, 0) => {}
            _ => {
                return Err(InvalidTransitionEvidence::Auxiliary(
                    AuxiliaryViolation::ReplayConflict,
                )
                .into());
            }
        }
        let semantic_fingerprint = delivery.semantic_fingerprint();
        let semantic_key = (delivery.header_hash, semantic_fingerprint);
        let staged_index = admitted_semantic_payloads.get(&semantic_key).copied();
        let existing = staged_index
            .map(|index| projected.staged_aux_delivery(index))
            .or_else(|| {
                engine
                    .aux_deliveries(delivery.header_hash)
                    .iter()
                    .copied()
                    .find(|existing| existing.semantic_fingerprint() == semantic_fingerprint)
            })
            .filter(|existing| {
                projected
                    .graph()
                    .view_header_node(delivery.header_hash)
                    .expect("the auxiliary header was checked above")
                    .aux_delivery_ids
                    .contains(&existing.delivery_id)
            });
        if let Some(existing) = existing {
            // A header hash fixes its body size, so honest known hints always agree. Only fill a
            // missing size: a differing known hint is false and must not rewrite the row.
            if !existing.is_rejected()
                && matches!(delivery.body_size, crate::BodySizeHint::Known(_))
                && existing.effective_body_size() == crate::BodySizeHint::Unknown
            {
                let updated = existing.with_scheduling_body_size(delivery.body_size);
                let index = if let Some(index) = staged_index {
                    projected.replace_staged_aux_delivery(index, updated);
                    index
                } else {
                    projected.update_aux_delivery(updated)
                };
                admitted_semantic_payloads.insert(semantic_key, index);
            }
            continue;
        }
        let rooted_source_exists = delivery.tree_aux.is_some()
            && (admitted_root_sources.contains(&(delivery.header_hash, delivery.source))
                || engine
                    .aux_deliveries(delivery.header_hash)
                    .iter()
                    .any(|existing| {
                        existing.tree_aux.is_some() && existing.source == delivery.source
                    }));
        if rooted_source_exists {
            continue;
        }
        let selected_repair = matches!(
            event.completion,
            TargetCompletion::SelectedAuxiliaryRepair { .. }
        );
        if !projected.make_aux_delivery_room(
            engine,
            delivery.header_hash,
            context.config.limits,
            selected_repair,
            delivery.tree_aux.is_some(),
        )? {
            if selected_repair {
                return Err(TransitionFailure::AuxiliaryLimitExceeded);
            }
            // Drop ordinary input that cannot replace a retained candidate and keep its header.
            continue;
        }
        let index = projected.record_aux_delivery(*delivery, selected_repair)?;
        admitted_semantic_payloads.insert(semantic_key, index);
        if delivery.tree_aux.is_some() {
            admitted_root_sources.insert((delivery.header_hash, delivery.source));
        }
    }
    Ok(())
}
