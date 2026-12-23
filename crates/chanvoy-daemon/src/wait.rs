//! PER-038 wait engine: content filter, exclusive baseline, absolute
//! deadman, one-message result, shared predicate, provider retry.
//!
//! Causal order (entarch F3 / pre-build Q3 / R2): subscribe → drain while
//! establishing anchor → backfill → merge bus+REST candidates under
//! first-match → live push with dual REST when unhealthy. Bare-wait
//! membership is bus-arrival (and REST posts after the tip id), never
//! `create_at` exclusivity.

use std::collections::{HashSet, VecDeque};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use chanvoy_core::{
    classify_wait_dm_username, is_dm_channel_name, not_a_waitable_peer,
    validate_wait_channel_v3_strings, CoreError, DaemonEvent, DaemonEventPayloadInner,
    InboundEventPayload, Message, WaitDmFollowResult, WaitDmV1Result, WaitResult,
    WsConnectionState, WsState,
};
use regex::RegexBuilder;
use reqwest::StatusCode;
use tokio::sync::broadcast;
use tokio::time::{sleep, timeout, Instant};

use crate::AppState;

pub(crate) fn channel_is_monitored(state: &AppState, channel: &str) -> bool {
    channel_name_is_monitored(&state.profile.monitored_channels, channel)
}

pub(crate) fn channel_name_is_monitored(monitored: &[String], channel: &str) -> bool {
    monitored
        .iter()
        .any(|entry| entry.eq_ignore_ascii_case(channel))
}

/// Max UTF-8 source bytes for `--contains` and `--pattern` (product + secrev).
pub const FILTER_SOURCE_MAX_BYTES: usize = 256;
/// Compiled regex size limit (bytes) enforced at RegexBuilder.
pub const REGEX_COMPILED_SIZE_LIMIT: usize = 64 * 1024;
pub(crate) const BACKOFF_BASE: Duration = Duration::from_millis(500);
pub(crate) const BACKOFF_CAP: Duration = Duration::from_secs(8);
pub(crate) const REST_IDLE: Duration = Duration::from_secs(2);

/// Compiled body filter shared by backfill, push, REST poll, and lag recovery.
#[derive(Debug, Clone)]
pub struct WaitPredicate {
    my_user_id: String,
    channel_id: String,
    bot_username: String,
    contains: Option<String>,
    pattern: Option<regex::Regex>,
    mention: bool,
}

impl WaitPredicate {
    /// Compile filter flags before any subscribe/provider wait loop.
    /// Empty values are refuse (not match-all). Invalid/oversize/over-complex
    /// patterns are hard errors (`WaitFilterInvalid`), never timeouts.
    pub fn compile(
        my_user_id: &str,
        channel_id: &str,
        contains: Option<&str>,
        pattern: Option<&str>,
        mention: bool,
        bot_username: &str,
    ) -> Result<Self, CoreError> {
        let contains = match contains {
            None => None,
            Some("") => {
                return Err(CoreError::WaitFilterInvalid(
                    "empty --contains is refused (not match-all)".into(),
                ));
            }
            Some(s) if s.len() > FILTER_SOURCE_MAX_BYTES => {
                return Err(CoreError::WaitFilterInvalid(format!(
                    "--contains exceeds {FILTER_SOURCE_MAX_BYTES} UTF-8 bytes"
                )));
            }
            Some(s) => Some(s.to_string()),
        };

        let pattern = match pattern {
            None => None,
            Some("") => {
                return Err(CoreError::WaitFilterInvalid(
                    "empty --pattern is refused (not match-all)".into(),
                ));
            }
            Some(s) if s.len() > FILTER_SOURCE_MAX_BYTES => {
                return Err(CoreError::WaitFilterInvalid(format!(
                    "--pattern exceeds {FILTER_SOURCE_MAX_BYTES} UTF-8 bytes"
                )));
            }
            Some(s) => {
                let re = RegexBuilder::new(s)
                    .size_limit(REGEX_COMPILED_SIZE_LIMIT)
                    .dfa_size_limit(REGEX_COMPILED_SIZE_LIMIT)
                    .build()
                    .map_err(|err| {
                        CoreError::WaitFilterInvalid(format!(
                            "invalid or over-complex --pattern: {err}"
                        ))
                    })?;
                Some(re)
            }
        };

        Ok(Self {
            my_user_id: my_user_id.to_string(),
            channel_id: channel_id.to_string(),
            bot_username: bot_username.to_string(),
            contains,
            pattern,
            mention,
        })
    }

    pub fn channel_id(&self) -> &str {
        &self.channel_id
    }

    fn body_matches(&self, body: &str) -> bool {
        if let Some(needle) = &self.contains {
            if !body.contains(needle.as_str()) {
                return false;
            }
        }
        if let Some(re) = &self.pattern {
            if !re.is_match(body) {
                return false;
            }
        }
        true
    }

    pub fn matches_message(&self, message: &Message) -> bool {
        message.user_id != self.my_user_id
            && self.body_matches(&message.message)
            && self.mention_matches(&message.message)
    }

    pub fn matches_inbound(&self, payload: &InboundEventPayload) -> bool {
        payload.channel_id == self.channel_id
            && payload.sender_id != self.my_user_id
            && self.body_matches(&payload.message)
            && self.mention_matches(&payload.message)
    }

    fn mention_matches(&self, body: &str) -> bool {
        if !self.mention {
            return true;
        }
        chanvoy_core::mentions_bot(&self.bot_username, body)
    }
}

pub fn inbound_to_message(payload: &InboundEventPayload) -> Message {
    Message {
        id: payload.post_id.clone(),
        user_id: payload.sender_id.clone(),
        username: payload.sender_username.clone(),
        message: payload.message.clone(),
        create_at: payload.create_at,
        root_id: payload.root_id.clone(),
        mention_user_ids: payload.mention_user_ids.clone(),
    }
}

/// Deterministic first match: chronological `(create_at, id)`.
pub fn first_match<'a>(
    messages: impl IntoIterator<Item = &'a Message>,
    predicate: &WaitPredicate,
    exclude: &HashSet<String>,
) -> Option<Message> {
    let mut candidates: Vec<&Message> = messages
        .into_iter()
        .filter(|m| !exclude.contains(&m.id) && predicate.matches_message(m))
        .collect();
    candidates.sort_by(|a, b| a.create_at.cmp(&b.create_at).then_with(|| a.id.cmp(&b.id)));
    candidates.first().map(|m| (*m).clone())
}

fn is_retryable_provider(err: &CoreError) -> bool {
    match err {
        // AC-W6 / devrev R3: all 5xx + 429 + transport, not a fixed 500/502/503/504 list.
        CoreError::Api { status, .. } => {
            *status == StatusCode::TOO_MANY_REQUESTS || status.is_server_error()
        }
        CoreError::Http(_) => true,
        _ => false,
    }
}

/// Refuse zero / empty wait windows before any subscribe or provider work.
pub(crate) fn validate_wait_timeout_secs(timeout_secs: u64) -> Result<(), CoreError> {
    if timeout_secs == 0 {
        return Err(CoreError::WaitFilterInvalid(
            "wait timeout must be greater than zero".into(),
        ));
    }
    Ok(())
}

pub struct WaitRequest<'a> {
    pub channel: &'a str,
    pub timeout_secs: u64,
    pub team: Option<&'a str>,
    pub contains: Option<&'a str>,
    pub pattern: Option<&'a str>,
    pub mention: bool,
    pub after: Option<&'a str>,
    pub replace_wait_id: Option<&'a str>,
    pub emit_wait_ids: bool,
}

/// One held-follow record plus a one-shot acknowledgement from the UDS
/// writer. The waitprims callback does not return until the line has
/// crossed this boundary.
pub struct FollowStreamRecord {
    pub method: &'static str,
    pub event: serde_json::Value,
    pub written: tokio::sync::oneshot::Sender<Result<(), String>>,
}

pub type FollowStreamSender = tokio::sync::mpsc::Sender<FollowStreamRecord>;

/// Absolute deadline from RPC entry; covers resolve, anchor, backfill, retries, block.
pub async fn wait_with_params(
    state: &AppState,
    req: WaitRequest<'_>,
) -> Result<WaitResult, CoreError> {
    // Direct RPC and CLI share this path (devrev R3 #4): zero is input hard,
    // never a clean deadman / WaitTimeout.
    let WaitRequest {
        channel,
        timeout_secs,
        team,
        contains,
        pattern,
        mention,
        after,
        replace_wait_id,
        emit_wait_ids,
    } = req;
    validate_wait_timeout_secs(timeout_secs)?;
    validate_wait_channel_v3_strings(channel, team, contains, pattern, after)?;
    let deadline = Instant::now() + Duration::from_secs(timeout_secs);

    // Pure filter compile only (no provider). Ownership acquire is after
    // resolve + explicit-after bind and before subscribe/backfill.
    WaitPredicate::compile(
        "pending",
        "pending",
        contains,
        pattern,
        mention,
        &state.profile.bot_username,
    )?;

    let resolved = provider_retry(state, channel, deadline, || async {
        state.client.resolve_channel(channel, team).await
    })
    .await?;

    if let Some(anchor) = after {
        if anchor.is_empty() {
            return Err(CoreError::WaitFilterInvalid(
                "empty --after is refused".into(),
            ));
        }
        establish_baseline(state, channel, &resolved.channel_id, Some(anchor), deadline).await?;
    }

    let remaining = deadline.saturating_duration_since(Instant::now());
    let lease = state
        .wait_owners
        .acquire(
            &resolved.channel_id,
            &resolved.team_name,
            &resolved.channel_name,
            replace_wait_id,
            remaining,
        )
        .await?;
    // Subscribe/backfill only after a successful acquire. Tests use
    // armed_count as the provider-I/O gate.
    state.wait_owners.note_arm();
    let (session, _guard) = lease.into_guard();

    let is_monitored = state
        .profile
        .monitored_channels
        .iter()
        .any(|m| m.eq_ignore_ascii_case(channel));

    let inner = async {
        if is_monitored {
            wait_push_path(
                state, channel, team, contains, pattern, mention, after, deadline,
            )
            .await
        } else {
            let predicate = WaitPredicate::compile(
                &state.my_user_id,
                &resolved.channel_id,
                contains,
                pattern,
                mention,
                &state.profile.bot_username,
            )?;
            wait_rest_path(state, channel, &predicate, after, deadline).await
        }
    };

    let result = tokio::select! {
        biased;
        _ = session.cancel.cancelled() => Err(CoreError::WaitReplaced {
            wait_id: session.wait_id.clone(),
            replaced_by_wait_id: session.replaced_by_id(),
        }),
        res = inner => res,
    };

    match result {
        Ok(mut wr) if emit_wait_ids => {
            wr.wait_id = Some(session.wait_id);
            wr.replaced_wait_id = session.replaced_wait_id;
            Ok(wr)
        }
        other => other,
    }
}

/// Whether this RPC method uses the A1 waitprims first-match engine.
/// Legacy `wait_channel` / `wait_channel_v2` stay on the established paths.
pub(crate) fn uses_first_match_engine(method: &str) -> bool {
    method == chanvoy_core::WAIT_CHANNEL_V3_METHOD
}

/// PER-040 v3 only: first-match hold. Legacy wait RPCs must not call this.
pub async fn wait_with_params_v3(
    state: &AppState,
    req: WaitRequest<'_>,
) -> Result<WaitResult, CoreError> {
    let WaitRequest {
        channel,
        timeout_secs,
        team,
        contains,
        pattern,
        mention,
        after,
        replace_wait_id,
        emit_wait_ids,
    } = req;
    validate_wait_timeout_secs(timeout_secs)?;
    validate_wait_channel_v3_strings(channel, team, contains, pattern, after)?;
    let deadline = Instant::now() + Duration::from_secs(timeout_secs);

    WaitPredicate::compile(
        "pending",
        "pending",
        contains,
        pattern,
        mention,
        &state.profile.bot_username,
    )?;
    let monitored = channel_is_monitored(state, channel);
    if monitored {
        refuse_current_ws_failure(state, channel).await?;
    }

    let resolved = provider_retry(state, channel, deadline, || async {
        state.client.resolve_channel(channel, team).await
    })
    .await?;

    // Bind explicit `--after` before any potentially replacing acquire.
    // Invalid/foreign/missing anchors must fail closed as input/provider
    // without displacing a live waiter. The resolved cursor is carried
    // into the runner; the runner must not fetch it again.
    let prebound_after = if let Some(anchor) = after {
        let (scan, baseline) =
            establish_baseline(state, channel, &resolved.channel_id, Some(anchor), deadline)
                .await?;
        Some(crate::waitprims_hold::cursor_from_baseline(scan, baseline))
    } else {
        None
    };

    let remaining = deadline.saturating_duration_since(Instant::now());
    let lease = if is_dm_channel_name(&resolved.channel_name) {
        state
            .wait_owners
            .acquire_direct(
                &resolved.channel_id,
                &resolved.team_name,
                &resolved.channel_name,
                replace_wait_id,
                remaining,
            )
            .await?
    } else {
        state
            .wait_owners
            .acquire(
                &resolved.channel_id,
                &resolved.team_name,
                &resolved.channel_name,
                replace_wait_id,
                remaining,
            )
            .await?
    };
    state.wait_owners.note_arm();
    let (session, guard) = lease.into_guard();

    let predicate = WaitPredicate::compile(
        &state.my_user_id,
        &resolved.channel_id,
        contains,
        pattern,
        mention,
        &state.profile.bot_username,
    )?;

    let result = crate::waitprims_hold::run_single_channel_first_match(
        state,
        crate::waitprims_hold::FirstMatchWait {
            channel,
            channel_id: &resolved.channel_id,
            after,
            prebound_after,
            monitored,
            predicate,
            deadline,
            session: &session,
            guard,
        },
    )
    .await;

    match result {
        Ok(mut wr) if emit_wait_ids => {
            wr.wait_id = Some(session.wait_id);
            wr.replaced_wait_id = session.replaced_wait_id;
            Ok(wr)
        }
        other => other,
    }
}

/// Held single-channel wait through waitprims `run_follow`.
pub(crate) async fn wait_with_params_follow(
    state: &AppState,
    req: WaitRequest<'_>,
    stream: FollowStreamSender,
    coalesce_ms: Option<u64>,
    client_gone: tokio_util::sync::CancellationToken,
    delivery: crate::follow_delivery::ChannelDelivery,
) -> Result<chanvoy_core::WaitFollowResult, CoreError> {
    let WaitRequest {
        channel,
        timeout_secs,
        team,
        contains,
        pattern,
        mention,
        after,
        replace_wait_id,
        ..
    } = req;
    validate_wait_timeout_secs(timeout_secs)?;
    validate_wait_channel_v3_strings(channel, team, contains, pattern, after)?;
    let deadline = Instant::now() + Duration::from_secs(timeout_secs);
    delivery.publish_deadline(deadline);

    WaitPredicate::compile(
        "pending",
        "pending",
        contains,
        pattern,
        mention,
        &state.profile.bot_username,
    )?;
    let acquire = async {
        let monitored = channel_is_monitored(state, channel);
        if monitored {
            refuse_current_ws_failure(state, channel).await?;
        }
        let resolved = provider_retry(state, channel, deadline, || async {
            state.client.resolve_channel(channel, team).await
        })
        .await?;

        let prebound_after = if let Some(anchor) = after {
            let (scan, baseline) =
                establish_baseline(state, channel, &resolved.channel_id, Some(anchor), deadline)
                    .await?;
            Some(crate::waitprims_hold::cursor_from_baseline(scan, baseline))
        } else {
            None
        };

        let remaining = deadline.saturating_duration_since(Instant::now());
        let lease = if is_dm_channel_name(&resolved.channel_name) {
            state
                .wait_owners
                .acquire_direct(
                    &resolved.channel_id,
                    &resolved.team_name,
                    &resolved.channel_name,
                    replace_wait_id,
                    remaining,
                )
                .await?
        } else {
            state
                .wait_owners
                .acquire(
                    &resolved.channel_id,
                    &resolved.team_name,
                    &resolved.channel_name,
                    replace_wait_id,
                    remaining,
                )
                .await?
        };
        Ok::<_, CoreError>((monitored, resolved, prebound_after, lease))
    };
    let (monitored, resolved, prebound_after, lease) = tokio::select! {
        biased;
        result = acquire => result?,
        _ = delivery.stopped() => return Err(CoreError::WaitProviderDegraded {
            channel: channel.to_string(),
            message: "held wait ended before ownership admission".into(),
        }),
    };
    state.wait_owners.note_arm();
    let (session, guard) = lease.into_guard();
    delivery.publish_session(&session);
    let predicate = WaitPredicate::compile(
        &state.my_user_id,
        &resolved.channel_id,
        contains,
        pattern,
        mention,
        &state.profile.bot_username,
    )?;

    crate::waitprims_hold::run_single_channel_follow(
        state,
        crate::waitprims_hold::FirstMatchWait {
            channel,
            channel_id: &resolved.channel_id,
            after,
            prebound_after,
            monitored,
            predicate,
            deadline,
            session: &session,
            guard,
        },
        stream,
        coalesce_ms,
        client_gone,
        Some(delivery),
    )
    .await
}

/// Absolute wait deadline from RPC entry. Refuses unrepresentable
/// `Instant + Duration` instead of panicking on `Add`.
pub(crate) fn deadline_from_rpc_entry(
    started: Instant,
    timeout_secs: u64,
) -> Result<Instant, CoreError> {
    started
        .checked_add(Duration::from_secs(timeout_secs))
        .ok_or_else(|| {
            CoreError::WaitFilterInvalid("wait timeout is not representable as a deadline".into())
        })
}

pub struct WaitDmRequest<'a> {
    pub username: &'a str,
    pub timeout_secs: u64,
    pub contains: Option<&'a str>,
    pub pattern: Option<&'a str>,
    pub mention: bool,
    pub after: Option<&'a str>,
    pub replace_wait_id: Option<&'a str>,
    /// Absolute deadline captured at daemon RPC entry.
    pub deadline: Instant,
}

async fn admit_direct_channel(
    state: &AppState,
    req: &WaitDmRequest<'_>,
) -> Result<(String, String), CoreError> {
    validate_wait_timeout_secs(req.timeout_secs)?;
    classify_wait_dm_username(req.username)?;
    if req.username == state.profile.bot_username {
        return Err(not_a_waitable_peer());
    }
    validate_wait_channel_v3_strings(req.username, None, req.contains, req.pattern, req.after)?;
    WaitPredicate::compile(
        "pending",
        "pending",
        req.contains,
        req.pattern,
        req.mention,
        &state.profile.bot_username,
    )?;
    let opened = provider_retry(state, req.username, req.deadline, || async {
        state
            .client
            .open_direct_channel(req.username, &state.my_user_id)
            .await
    })
    .await?;
    Ok((opened.id, opened.name))
}

/// One-shot wait selected by exact username.
pub async fn wait_with_params_dm(
    state: &AppState,
    req: WaitDmRequest<'_>,
) -> Result<WaitDmV1Result, CoreError> {
    let deadline = req.deadline;
    let (channel_id, dm_name) = admit_direct_channel(state, &req).await?;
    let monitored = channel_is_monitored(state, &dm_name);
    if monitored {
        refuse_current_ws_failure(state, &dm_name).await?;
    }
    let prebound_after = if let Some(anchor) = req.after {
        let (scan, baseline) =
            establish_baseline(state, &dm_name, &channel_id, Some(anchor), deadline).await?;
        Some(crate::waitprims_hold::cursor_from_baseline(scan, baseline))
    } else {
        None
    };
    let remaining = deadline.saturating_duration_since(Instant::now());
    let lease = state
        .wait_owners
        .acquire_direct(
            &channel_id,
            "direct",
            &dm_name,
            req.replace_wait_id,
            remaining,
        )
        .await?;
    state.wait_owners.note_arm();
    let (session, guard) = lease.into_guard();
    let predicate = WaitPredicate::compile(
        &state.my_user_id,
        &channel_id,
        req.contains,
        req.pattern,
        req.mention,
        &state.profile.bot_username,
    )?;
    let result = crate::waitprims_hold::run_single_channel_first_match(
        state,
        crate::waitprims_hold::FirstMatchWait {
            channel: &dm_name,
            channel_id: &channel_id,
            after: req.after,
            prebound_after,
            monitored,
            predicate,
            deadline,
            session: &session,
            guard,
        },
    )
    .await?;
    Ok(WaitDmV1Result {
        peer_username: req.username.to_string(),
        dm_name: dm_name.clone(),
        channel: result.channel,
        messages: result.messages,
        wait_id: Some(session.wait_id),
        replaced_wait_id: session.replaced_wait_id,
    })
}

/// Held follow selected by exact username. Stream records stay
/// `wait_follow_v1.event`; the terminal result names peer + dm_name.
pub async fn wait_with_params_dm_follow(
    state: &AppState,
    req: WaitDmRequest<'_>,
    stream: FollowStreamSender,
    coalesce_ms: Option<u64>,
    client_gone: tokio_util::sync::CancellationToken,
) -> Result<WaitDmFollowResult, CoreError> {
    let deadline = req.deadline;
    let (channel_id, dm_name) = admit_direct_channel(state, &req).await?;
    let monitored = channel_is_monitored(state, &dm_name);
    if monitored {
        refuse_current_ws_failure(state, &dm_name).await?;
    }
    let prebound_after = if let Some(anchor) = req.after {
        let (scan, baseline) =
            establish_baseline(state, &dm_name, &channel_id, Some(anchor), deadline).await?;
        Some(crate::waitprims_hold::cursor_from_baseline(scan, baseline))
    } else {
        None
    };
    let remaining = deadline.saturating_duration_since(Instant::now());
    let lease = state
        .wait_owners
        .acquire_direct(
            &channel_id,
            "direct",
            &dm_name,
            req.replace_wait_id,
            remaining,
        )
        .await?;
    state.wait_owners.note_arm();
    let (session, guard) = lease.into_guard();
    let predicate = WaitPredicate::compile(
        &state.my_user_id,
        &channel_id,
        req.contains,
        req.pattern,
        req.mention,
        &state.profile.bot_username,
    )?;
    let result = crate::waitprims_hold::run_single_channel_follow(
        state,
        crate::waitprims_hold::FirstMatchWait {
            channel: &dm_name,
            channel_id: &channel_id,
            after: req.after,
            prebound_after,
            monitored,
            predicate,
            deadline,
            session: &session,
            guard,
        },
        stream,
        coalesce_ms,
        client_gone,
        None, // Dedicated DM RPC retains the legacy runner/writer route.
    )
    .await?;
    Ok(WaitDmFollowResult::from_follow(
        req.username.to_string(),
        dm_name,
        result,
    ))
}

/// Monitored path: **subscribe first**, then resolve/compile/anchor/backfill
/// while draining the receiver (devrev D1 / AC-W3).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn wait_push_path(
    state: &AppState,
    channel: &str,
    team: Option<&str>,
    contains: Option<&str>,
    pattern: Option<&str>,
    mention: bool,
    after: Option<&str>,
    deadline: Instant,
) -> Result<WaitResult, CoreError> {
    state.wait_owners.note_provider_io();
    let mut rx = state.event_bus.subscribe();
    let mut bus_buffer: VecDeque<Arc<DaemonEvent>> = VecDeque::new();
    drain_bus(&mut rx, &mut bus_buffer, channel)?;

    // Resolve while continuously draining (subscribe already done).
    let channel_id = {
        let resolve = provider_retry(state, channel, deadline, || async {
            state
                .client
                .resolve_channel(channel, team)
                .await
                .map(|r| r.channel_id)
        });
        tokio::pin!(resolve);
        loop {
            tokio::select! {
                res = &mut resolve => break res?,
                _ = sleep(Duration::from_millis(5)) => {
                    drain_bus(&mut rx, &mut bus_buffer, channel)?;
                }
            }
        }
    };
    let predicate = WaitPredicate::compile(
        &state.my_user_id,
        &channel_id,
        contains,
        pattern,
        mention,
        &state.profile.bot_username,
    )?;
    let pred_channel = predicate.channel_id().to_string();

    let (scan_after, _rest_baseline) = {
        let baseline = establish_baseline(state, channel, &pred_channel, after, deadline);
        tokio::pin!(baseline);
        loop {
            tokio::select! {
                res = &mut baseline => break res?,
                _ = sleep(Duration::from_millis(5)) => {
                    drain_bus(&mut rx, &mut bus_buffer, channel)?;
                }
            }
        }
    };

    wait_push_after_baseline(
        state,
        channel,
        &predicate,
        after,
        scan_after,
        deadline,
        &mut rx,
        &mut bus_buffer,
    )
    .await
}

/// Monitored v3 observation from an already-bound cursor. Subscribes to
/// the daemon event bus (existing WS loop — not a second Mattermost
/// client) and does not re-fetch the bind baseline.
pub(crate) async fn wait_push_from_cursor(
    state: &AppState,
    channel: &str,
    predicate: &WaitPredicate,
    after: Option<&str>,
    scan_after: Option<String>,
    deadline: Instant,
) -> Result<WaitResult, CoreError> {
    let mut rx = state.event_bus.subscribe();
    let mut bus_buffer: VecDeque<Arc<DaemonEvent>> = VecDeque::new();
    drain_bus(&mut rx, &mut bus_buffer, channel)?;
    wait_push_after_baseline(
        state,
        channel,
        predicate,
        after,
        scan_after,
        deadline,
        &mut rx,
        &mut bus_buffer,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn wait_push_after_baseline(
    state: &AppState,
    channel: &str,
    predicate: &WaitPredicate,
    after: Option<&str>,
    scan_after: Option<String>,
    deadline: Instant,
    rx: &mut broadcast::Receiver<Arc<DaemonEvent>>,
    bus_buffer: &mut VecDeque<Arc<DaemonEvent>>,
) -> Result<WaitResult, CoreError> {
    let pred_channel = predicate.channel_id().to_string();

    // Explicit --after: bus may only fire posts confirmed in the provider
    // `after` relation (devrev D2). None = bare wait (post-sub bus eligible).
    let mut after_eligible: Option<HashSet<String>> = after.map(|_| HashSet::new());

    let mut processed: HashSet<String> = HashSet::new();
    let mut backfill_msgs: Vec<Message> = Vec::new();
    if let Some(ref anchor) = scan_after {
        let fetch = provider_retry(state, channel, deadline, || {
            let a = anchor.clone();
            let ch = pred_channel.clone();
            async move { state.client.posts_after_by_channel_id(&ch, &a).await }
        });
        tokio::pin!(fetch);
        loop {
            tokio::select! {
                res = &mut fetch => {
                    backfill_msgs = res?;
                    break;
                }
                _ = sleep(Duration::from_millis(5)) => {
                    drain_bus(rx, bus_buffer, channel)?;
                }
            }
        }
    }
    note_after_eligible(&mut after_eligible, &backfill_msgs);

    drain_bus(rx, bus_buffer, channel)?;
    if let Some(hit) = first_match_bus_then_rest(
        &backfill_msgs,
        bus_buffer,
        predicate,
        &processed,
        after_eligible.as_ref(),
    ) {
        return Ok(one_message_result(channel, hit));
    }
    for m in &backfill_msgs {
        processed.insert(m.id.clone());
    }
    // F1: under explicit --after, retain body-matching bus candidates that
    // are not yet REST-confirmed; do not mark them processed.
    reconcile_bus_after_eval(
        bus_buffer,
        predicate,
        &mut processed,
        after_eligible.as_ref(),
    );
    // F2: initial posts_after(anchor) is exhaustive — drop proven non-members.
    // (Only when an explicit after anchor was used; bare wait has no set.)
    if after.is_some() {
        drop_pending_non_members_after_success(bus_buffer, predicate, after_eligible.as_ref());
    }

    // D5: advance exclusive cursor past initial backfill so live REST
    // does not re-page the entire backlog from the original anchor.
    let mut scan_cursor = if let Some(last) = backfill_msgs.last() {
        Some(last.id.clone())
    } else {
        scan_after
    };

    let mut clean_observe = true;
    let mut saw_healthy_inbound = false;
    let mut saw_successful_rest = false;
    // Keep the next history check independent of bus activity. Reconnect
    // notices and other channels can otherwise defer it until the deadman.
    let mut next_scan = (Instant::now() + REST_IDLE).min(deadline);

    loop {
        if Instant::now() >= deadline {
            return push_deadline_outcome(
                state,
                channel,
                clean_observe,
                saw_healthy_inbound,
                saw_successful_rest,
            )
            .await;
        }

        tokio::select! {
            recv = rx.recv(), if Instant::now() < next_scan => {
                match recv {
                    Ok(event) => {
                        // D3: only healthy *inbound* observation counts.
                        if let DaemonEventPayloadInner::Inbound(_) = &event.payload {
                            if ws_connection_healthy(state).await {
                                saw_healthy_inbound = true;
                                clean_observe = true;
                            }
                        }
                        bus_buffer.push_back(event);
                        if let Some(hit) = first_match_bus_then_rest(
                            &[],
                            bus_buffer,
                            predicate,
                            &processed,
                            after_eligible.as_ref(),
                        ) {
                            return Ok(one_message_result(channel, hit));
                        }
                        reconcile_bus_after_eval(
                            bus_buffer,
                            predicate,
                            &mut processed,
                            after_eligible.as_ref(),
                        );
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => {
                        // Drain anything left, then REST recover while still
                        // draining the bus (devrev R3 #2).
                        let _ = drain_bus(rx, bus_buffer, channel);
                        let cursor_snap = scan_cursor.clone();
                        let page = {
                            let recover = lag_recover_page(
                                state,
                                channel,
                                predicate,
                                cursor_snap.as_deref(),
                                deadline,
                            );
                            tokio::pin!(recover);
                            loop {
                                tokio::select! {
                                    res = &mut recover => break res,
                                    _ = sleep(Duration::from_millis(5)) => {
                                        drain_bus(rx, bus_buffer, channel)?;
                                        if let Some(hit) = first_match_bus_then_rest(
                                            &[],
                                            bus_buffer,
                                            predicate,
                                            &processed,
                                            after_eligible.as_ref(),
                                        ) {
                                            return Ok(one_message_result(channel, hit));
                                        }
                                        reconcile_bus_after_eval(
                                            bus_buffer,
                                            predicate,
                                            &mut processed,
                                            after_eligible.as_ref(),
                                        );
                                    }
                                }
                            }
                        };
                        match page {
                            Ok(page) => {
                                note_after_eligible(&mut after_eligible, &page);
                                saw_successful_rest = true;
                                clean_observe = true;
                                drain_bus(rx, bus_buffer, channel)?;
                                if let Some(hit) = first_match_bus_then_rest(
                                    &page,
                                    bus_buffer,
                                    predicate,
                                    &processed,
                                    after_eligible.as_ref(),
                                ) {
                                    return Ok(one_message_result(channel, hit));
                                }
                                reconcile_bus_after_eval(
                                    bus_buffer,
                                    predicate,
                                    &mut processed,
                                    after_eligible.as_ref(),
                                );
                                // F2: successful exhaustive posts_after — drop non-members.
                                drop_pending_non_members_after_success(
                                    bus_buffer,
                                    predicate,
                                    after_eligible.as_ref(),
                                );
                                if let Some(last) = page.last() {
                                    scan_cursor = Some(last.id.clone());
                                    for m in page {
                                        processed.insert(m.id);
                                    }
                                }
                            }
                            Err(CoreError::WaitProviderDegraded { .. })
                            | Err(CoreError::WaitTimeout(_)) => {
                                clean_observe = false;
                            }
                            Err(other) => return Err(other),
                        }
                        next_scan = (Instant::now() + REST_IDLE).min(deadline);
                    }
                    Err(broadcast::error::RecvError::Closed) => {
                        return Err(CoreError::WaitProviderDegraded {
                            channel: channel.to_string(),
                            message: "event bus closed during wait".into(),
                        });
                    }
                }
            }
            _ = tokio::time::sleep_until(next_scan) => {
                if Instant::now() >= deadline {
                    return push_deadline_outcome(
                        state,
                        channel,
                        clean_observe,
                        saw_healthy_inbound,
                        saw_successful_rest,
                    )
                    .await;
                }
                // Continuous bus drain through the REST future (devrev R3 #2).
                let cursor_snap = scan_cursor.clone();
                let page = {
                    let fetch_fut = async {
                        if let Some(ref cursor) = cursor_snap {
                            provider_retry(state, channel, deadline, || {
                                let c = cursor.clone();
                                let ch = pred_channel.clone();
                                async move {
                                    state
                                        .client
                                        .posts_after_by_channel_id(&ch, &c)
                                        .await
                                }
                            })
                            .await
                        } else {
                            empty_at_arm_observation(state, channel, predicate, deadline)
                                .await
                        }
                    };
                    tokio::pin!(fetch_fut);
                    loop {
                        tokio::select! {
                            res = &mut fetch_fut => break res,
                            _ = sleep(Duration::from_millis(5)) => {
                                drain_bus(rx, bus_buffer, channel)?;
                                if let Some(hit) = first_match_bus_then_rest(
                                    &[],
                                    bus_buffer,
                                    predicate,
                                    &processed,
                                    after_eligible.as_ref(),
                                ) {
                                    return Ok(one_message_result(channel, hit));
                                }
                                reconcile_bus_after_eval(
                                    bus_buffer,
                                    predicate,
                                    &mut processed,
                                    after_eligible.as_ref(),
                                );
                            }
                        }
                    }
                };
                match page {
                    Ok(page) => {
                        note_after_eligible(&mut after_eligible, &page);
                        saw_successful_rest = true;
                        clean_observe = true;
                        // Live REST must drain bus before firing (devrev).
                        drain_bus(rx, bus_buffer, channel)?;
                        if let Some(hit) = first_match_bus_then_rest(
                            &page,
                            bus_buffer,
                            predicate,
                            &processed,
                            after_eligible.as_ref(),
                        ) {
                            return Ok(one_message_result(channel, hit));
                        }
                        reconcile_bus_after_eval(
                            bus_buffer,
                            predicate,
                            &mut processed,
                            after_eligible.as_ref(),
                        );
                        // F2: successful exhaustive posts_after — drop non-members.
                        drop_pending_non_members_after_success(
                            bus_buffer,
                            predicate,
                            after_eligible.as_ref(),
                        );
                        if let Some(last) = page.last() {
                            scan_cursor = Some(last.id.clone());
                            for m in page {
                                processed.insert(m.id);
                            }
                        }
                    }
                    Err(CoreError::WaitProviderDegraded { .. }) => {
                        clean_observe = false;
                    }
                    Err(CoreError::WaitTimeout(_)) => {
                        return push_deadline_outcome(
                            state,
                            channel,
                            clean_observe,
                            saw_healthy_inbound,
                            saw_successful_rest,
                        )
                        .await;
                    }
                    Err(other) => return Err(other),
                }
                next_scan = (Instant::now() + REST_IDLE).min(deadline);
            }
        }
    }
}

pub(crate) async fn wait_rest_path(
    state: &AppState,
    channel: &str,
    predicate: &WaitPredicate,
    after: Option<&str>,
    deadline: Instant,
) -> Result<WaitResult, CoreError> {
    state.wait_owners.note_provider_io();
    let (scan_cursor, rest_baseline) =
        establish_baseline(state, channel, predicate.channel_id(), after, deadline).await?;
    wait_rest_from_cursor(
        state,
        channel,
        predicate,
        scan_cursor,
        rest_baseline,
        deadline,
    )
    .await
}

/// REST observe from an already-resolved exclusive cursor. Does not
/// re-establish a baseline (A1 bind cursor must be consumed as-is).
pub(crate) async fn wait_rest_from_cursor(
    state: &AppState,
    channel: &str,
    predicate: &WaitPredicate,
    mut scan_cursor: Option<String>,
    rest_baseline: HashSet<String>,
    deadline: Instant,
) -> Result<WaitResult, CoreError> {
    let mut processed: HashSet<String> = HashSet::new();

    if let Some(ref anchor) = scan_cursor {
        let backfill = provider_retry(state, channel, deadline, || {
            let a = anchor.clone();
            let ch = predicate.channel_id().to_string();
            async move { state.client.posts_after_by_channel_id(&ch, &a).await }
        })
        .await?;
        let mut exclude = rest_baseline.clone();
        exclude.extend(processed.iter().cloned());
        if let Some(hit) = first_match(&backfill, predicate, &exclude) {
            return Ok(one_message_result(channel, hit));
        }
        if let Some(last) = backfill.last() {
            scan_cursor = Some(last.id.clone());
        }
        for m in backfill {
            processed.insert(m.id);
        }
    }

    let mut clean_observe = true;
    let mut backoff = BACKOFF_BASE;

    loop {
        if Instant::now() >= deadline {
            if clean_observe {
                return Err(CoreError::WaitTimeout(channel.to_string()));
            }
            return Err(CoreError::WaitProviderDegraded {
                channel: channel.to_string(),
                message: "deadline reached while provider observation was failing".into(),
            });
        }

        let page_result = if let Some(ref cursor) = scan_cursor {
            provider_retry(state, channel, deadline, || {
                let c = cursor.clone();
                let ch = predicate.channel_id().to_string();
                async move { state.client.posts_after_by_channel_id(&ch, &c).await }
            })
            .await
        } else {
            empty_at_arm_observation(state, channel, predicate, deadline).await
        };

        match page_result {
            Ok(page) => {
                clean_observe = true;
                backoff = BACKOFF_BASE;
                let mut exclude = rest_baseline.clone();
                exclude.extend(processed.iter().cloned());
                if let Some(hit) = first_match(&page, predicate, &exclude) {
                    return Ok(one_message_result(channel, hit));
                }
                if let Some(last) = page.last() {
                    if scan_cursor.as_deref() != Some(last.id.as_str()) {
                        scan_cursor = Some(last.id.clone());
                    }
                    for m in page {
                        processed.insert(m.id);
                    }
                }
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    return Err(CoreError::WaitTimeout(channel.to_string()));
                }
                sleep(REST_IDLE.min(remaining)).await;
            }
            Err(CoreError::WaitProviderDegraded { .. }) => {
                clean_observe = false;
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    return Err(CoreError::WaitProviderDegraded {
                        channel: channel.to_string(),
                        message: "deadline reached while provider observation was failing".into(),
                    });
                }
                sleep(backoff.min(remaining)).await;
                backoff = (backoff * 2).min(BACKOFF_CAP);
            }
            Err(other) => return Err(other),
        }
    }
}

/// Empty-at-arm: page first non-empty observation to exhaustion, return
/// the full set for earliest-match selection (entarch/secrev R2 residual A).
pub(crate) async fn empty_at_arm_observation(
    state: &AppState,
    channel: &str,
    predicate: &WaitPredicate,
    deadline: Instant,
) -> Result<Vec<Message>, CoreError> {
    // Probe latest(1) first so we do not walk a still-empty channel forever
    // without yielding; then page all posts if non-empty.
    let probe = provider_retry(state, channel, deadline, || async {
        state
            .client
            .latest_channel_messages_by_id(predicate.channel_id(), 1)
            .await
    })
    .await?;
    if probe.is_empty() {
        return Ok(Vec::new());
    }
    provider_retry(state, channel, deadline, || async {
        state
            .client
            .all_channel_posts_by_id(predicate.channel_id())
            .await
    })
    .await
}

pub(crate) async fn establish_baseline(
    state: &AppState,
    channel: &str,
    channel_id: &str,
    after: Option<&str>,
    deadline: Instant,
) -> Result<(Option<String>, HashSet<String>), CoreError> {
    let mut rest_baseline = HashSet::new();

    if let Some(anchor_id) = after {
        if anchor_id.is_empty() {
            return Err(CoreError::WaitFilterInvalid(
                "empty --after is refused".into(),
            ));
        }
        provider_retry(state, channel, deadline, || async {
            state
                .client
                .assert_post_in_channel(channel_id, channel, anchor_id)
                .await
        })
        .await
        .map_err(|err| map_anchor_err(err, anchor_id))?;
        rest_baseline.insert(anchor_id.to_string());
        return Ok((Some(anchor_id.to_string()), rest_baseline));
    }

    let tip = provider_retry(state, channel, deadline, || async {
        state
            .client
            .latest_channel_messages_by_id(channel_id, 30)
            .await
    })
    .await?;

    if let Some(last) = tip.last() {
        for m in &tip {
            rest_baseline.insert(m.id.clone());
        }
        Ok((Some(last.id.clone()), rest_baseline))
    } else {
        Ok((None, rest_baseline))
    }
}

fn map_anchor_err(err: CoreError, anchor_id: &str) -> CoreError {
    match err {
        CoreError::AnchorNotFound(_) => {
            CoreError::WaitFilterInvalid(format!("wait --after post not found: {anchor_id}"))
        }
        CoreError::AnchorChannelMismatch { channel, .. } => CoreError::WaitFilterInvalid(format!(
            "wait --after post {anchor_id} is not in channel {channel}"
        )),
        other => other,
    }
}

pub(crate) fn note_after_eligible(after_eligible: &mut Option<HashSet<String>>, page: &[Message]) {
    if let Some(el) = after_eligible.as_mut() {
        for m in page {
            el.insert(m.id.clone());
        }
    }
}

fn bus_id_after_eligible(after_eligible: Option<&HashSet<String>>, post_id: &str) -> bool {
    match after_eligible {
        None => true,                     // bare wait: post-sub bus is eligible
        Some(el) => el.contains(post_id), // explicit --after: REST-confirmed only
    }
}

/// Prefer bus **arrival order**, then REST chronological first match.
/// Does not reorder bus events by provider timestamps (devrev R2).
pub(crate) fn first_match_bus_then_rest(
    rest: &[Message],
    bus: &VecDeque<Arc<DaemonEvent>>,
    predicate: &WaitPredicate,
    processed: &HashSet<String>,
    after_eligible: Option<&HashSet<String>>,
) -> Option<Message> {
    for event in bus {
        if let DaemonEventPayloadInner::Inbound(p) = &event.payload {
            if processed.contains(&p.post_id) {
                continue;
            }
            if !bus_id_after_eligible(after_eligible, &p.post_id) {
                continue;
            }
            if predicate.matches_inbound(p) {
                return Some(inbound_to_message(p));
            }
        }
    }
    first_match(rest, predicate, processed)
}

/// After a non-firing eval, mark terminal bus candidates processed and drop
/// them. Under explicit `--after`, body-matching posts that are not yet in
/// `after_eligible` stay pending so a later REST confirmation can fire them
/// exactly once (entarch/secrev F1). Bare wait treats all channel inbound as
/// immediately terminal (post-sub bus is eligible without REST).
pub(crate) fn reconcile_bus_after_eval(
    bus: &mut VecDeque<Arc<DaemonEvent>>,
    predicate: &WaitPredicate,
    processed: &mut HashSet<String>,
    after_eligible: Option<&HashSet<String>>,
) {
    let mut keep = VecDeque::new();
    for event in bus.drain(..) {
        match &event.payload {
            DaemonEventPayloadInner::Inbound(p) if p.channel_id == predicate.channel_id() => {
                if processed.contains(&p.post_id) {
                    continue;
                }
                let eligible = bus_id_after_eligible(after_eligible, &p.post_id);
                if !eligible && predicate.matches_inbound(p) {
                    // Pending F1 candidate: match body, after-membership unknown.
                    keep.push_back(event);
                    continue;
                }
                processed.insert(p.post_id.clone());
            }
            _ => {
                // Control-plane / wrong-channel: drop without polluting processed.
            }
        }
    }
    *bus = keep;
}

/// F2: after a **successful** exhaustive `posts_after` scan, drop pending
/// after-gated body-matches whose ids are still absent from `after_eligible`.
/// Absence is authoritative non-membership for that scan. Does **not** mark
/// them `processed`, so a later REST page that does return the id can still
/// fire (concurrent race). Failed/timeout REST paths must not call this.
/// Bare wait (`after_eligible == None`) is a no-op.
pub(crate) fn drop_pending_non_members_after_success(
    bus: &mut VecDeque<Arc<DaemonEvent>>,
    predicate: &WaitPredicate,
    after_eligible: Option<&HashSet<String>>,
) {
    let Some(eligible) = after_eligible else {
        return;
    };
    let mut keep = VecDeque::new();
    for event in bus.drain(..) {
        match &event.payload {
            DaemonEventPayloadInner::Inbound(p)
                if p.channel_id == predicate.channel_id() && predicate.matches_inbound(p) =>
            {
                if eligible.contains(&p.post_id) {
                    // Confirmed member still pending (should be rare after
                    // first_match); keep for the next eval.
                    keep.push_back(event);
                }
                // else: proven non-member for this complete scan — drop.
            }
            DaemonEventPayloadInner::Inbound(p) if p.channel_id == predicate.channel_id() => {
                // Non-matching channel inbound: drop (same as reconcile).
                let _ = p;
            }
            other => {
                // Preserve unexpected payloads only if they were kept before;
                // control-plane is not match material.
                let _ = other;
            }
        }
    }
    *bus = keep;
}

pub(crate) fn drain_bus(
    rx: &mut broadcast::Receiver<Arc<DaemonEvent>>,
    bus_buffer: &mut VecDeque<Arc<DaemonEvent>>,
    channel: &str,
) -> Result<(), CoreError> {
    loop {
        match rx.try_recv() {
            Ok(ev) => bus_buffer.push_back(ev),
            Err(broadcast::error::TryRecvError::Empty) => return Ok(()),
            Err(broadcast::error::TryRecvError::Lagged(_)) => {
                return Err(CoreError::WaitProviderDegraded {
                    channel: channel.to_string(),
                    message: "event bus lagged during wait baseline".into(),
                });
            }
            Err(broadcast::error::TryRecvError::Closed) => {
                return Err(CoreError::WaitProviderDegraded {
                    channel: channel.to_string(),
                    message: "event bus closed".into(),
                });
            }
        }
    }
}

pub(crate) fn one_message_result(channel: &str, message: Message) -> WaitResult {
    WaitResult {
        channel: channel.to_string(),
        messages: vec![message],
        wait_id: None,
        replaced_wait_id: None,
    }
}

pub(crate) async fn lag_recover_page(
    state: &AppState,
    channel: &str,
    predicate: &WaitPredicate,
    scan_cursor: Option<&str>,
    deadline: Instant,
) -> Result<Vec<Message>, CoreError> {
    if let Some(cursor) = scan_cursor {
        provider_retry(state, channel, deadline, || {
            let c = cursor.to_string();
            let ch = predicate.channel_id().to_string();
            async move { state.client.posts_after_by_channel_id(&ch, &c).await }
        })
        .await
    } else {
        empty_at_arm_observation(state, channel, predicate, deadline).await
    }
}

pub(crate) async fn ws_connection_healthy(state: &AppState) -> bool {
    let ws = {
        let guard = state.ws_state_holder.lock().await;
        guard.clone()
    };
    let Some(ws) = ws else {
        return false;
    };
    let state = *ws.connection_state.lock().await;
    matches!(state, WsConnectionState::Healthy)
}

/// Refuse a push-dependent wait before provider work or ownership admission
/// when the daemon already knows its websocket observation path is failed.
///
/// The raw transport error is intentionally not copied into the RPC error:
/// it may contain a provider URL or response fragment. `daemon status` and
/// `doctor` carry the redacted diagnostic evidence.
pub(crate) async fn refuse_current_ws_failure(
    state: &AppState,
    channel: &str,
) -> Result<(), CoreError> {
    let ws = {
        let guard = state.ws_state_holder.lock().await;
        guard.clone()
    };
    let Some(ws) = ws else {
        return Ok(());
    };
    refuse_ws_state(&ws, channel).await
}

/// Load reconnect generation, then refuse a currently failed observation path.
///
/// Inbox uses this so a reconnect that lands during the awaited health
/// snapshot cannot become the baseline generation. The atomic counter is
/// read before `status_snapshot`.
pub(crate) async fn admit_push_observation(
    state: &AppState,
    channel: &str,
) -> Result<u64, CoreError> {
    let ws = {
        let guard = state.ws_state_holder.lock().await;
        guard.clone()
    };
    let Some(ws) = ws else {
        return Ok(0);
    };
    let reconnects = ws.reconnect_count.load(Ordering::SeqCst);
    refuse_ws_state(&ws, channel).await?;
    Ok(reconnects)
}

async fn refuse_ws_state(ws: &WsState, channel: &str) -> Result<(), CoreError> {
    let snapshot = ws.status_snapshot().await;
    let connection = snapshot
        .connection_state
        .unwrap_or(WsConnectionState::Disconnected);
    let health = chanvoy_core::derive_daemon_health(
        chanvoy_core::now_unix_millis(),
        Some(connection),
        snapshot.suspected_gap.unwrap_or(false),
        snapshot.recovering_until,
    );
    refuse_ws_snapshot(
        WsAdmissionSnapshot {
            connection,
            last_error: snapshot.last_error.as_deref(),
            reconnect_count: snapshot.reconnect_count.unwrap_or(0),
            health,
            suspected_gap: snapshot.suspected_gap.unwrap_or(false),
            catchup_in_flight: snapshot.catchup_in_flight.unwrap_or(false),
            admission_closed: snapshot.admission_closed,
        },
        channel,
    )
}

struct WsAdmissionSnapshot<'a> {
    connection: WsConnectionState,
    last_error: Option<&'a str>,
    reconnect_count: u64,
    health: Option<chanvoy_core::DaemonHealthState>,
    suspected_gap: bool,
    catchup_in_flight: bool,
    admission_closed: Option<bool>,
}

fn refuse_ws_snapshot(snapshot: WsAdmissionSnapshot<'_>, channel: &str) -> Result<(), CoreError> {
    if !chanvoy_core::current_ws_observation_degraded(
        Some(snapshot.connection),
        snapshot.last_error,
        Some(snapshot.reconnect_count),
        snapshot.health,
        Some(snapshot.suspected_gap),
        Some(snapshot.catchup_in_flight),
        snapshot.admission_closed,
    ) {
        return Ok(());
    }
    Err(CoreError::WaitProviderDegraded {
        channel: channel.to_string(),
        message: format!(
            "websocket observation is currently unavailable (state={}); \
             check `chanvoy daemon status` and re-arm from the last confirmed cursor after recovery",
            ws_state_name(snapshot.connection)
        ),
    })
}

fn ws_state_name(state: WsConnectionState) -> &'static str {
    match state {
        WsConnectionState::Disconnected => "disconnected",
        WsConnectionState::Connecting => "connecting",
        WsConnectionState::Healthy => "healthy",
        WsConnectionState::Degraded => "degraded",
    }
}

/// Clean deadman only when observation actually worked (secrev/entarch B,
/// devrev D3). Connection-state bus traffic is not evidence; a currently
/// healthy WS with zero successful observes is still provider/hard, not
/// clean silence (secrev D3 residual).
async fn push_deadline_outcome(
    _state: &AppState,
    channel: &str,
    clean_observe: bool,
    saw_healthy_inbound: bool,
    saw_successful_rest: bool,
) -> Result<WaitResult, CoreError> {
    tracing::debug!(
        clean_observe,
        saw_healthy_inbound,
        saw_successful_rest,
        "monitored wait reached its deadline"
    );
    if !clean_observe {
        return Err(CoreError::WaitProviderDegraded {
            channel: channel.to_string(),
            message: "deadline reached while provider observation was failing".into(),
        });
    }
    // Honest silence requires a real observe path during the window:
    // healthy inbound and/or successful REST. Do not fall through on
    // "WS healthy *now*" without an observe success.
    if !saw_healthy_inbound && !saw_successful_rest {
        return Err(CoreError::WaitProviderDegraded {
            channel: channel.to_string(),
            message: "wait ended without a healthy push or REST observation".into(),
        });
    }
    Err(CoreError::WaitTimeout(channel.to_string()))
}

/// Pure deadline with no prior retryable failure is a clean deadman, not
/// provider degradation (devrev r1).
fn deadline_error(channel: &str, saw_retryable: bool, detail: Option<String>) -> CoreError {
    if saw_retryable {
        CoreError::WaitProviderDegraded {
            channel: channel.to_string(),
            message: detail.unwrap_or_else(|| {
                "deadline reached while provider observation was failing".into()
            }),
        }
    } else {
        CoreError::WaitTimeout(channel.to_string())
    }
}

pub(crate) async fn provider_retry<T, F, Fut>(
    state: &AppState,
    channel: &str,
    deadline: Instant,
    mut op: F,
) -> Result<T, CoreError>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, CoreError>>,
{
    let _ = state;
    let mut delay = BACKOFF_BASE;
    let mut saw_retryable = false;
    loop {
        if Instant::now() >= deadline {
            return Err(deadline_error(
                channel,
                saw_retryable,
                Some("deadline reached before a successful observation".into()),
            ));
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        // Bound every attempt by remaining deadline (entarch R2 finding 1).
        match timeout(remaining, op()).await {
            Ok(Ok(v)) => return Ok(v),
            Ok(Err(err)) if is_retryable_provider(&err) => {
                saw_retryable = true;
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    return Err(deadline_error(
                        channel,
                        true,
                        Some("provider error until deadline".into()),
                    ));
                }
                sleep(delay.min(remaining).min(BACKOFF_CAP)).await;
                delay = (delay * 2).min(BACKOFF_CAP);
            }
            Ok(Err(CoreError::Api { status, .. })) => {
                return Err(CoreError::Api {
                    status,
                    message: "provider rejected the wait request".into(),
                })
            }
            Ok(Err(err)) => return Err(err),
            Err(_) => {
                // Attempt itself overran remaining budget — not clean silence.
                return Err(CoreError::WaitProviderDegraded {
                    channel: channel.to_string(),
                    message: "provider call stalled past wait deadline".into(),
                });
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chanvoy_core::{
        AttentionState, CapabilityClass, CredentialMode, DaemonEventKind, EventBus,
        InboundEventPayload, MattermostClient, Profile, Provider, WaitChannelArm,
        WaitChannelsParams, WsState,
    };
    use std::collections::HashMap;
    use std::sync::atomic::AtomicBool;

    #[test]
    fn unrepresentable_dm_timeout_is_input_not_panic() {
        let err = deadline_from_rpc_entry(Instant::now(), u64::MAX).unwrap_err();
        assert!(matches!(err, CoreError::WaitFilterInvalid(ref msg) if msg.contains("deadline")));
    }

    async fn state_with_failed_ws(monitored: &[&str]) -> AppState {
        let profile = Profile {
            name: "test".into(),
            role: "test".into(),
            scope: "test".into(),
            provider: Provider::Mattermost,
            bot_username: "agent-test".into(),
            team_name: "org".into(),
            server_url: "http://127.0.0.1:9".into(),
            env_name: "TEST_TOKEN".into(),
            env_file: None,
            credential_mode: CredentialMode::EnvName,
            capability_class: CapabilityClass::Standard,
            monitored_channels: monitored.iter().map(|s| (*s).to_string()).collect(),
            ipc: None,
            reduce: None,
        };
        let client = MattermostClient::new(&profile, "test-token".into()).expect("client");
        let ws = Arc::new(WsState::new());
        ws.set_state(WsConnectionState::Healthy).await;
        ws.set_error("private transport detail").await;
        AppState {
            profile,
            client,
            socket_path: "/tmp/chanvoy-test.sock".into(),
            my_user_id: "bot-id".into(),
            event_bus: Arc::new(EventBus::new(16)),
            subscriptions: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
            ws_state_holder: Arc::new(tokio::sync::Mutex::new(Some(ws))),
            ipc_state: None,
            attention_state: Arc::new(tokio::sync::Mutex::new(AttentionState::default())),
            identity_drift: Arc::new(AtomicBool::new(false)),
            observed_identity_drift: Arc::new(AtomicBool::new(false)),
            probe_gate: Arc::new(chanvoy_core::recovery::IdentityProbeGate::default()),
            reduce_writer: None,
            wait_owners: Arc::new(crate::wait_owner::WaitOwnerRegistry::new()),
            shutdown_started: std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
            shutdown_policy: crate::ShutdownPolicy::Legacy,
            native_runtime: None,
            poll_cursors: crate::waitprims_poll::PollCursorStore::for_test("test"),
            fanin_replay: crate::waitprims_fanin::FanInReplayStore::new(),
            inbox_armed: Arc::new(std::sync::atomic::AtomicU64::new(0)),
        }
    }

    async fn state_with_recovery_in_flight(monitored: &[&str]) -> AppState {
        let state = state_with_failed_ws(monitored).await;
        let ws = state
            .ws_state_holder
            .lock()
            .await
            .clone()
            .expect("ws state");
        ws.set_state(WsConnectionState::Disconnected).await;
        ws.bump_reconnect();
        ws.set_state(WsConnectionState::Connecting).await;
        // Model a cleanly-ended websocket session: there is no error latch to
        // carry the gate. The pre-Healthy recovery markers alone must close
        // admission at the publication boundary.
        *ws.last_error.lock().await = None;
        ws.prepare_authenticated_session();
        ws.arm_recovery_window();
        state
    }

    async fn state_at_clean_reconnect_before_auth(monitored: &[&str]) -> AppState {
        let state = state_with_failed_ws(monitored).await;
        let ws = state
            .ws_state_holder
            .lock()
            .await
            .clone()
            .expect("ws state");
        ws.set_state(WsConnectionState::Disconnected).await;
        ws.bump_reconnect();
        ws.set_state(WsConnectionState::Connecting).await;
        *ws.last_error.lock().await = None;
        state
    }

    async fn state_at_recovery_completion_boundary(monitored: &[&str]) -> AppState {
        let state = state_at_clean_reconnect_before_auth(monitored).await;
        let ws = state
            .ws_state_holder
            .lock()
            .await
            .clone()
            .expect("ws state");
        ws.prepare_authenticated_session();
        ws.set_state(WsConnectionState::Healthy).await;
        ws.recovering_until.store(
            chanvoy_core::now_unix_millis() - 1,
            std::sync::atomic::Ordering::Relaxed,
        );
        ws.suspected_gap
            .store(false, std::sync::atomic::Ordering::Relaxed);
        ws.catchup_in_flight
            .store(false, std::sync::atomic::Ordering::Relaxed);
        // The completion task has not yet committed the authoritative gate
        // open. All legacy diagnostics now look healthy by construction.
        assert!(ws
            .observation_admission_closed
            .load(std::sync::atomic::Ordering::Acquire));
        state
    }

    // Model an already admitted wait receiving transport transitions between
    // its empty backfill and the next provider history check.
    async fn during_reconnects(
        live: wiremock::ResponseTemplate,
    ) -> (Result<WaitResult, CoreError>, usize) {
        use crate::waitprims_hold::{
            cursor_from_baseline, run_single_channel_first_match, FirstMatchWait,
        };
        use wiremock::{
            matchers::{path, query_param},
            Mock, MockServer, ResponseTemplate,
        };
        let server = MockServer::start().await;
        let history =
            || Mock::given(path("/api/v4/channels/ch-1/posts")).and(query_param("after", "anchor"));
        history()
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"posts":{}})))
            .with_priority(1)
            .up_to_n_times(1)
            .mount(&server)
            .await;
        history().respond_with(live).mount(&server).await;
        Mock::given(path("/api/v4/users/u"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(serde_json::json!({"id":"u","username":"sender"})),
            )
            .mount(&server)
            .await;
        let mut state = state_with_recovery_in_flight(&["push"]).await;
        state.profile.server_url = server.uri();
        state.client = MattermostClient::new(&state.profile, "synthetic".into()).unwrap();
        let predicate = pred(Some("wake"), None);
        let budget = Duration::from_millis(3500);
        let (session, guard) = state
            .wait_owners
            .acquire("ch-1", "org", "push", None, budget)
            .await
            .unwrap()
            .into_guard();
        let wait = run_single_channel_first_match(
            &state,
            FirstMatchWait {
                channel: "push",
                channel_id: "ch-1",
                after: Some("anchor"),
                prebound_after: Some(cursor_from_baseline(
                    Some("anchor".into()),
                    HashSet::from(["anchor".into()]),
                )),
                monitored: true,
                predicate,
                deadline: Instant::now() + budget,
                session: &session,
                guard,
            },
        );
        let transitions = async {
            let tx = state.event_bus.sender();
            // Six seconds of traffic outlasts the 3.5-second wait budget.
            for seq in 1..=40 {
                sleep(Duration::from_millis(150)).await;
                if tx.receiver_count() == 0 {
                    continue;
                }
                tx.send(Arc::new(DaemonEvent {
                    seq,
                    kind: DaemonEventKind::ConnectionStateChanged,
                    payload: DaemonEventPayloadInner::ConnectionStateChanged(
                        chanvoy_core::ConnectionStateChangedPayload {
                            profile: "test".into(),
                            provider: Provider::Mattermost,
                            state: if seq % 2 == 0 {
                                WsConnectionState::Connecting
                            } else {
                                WsConnectionState::Disconnected
                            },
                            message: String::new(),
                        },
                    ),
                }))
                .unwrap();
            }
        };
        let result = tokio::select! {
            result = wait => result,
            _ = transitions => panic!("wait outlasted the reconnect fixture"),
        };
        let scans = server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .filter(|req| req.url.path().ends_with("/posts"))
            .count();
        (result, scans)
    }

    #[tokio::test]
    async fn reconnect_traffic_cannot_postpone_anchored_history() {
        let live = wiremock::ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "order":["new"], "posts":{"new":{"id":"new", "channel_id":"ch-1", "user_id":"u",
            "message":"wake", "create_at":1234, "root_id":""}}
        }));
        let (result, scans) = during_reconnects(live).await;
        assert_eq!(
            scans, 2,
            "expected backfill and one live scan, got {result:?}"
        );
        assert_eq!(result.unwrap().messages[0].id, "new");
    }

    #[tokio::test]
    async fn reconnect_traffic_with_empty_history_is_clean_silence() {
        let live =
            wiremock::ResponseTemplate::new(200).set_body_json(serde_json::json!({"posts":{}}));
        let (result, scans) = during_reconnects(live).await;
        assert_eq!(scans, 2);
        assert!(
            matches!(result, Err(CoreError::WaitTimeout(_))),
            "{result:?}"
        );
    }

    #[tokio::test]
    async fn reconnect_traffic_does_not_hide_failed_live_history() {
        let (result, scans) = during_reconnects(wiremock::ResponseTemplate::new(503)).await;
        assert!(scans >= 2);
        assert!(
            matches!(result, Err(CoreError::WaitProviderDegraded { ref message, .. })
            if message == "deadline reached while provider observation was failing"),
            "{result:?}"
        );
    }

    fn pred(contains: Option<&str>, pattern: Option<&str>) -> WaitPredicate {
        WaitPredicate::compile("bot", "ch-1", contains, pattern, false, "bot").expect("compile")
    }

    fn pred_mention() -> WaitPredicate {
        WaitPredicate::compile("bot", "ch-1", None, None, true, "agent-bravo-devlead")
            .expect("compile")
    }

    fn msg(id: &str, user: &str, body: &str, create_at: i64) -> Message {
        Message {
            id: id.into(),
            user_id: user.into(),
            username: user.into(),
            message: body.into(),
            create_at,
            root_id: id.into(),
            mention_user_ids: None,
        }
    }

    fn inbound_event(post_id: &str, body: &str, create_at: i64) -> Arc<DaemonEvent> {
        Arc::new(DaemonEvent {
            seq: 1,
            kind: DaemonEventKind::InboundMessage,
            payload: DaemonEventPayloadInner::Inbound(InboundEventPayload {
                profile: "t".into(),
                provider: Provider::Mattermost,
                channel_id: "ch-1".into(),
                channel_name: "c".into(),
                channel_type: String::new(),
                post_id: post_id.into(),
                root_id: post_id.into(),
                sender_id: "u".into(),
                sender_username: "u".into(),
                message: body.into(),
                create_at,
                received_at: create_at,
                mentioned: false,
                mention_user_ids: None,
            }),
        })
    }

    #[test]
    fn contains_case_sensitive() {
        let p = pred(Some("ASSENT"), None);
        assert!(p.matches_message(&msg("1", "u", "panel ASSENT here", 1)));
        assert!(!p.matches_message(&msg("2", "u", "panel assent here", 1)));
    }

    #[test]
    fn pattern_case_insensitive_flag() {
        let p = pred(None, Some("(?i)assent"));
        assert!(p.matches_message(&msg("1", "u", "Assent granted", 1)));
    }

    #[test]
    fn contains_and_pattern() {
        let p = pred(Some("RATIFY"), Some("(?i)entarch"));
        assert!(p.matches_message(&msg("1", "u", "entarch: RATIFY", 1)));
        assert!(!p.matches_message(&msg("2", "u", "entarch: REVISE", 1)));
        assert!(!p.matches_message(&msg("3", "u", "other: RATIFY", 1)));
    }

    #[test]
    fn self_posts_ignored() {
        let p = pred(Some("hi"), None);
        assert!(!p.matches_message(&msg("1", "bot", "hi", 1)));
    }

    #[test]
    fn empty_contains_refused() {
        let err = WaitPredicate::compile("bot", "ch", Some(""), None, false, "bot").unwrap_err();
        assert!(matches!(err, CoreError::WaitFilterInvalid(_)));
    }

    #[test]
    fn pattern_over_256_refused() {
        let big = "a".repeat(FILTER_SOURCE_MAX_BYTES + 1);
        let err = WaitPredicate::compile("bot", "ch", None, Some(&big), false, "bot").unwrap_err();
        assert!(matches!(err, CoreError::WaitFilterInvalid(_)));
    }

    #[test]
    fn contains_over_256_refused() {
        let big = "a".repeat(FILTER_SOURCE_MAX_BYTES + 1);
        let err = WaitPredicate::compile("bot", "ch", Some(&big), None, false, "bot").unwrap_err();
        assert!(matches!(err, CoreError::WaitFilterInvalid(_)));
    }

    #[test]
    fn invalid_regex_refused() {
        let err = WaitPredicate::compile("bot", "ch", None, Some("("), false, "bot").unwrap_err();
        assert!(matches!(err, CoreError::WaitFilterInvalid(_)));
    }

    #[test]
    fn motivating_case_insensitive_patterns_compile_under_size_cap() {
        for pat in ["(?i)assent", "(?i)ASSENT|RATIFY", "(?i)assent|ratify"] {
            WaitPredicate::compile("bot", "ch", None, Some(pat), false, "bot").expect(pat);
        }
    }

    #[test]
    fn first_match_is_chronological() {
        let p = pred(Some("X"), None);
        let msgs = vec![msg("b", "u", "X late", 200), msg("a", "u", "X early", 100)];
        let hit = first_match(&msgs, &p, &HashSet::new()).unwrap();
        assert_eq!(hit.id, "a");
    }

    #[test]
    fn mention_filter_requires_exact_bot_token() {
        let p = pred_mention();
        assert!(p.matches_message(&msg("1", "u", "@agent-bravo-devlead please", 1)));
        assert!(!p.matches_message(&msg("2", "u", "ACK without mention", 1)));
        assert!(!p.matches_message(&msg("3", "u", "@agent-bravo-devlead-extra suffix", 1)));
        assert!(!p.matches_message(&msg("4", "bot", "@agent-bravo-devlead self", 1)));
        let anded = WaitPredicate::compile(
            "bot",
            "ch-1",
            Some("please"),
            None,
            true,
            "agent-bravo-devlead",
        )
        .unwrap();
        assert!(anded.matches_message(&msg("5", "u", "@agent-bravo-devlead please", 1)));
        assert!(!anded.matches_message(&msg("6", "u", "@agent-bravo-devlead no", 1)));
    }

    #[test]
    fn mention_case_variant_matches_inbound_and_rest_from_body() {
        let p = pred_mention();
        let body = "@Agent-Bravo-Devlead please";
        let rest = msg("r1", "u", body, 1);
        let inbound = InboundEventPayload {
            profile: "t".into(),
            provider: Provider::Mattermost,
            channel_id: "ch-1".into(),
            channel_name: "general".into(),
            channel_type: String::new(),
            post_id: "r1".into(),
            root_id: "r1".into(),
            sender_id: "u".into(),
            sender_username: "alice".into(),
            message: body.into(),
            create_at: 1,
            received_at: 1,
            mentioned: false,
            mention_user_ids: None,
        };
        assert!(p.matches_message(&rest));
        assert!(p.matches_inbound(&inbound));
    }

    #[test]
    fn metacharacters_literal_under_contains() {
        let p = pred(Some("a+b"), None);
        assert!(p.matches_message(&msg("1", "u", "use a+b here", 1)));
        assert!(!p.matches_message(&msg("2", "u", "use aaab here", 1)));
    }

    #[test]
    fn inbound_channel_id_must_match() {
        let p = pred(None, None);
        let good = InboundEventPayload {
            profile: "t".into(),
            provider: Provider::Mattermost,
            channel_id: "ch-1".into(),
            channel_name: "general".into(),
            channel_type: String::new(),
            post_id: "p1".into(),
            root_id: "p1".into(),
            sender_id: "u".into(),
            sender_username: "alice".into(),
            message: "hello".into(),
            create_at: 1,
            received_at: 1,
            mentioned: false,
            mention_user_ids: None,
        };
        assert!(p.matches_inbound(&good));
        let mut other = good.clone();
        other.channel_id = "ch-other".into();
        assert!(!p.matches_inbound(&other));
    }

    #[test]
    fn pure_deadline_is_clean_deadman_not_provider() {
        let err = deadline_error("ops", false, None);
        assert!(matches!(err, CoreError::WaitTimeout(_)));
    }

    #[test]
    fn all_server_errors_and_429_are_retryable() {
        for code in [429u16, 500, 501, 502, 503, 504, 507] {
            let status = StatusCode::from_u16(code).expect("status");
            let err = CoreError::Api {
                status,
                message: format!("probe {code}"),
            };
            assert!(
                is_retryable_provider(&err),
                "status {code} must be retryable under AC-W6"
            );
        }
        let client_err = CoreError::Api {
            status: StatusCode::BAD_REQUEST,
            message: "no".into(),
        };
        assert!(!is_retryable_provider(&client_err));
    }

    #[test]
    fn first_match_engine_is_v3_only() {
        assert!(uses_first_match_engine(
            chanvoy_core::WAIT_CHANNEL_V3_METHOD
        ));
        assert!(!uses_first_match_engine("wait_channel"));
        assert!(!uses_first_match_engine("wait_channel_v2"));
        assert!(!uses_first_match_engine("wait_channels_v1"));
    }

    #[test]
    fn monitored_channel_selects_event_bus_observation() {
        let listed = vec!["ops".into(), "tooling".into()];
        assert!(channel_name_is_monitored(&listed, "ops"));
        assert!(channel_name_is_monitored(&listed, "OPS"));
        assert!(!channel_name_is_monitored(&listed, "brief-per-042"));
        assert!(!channel_name_is_monitored(&[], "ops"));
    }

    #[test]
    fn zero_timeout_is_filter_invalid_not_deadman() {
        let err = validate_wait_timeout_secs(0).unwrap_err();
        assert!(
            matches!(err, CoreError::WaitFilterInvalid(_)),
            "zero timeout must be input hard, got {err:?}"
        );
        assert!(validate_wait_timeout_secs(1).is_ok());
    }

    #[test]
    fn retryable_deadline_is_provider_degraded() {
        let err = deadline_error("ops", true, Some("500s".into()));
        match err {
            CoreError::WaitProviderDegraded { channel, message } => {
                assert_eq!(channel, "ops");
                assert!(message.contains("500"));
            }
            other => panic!("expected WaitProviderDegraded, got {other:?}"),
        }
    }

    /// Seam: earlier bus match wins over later REST backfill match (R2 #2).
    #[test]
    fn earlier_bus_match_wins_over_later_rest_backfill() {
        let p = pred(Some("X"), None);
        let rest = vec![msg("p2", "u", "X later", 200)];
        let mut bus = VecDeque::new();
        bus.push_back(inbound_event("p1", "X earlier", 100));
        let hit = first_match_bus_then_rest(&rest, &bus, &p, &HashSet::new(), None).unwrap();
        assert_eq!(
            hit.id, "p1",
            "must prefer bus arrival over REST timestamp order"
        );
    }

    #[test]
    fn monitored_stream_match_does_not_require_rest_page() {
        let p = pred(Some("ASSENT"), None);
        let mut bus = VecDeque::new();
        bus.push_back(inbound_event("bus-1", "panel ASSENT", 10));
        let hit = first_match_bus_then_rest(&[], &bus, &p, &HashSet::new(), None)
            .expect("bus inbound must deliver without a REST page");
        assert_eq!(hit.id, "bus-1");
    }

    #[test]
    fn explicit_after_blocks_bus_until_rest_confirms() {
        let p = pred(Some("X"), None);
        let mut bus = VecDeque::new();
        bus.push_back(inbound_event("old", "X pre-anchor", 50));
        let eligible = HashSet::new();
        assert!(
            first_match_bus_then_rest(&[], &bus, &p, &HashSet::new(), Some(&eligible)).is_none(),
            "pre-anchor bus must not fire under --after"
        );
        let mut eligible = HashSet::new();
        eligible.insert("new".into());
        bus.push_back(inbound_event("new", "X post-anchor", 150));
        let hit =
            first_match_bus_then_rest(&[], &bus, &p, &HashSet::new(), Some(&eligible)).unwrap();
        assert_eq!(hit.id, "new");
    }

    /// F1 live sequence: bus match before REST eligibility must not be
    /// marked processed / dropped; REST confirm then fires exactly once.
    #[test]
    fn after_gated_bus_match_survives_reconcile_until_rest_confirms() {
        let p = pred(Some("X"), None);
        let mut bus = VecDeque::new();
        bus.push_back(inbound_event("new", "X post-anchor", 150));
        let mut eligible = HashSet::new();
        let mut processed = HashSet::new();

        assert!(
            first_match_bus_then_rest(&[], &bus, &p, &processed, Some(&eligible)).is_none(),
            "unconfirmed after-gated match must not fire yet"
        );
        reconcile_bus_after_eval(&mut bus, &p, &mut processed, Some(&eligible));
        assert!(
            !processed.contains("new"),
            "must not mark unconfirmed body-match processed"
        );
        assert_eq!(bus.len(), 1, "must retain pending candidate");

        eligible.insert("new".into());
        let hit = first_match_bus_then_rest(&[], &bus, &p, &processed, Some(&eligible))
            .expect("REST-confirmed bus match must fire once");
        assert_eq!(hit.id, "new");

        // Same id via REST page must not double-fire after processed.
        processed.insert(hit.id.clone());
        reconcile_bus_after_eval(&mut bus, &p, &mut processed, Some(&eligible));
        assert!(bus.is_empty());
        assert!(
            first_match_bus_then_rest(
                &[msg("new", "u", "X post-anchor", 150)],
                &bus,
                &p,
                &processed,
                Some(&eligible),
            )
            .is_none(),
            "must not fire a second time"
        );
    }

    /// F1/F2: delayed pre-anchor matching bus event never fires; after a
    /// successful complete after-scan it is dropped (not retained forever).
    #[test]
    fn pre_anchor_bus_match_dropped_after_successful_scan() {
        let p = pred(Some("X"), None);
        let mut bus = VecDeque::new();
        bus.push_back(inbound_event("old", "X pre-anchor", 50));
        let mut eligible = HashSet::new();
        let mut processed = HashSet::new();

        assert!(first_match_bus_then_rest(&[], &bus, &p, &processed, Some(&eligible)).is_none());
        reconcile_bus_after_eval(&mut bus, &p, &mut processed, Some(&eligible));
        assert!(!processed.contains("old"));
        assert_eq!(bus.len(), 1, "pending until a successful complete scan");

        // Successful exhaustive scan confirms only "other" — not "old".
        eligible.insert("other".into());
        let rest = vec![msg("other", "u", "no match body", 200)];
        assert!(
            first_match_bus_then_rest(&rest, &bus, &p, &processed, Some(&eligible)).is_none(),
            "pre-anchor bus must not fire when REST never confirms its id"
        );
        reconcile_bus_after_eval(&mut bus, &p, &mut processed, Some(&eligible));
        drop_pending_non_members_after_success(&mut bus, &p, Some(&eligible));
        assert!(bus.is_empty(), "proven non-member must leave the buffer");
        assert!(
            !processed.contains("old"),
            "non-member drop must not mark processed (REST race safety)"
        );
    }

    /// F2: failed/timeout REST must not drop pending after-gated matches.
    #[test]
    fn failed_scan_retains_pending_after_gated_matches() {
        let p = pred(Some("X"), None);
        let mut bus = VecDeque::new();
        bus.push_back(inbound_event("maybe", "X candidate", 150));
        let eligible = HashSet::new();
        let mut processed = HashSet::new();
        reconcile_bus_after_eval(&mut bus, &p, &mut processed, Some(&eligible));
        assert_eq!(bus.len(), 1);
        // Simulate failure path: reconcile only, no drop_pending_non_members.
        reconcile_bus_after_eval(&mut bus, &p, &mut processed, Some(&eligible));
        assert_eq!(bus.len(), 1, "must retain pending across failed REST");
    }

    /// F2: repeated delayed pre-anchor noise does not grow the buffer after
    /// each successful complete scan.
    #[test]
    fn repeated_pre_anchor_noise_stays_bounded_after_success() {
        let p = pred(Some("X"), None);
        let mut bus = VecDeque::new();
        let mut eligible = HashSet::new();
        eligible.insert("real".into());
        let mut processed = HashSet::new();
        for i in 0..50 {
            bus.push_back(inbound_event(&format!("old{i}"), "X noise", i));
            reconcile_bus_after_eval(&mut bus, &p, &mut processed, Some(&eligible));
            drop_pending_non_members_after_success(&mut bus, &p, Some(&eligible));
        }
        assert!(
            bus.is_empty(),
            "buffer must not retain pre-anchor noise across successful scans"
        );
        assert!(bus.len() < 5, "bounded after repeated noise");
    }

    /// Bare wait: non-match channel inbound is terminal and dropped.
    #[test]
    fn bare_wait_reconcile_marks_channel_inbound_processed() {
        let p = pred(Some("X"), None);
        let mut bus = VecDeque::new();
        bus.push_back(inbound_event("p1", "nope", 1));
        let mut processed = HashSet::new();
        reconcile_bus_after_eval(&mut bus, &p, &mut processed, None);
        assert!(processed.contains("p1"));
        assert!(bus.is_empty());
    }

    #[test]
    fn event_bus_has_no_replay_of_pre_subscribe_events() {
        use chanvoy_core::EventBus;

        let bus = EventBus::new(16);
        bus.emit(DaemonEvent {
            seq: 0,
            kind: DaemonEventKind::InboundMessage,
            payload: DaemonEventPayloadInner::Inbound(InboundEventPayload {
                profile: "t".into(),
                provider: Provider::Mattermost,
                channel_id: "ch".into(),
                channel_name: "c".into(),
                channel_type: String::new(),
                post_id: "pre".into(),
                root_id: "pre".into(),
                sender_id: "u".into(),
                sender_username: "u".into(),
                message: "pre".into(),
                create_at: 1,
                received_at: 1,
                mentioned: false,
                mention_user_ids: None,
            }),
        });
        let mut rx = bus.subscribe();
        assert!(matches!(
            rx.try_recv(),
            Err(broadcast::error::TryRecvError::Empty)
        ));
        bus.emit(DaemonEvent {
            seq: 0,
            kind: DaemonEventKind::InboundMessage,
            payload: DaemonEventPayloadInner::Inbound(InboundEventPayload {
                profile: "t".into(),
                provider: Provider::Mattermost,
                channel_id: "ch".into(),
                channel_name: "c".into(),
                channel_type: String::new(),
                post_id: "post".into(),
                root_id: "post".into(),
                sender_id: "u".into(),
                sender_username: "u".into(),
                message: "post".into(),
                create_at: 2,
                received_at: 2,
                mentioned: false,
                mention_user_ids: None,
            }),
        });
        let got = rx.try_recv().expect("post-sub event");
        match &got.payload {
            DaemonEventPayloadInner::Inbound(p) => assert_eq!(p.post_id, "post"),
            _ => panic!("expected inbound"),
        }
    }

    #[test]
    fn push_wait_refuses_a_live_ws_error_without_echoing_it() {
        let err = refuse_ws_snapshot(
            WsAdmissionSnapshot {
                connection: WsConnectionState::Healthy,
                last_error: Some("https://private.example/token/secret timed out"),
                reconnect_count: 3,
                health: Some(chanvoy_core::DaemonHealthState::Healthy),
                suspected_gap: false,
                catchup_in_flight: false,
                admission_closed: None,
            },
            "org/panel",
        )
        .expect_err("live websocket error must refuse");
        match err {
            CoreError::WaitProviderDegraded { channel, message } => {
                assert_eq!(channel, "org/panel");
                assert!(message.contains("daemon status"));
                assert!(message.contains("last confirmed cursor"));
                assert!(!message.contains("private.example"));
                assert!(!message.contains("secret"));
            }
            other => panic!("expected provider-degraded refusal, got {other:?}"),
        }
    }

    #[test]
    fn recovered_ws_snapshot_does_not_refuse_wait() {
        assert!(refuse_ws_snapshot(
            WsAdmissionSnapshot {
                connection: WsConnectionState::Healthy,
                last_error: None,
                reconnect_count: 3,
                health: Some(chanvoy_core::DaemonHealthState::Healthy),
                suspected_gap: false,
                catchup_in_flight: false,
                admission_closed: None,
            },
            "org/panel"
        )
        .is_ok());
    }

    #[test]
    fn disconnected_ws_refuses_even_without_an_error_body() {
        assert!(matches!(
            refuse_ws_snapshot(
                WsAdmissionSnapshot {
                    connection: WsConnectionState::Disconnected,
                    last_error: None,
                    reconnect_count: 1,
                    health: Some(chanvoy_core::DaemonHealthState::Disconnected),
                    suspected_gap: false,
                    catchup_in_flight: false,
                    admission_closed: None,
                },
                "org/panel"
            ),
            Err(CoreError::WaitProviderDegraded { .. })
        ));
    }

    #[test]
    fn authenticated_recovery_and_catchup_still_refuse_wait() {
        assert!(matches!(
            refuse_ws_snapshot(
                WsAdmissionSnapshot {
                    connection: WsConnectionState::Healthy,
                    last_error: None,
                    reconnect_count: 3,
                    health: Some(chanvoy_core::DaemonHealthState::Recovering),
                    suspected_gap: false,
                    catchup_in_flight: true,
                    admission_closed: None,
                },
                "org/panel"
            ),
            Err(CoreError::WaitProviderDegraded { .. })
        ));
    }

    #[test]
    fn cold_start_catchup_is_admissible() {
        assert!(refuse_ws_snapshot(
            WsAdmissionSnapshot {
                connection: WsConnectionState::Healthy,
                last_error: None,
                reconnect_count: 0,
                health: Some(chanvoy_core::DaemonHealthState::Healthy),
                suspected_gap: false,
                catchup_in_flight: true,
                admission_closed: None,
            },
            "org/panel"
        )
        .is_ok());
    }

    #[tokio::test]
    async fn single_push_wait_fails_before_ownership_provider_or_attention() {
        let state = state_with_failed_ws(&["panel"]).await;
        let attention_before = state.attention_state.lock().await.clone();
        let started = std::time::Instant::now();
        let err = wait_with_params_v3(
            &state,
            WaitRequest {
                channel: "panel",
                timeout_secs: 600,
                team: Some("org"),
                contains: None,
                pattern: None,
                mention: false,
                after: None,
                replace_wait_id: None,
                emit_wait_ids: true,
            },
        )
        .await
        .expect_err("failed push observation must refuse");
        assert!(matches!(err, CoreError::WaitProviderDegraded { .. }));
        assert!(started.elapsed() < Duration::from_secs(1));
        assert_eq!(state.wait_owners.armed_count(), 0);
        assert_eq!(state.wait_owners.provider_io_count(), 0);
        assert_eq!(*state.attention_state.lock().await, attention_before);
    }

    #[tokio::test]
    async fn fan_in_push_wait_fails_before_ownership_provider_or_attention() {
        let state = state_with_failed_ws(&["push"]).await;
        let attention_before = state.attention_state.lock().await.clone();
        let params = WaitChannelsParams {
            arms: vec![
                WaitChannelArm {
                    team: "org".into(),
                    channel: "push".into(),
                    after: None,
                },
                WaitChannelArm {
                    team: "org".into(),
                    channel: "rest".into(),
                    after: None,
                },
            ],
            timeout_secs: 600,
            contains: None,
            pattern: None,
            mention: false,
        };
        let started = std::time::Instant::now();
        let err = match crate::waitprims_fanin::wait_channels_first_match(&state, params).await {
            Ok(_) => panic!("mixed fan-in must refuse when its push arm is failed"),
            Err(err) => err,
        };
        match err {
            CoreError::WaitProviderDegraded { channel, .. } => {
                assert_eq!(channel, "org/push");
            }
            other => panic!("expected provider-degraded refusal, got {other:?}"),
        }
        assert!(started.elapsed() < Duration::from_secs(1));
        assert_eq!(state.wait_owners.armed_count(), 0);
        assert_eq!(state.wait_owners.provider_io_count(), 0);
        assert_eq!(*state.attention_state.lock().await, attention_before);
    }

    #[tokio::test]
    async fn pre_healthy_recovery_boundary_refuses_before_leases_or_attention() {
        let state = state_with_recovery_in_flight(&["push"]).await;
        let attention_before = state.attention_state.lock().await.clone();
        let ws = state
            .ws_state_holder
            .lock()
            .await
            .clone()
            .expect("ws state");
        let boundary = ws.status_snapshot().await;
        assert_eq!(
            boundary.connection_state,
            Some(WsConnectionState::Connecting)
        );
        assert_eq!(boundary.last_error, None);
        assert_eq!(boundary.catchup_in_flight, Some(true));

        let single = wait_with_params_v3(
            &state,
            WaitRequest {
                channel: "push",
                timeout_secs: 600,
                team: Some("org"),
                contains: None,
                pattern: None,
                mention: false,
                after: None,
                replace_wait_id: None,
                emit_wait_ids: true,
            },
        )
        .await;
        assert!(matches!(
            single,
            Err(CoreError::WaitProviderDegraded { .. })
        ));

        let fan_in = crate::waitprims_fanin::wait_channels_first_match(
            &state,
            WaitChannelsParams {
                arms: vec![
                    WaitChannelArm {
                        team: "org".into(),
                        channel: "push".into(),
                        after: None,
                    },
                    WaitChannelArm {
                        team: "org".into(),
                        channel: "rest".into(),
                        after: None,
                    },
                ],
                timeout_secs: 600,
                contains: None,
                pattern: None,
                mention: false,
            },
        )
        .await;
        assert!(matches!(
            fan_in,
            Err(CoreError::WaitProviderDegraded { .. })
        ));
        assert_eq!(state.wait_owners.armed_count(), 0);
        assert_eq!(state.wait_owners.provider_io_count(), 0);
        assert_eq!(*state.attention_state.lock().await, attention_before);
    }

    #[tokio::test]
    async fn pre_auth_clean_reconnect_refuses_single_and_fan_in_before_admission() {
        let state = state_at_clean_reconnect_before_auth(&["push"]).await;
        let attention_before = state.attention_state.lock().await.clone();
        let ws = state
            .ws_state_holder
            .lock()
            .await
            .clone()
            .expect("ws state");
        let boundary = ws.status_snapshot().await;
        assert_eq!(
            boundary.connection_state,
            Some(WsConnectionState::Connecting)
        );
        assert_eq!(boundary.last_error, None);
        assert_eq!(boundary.reconnect_count, Some(1));
        assert_eq!(boundary.catchup_in_flight, Some(false));

        let single = wait_with_params_v3(
            &state,
            WaitRequest {
                channel: "push",
                timeout_secs: 600,
                team: Some("org"),
                contains: None,
                pattern: None,
                mention: false,
                after: None,
                replace_wait_id: None,
                emit_wait_ids: true,
            },
        )
        .await;
        assert!(matches!(
            single,
            Err(CoreError::WaitProviderDegraded { .. })
        ));

        let fan_in = crate::waitprims_fanin::wait_channels_first_match(
            &state,
            WaitChannelsParams {
                arms: vec![
                    WaitChannelArm {
                        team: "org".into(),
                        channel: "push".into(),
                        after: None,
                    },
                    WaitChannelArm {
                        team: "org".into(),
                        channel: "rest".into(),
                        after: None,
                    },
                ],
                timeout_secs: 600,
                contains: None,
                pattern: None,
                mention: false,
            },
        )
        .await;
        assert!(matches!(
            fan_in,
            Err(CoreError::WaitProviderDegraded { .. })
        ));
        assert_eq!(state.wait_owners.armed_count(), 0);
        assert_eq!(state.wait_owners.provider_io_count(), 0);
        assert_eq!(*state.attention_state.lock().await, attention_before);
    }

    #[tokio::test]
    async fn mixed_after_grace_completion_fields_remain_closed_before_admission_commit() {
        let state = state_at_recovery_completion_boundary(&["push"]).await;
        let attention_before = state.attention_state.lock().await.clone();
        let ws = state
            .ws_state_holder
            .lock()
            .await
            .clone()
            .expect("ws state");
        let snapshot = ws.status_snapshot().await;
        assert_eq!(snapshot.connection_state, Some(WsConnectionState::Healthy));
        assert_eq!(snapshot.last_error, None);
        assert_eq!(snapshot.suspected_gap, Some(false));
        assert_eq!(snapshot.catchup_in_flight, Some(false));
        assert_eq!(snapshot.admission_closed, Some(true));

        let single = wait_with_params_v3(
            &state,
            WaitRequest {
                channel: "push",
                timeout_secs: 600,
                team: Some("org"),
                contains: None,
                pattern: None,
                mention: false,
                after: None,
                replace_wait_id: None,
                emit_wait_ids: true,
            },
        )
        .await;
        assert!(matches!(
            single,
            Err(CoreError::WaitProviderDegraded { .. })
        ));

        let fan_in = crate::waitprims_fanin::wait_channels_first_match(
            &state,
            WaitChannelsParams {
                arms: vec![
                    WaitChannelArm {
                        team: "org".into(),
                        channel: "push".into(),
                        after: None,
                    },
                    WaitChannelArm {
                        team: "org".into(),
                        channel: "rest".into(),
                        after: None,
                    },
                ],
                timeout_secs: 600,
                contains: None,
                pattern: None,
                mention: false,
            },
        )
        .await;
        assert!(matches!(
            fan_in,
            Err(CoreError::WaitProviderDegraded { .. })
        ));
        assert_eq!(state.wait_owners.armed_count(), 0);
        assert_eq!(state.wait_owners.provider_io_count(), 0);
        assert_eq!(*state.attention_state.lock().await, attention_before);

        ws.observation_admission_closed
            .store(false, std::sync::atomic::Ordering::Release);
        assert!(
            refuse_current_ws_failure(&state, "push").await.is_ok(),
            "the single authoritative completion commit opens admission"
        );
    }
    #[tokio::test]
    async fn channel_follow_validation_refusal_uses_actual_wrapper_driver_and_ready_only_writer() {
        use crate::follow_delivery::{tests::HeldWriter, ChannelDelivery};
        use tokio::io::{AsyncBufReadExt, BufReader};
        use tokio::net::UnixStream;
        for invalid_channel in [false, true] {
            for stage in [None, Some(0), Some(7)] {
                let mock = wiremock::MockServer::start().await;
                let mut state = state_with_failed_ws(&[]).await;
                state.profile.server_url = mock.uri();
                state.client =
                    MattermostClient::new(&state.profile, "synthetic-token".into()).unwrap();
                let state = Arc::new(state);
                let watched = Arc::clone(&state);
                let (server, client) = UnixStream::pair().unwrap();
                let (read, write) = server.into_split();
                write.as_ref().writable().await.unwrap();
                let mut writer = HeldWriter::new(write, stage, false);
                let mut reader = BufReader::new(read);
                let delivery = ChannelDelivery::new(tokio_util::sync::CancellationToken::new());
                let watched_delivery = delivery.clone();
                let (tx, rx) = tokio::sync::mpsc::channel(1);
                let task = tokio::spawn(async move {
                    let follow = wait_with_params_follow(
                        &state,
                        WaitRequest {
                            channel: if invalid_channel { "" } else { "ops" },
                            timeout_secs: if invalid_channel { 2 } else { 0 },
                            team: Some("org"),
                            contains: None,
                            pattern: None,
                            mention: false,
                            after: None,
                            replace_wait_id: None,
                            emit_wait_ids: true,
                        },
                        tx,
                        None,
                        tokio_util::sync::CancellationToken::new(),
                        delivery.clone(),
                    );
                    delivery
                        .serve(&mut writer, &mut reader, uuid::Uuid::nil(), rx, follow)
                        .await
                });
                let outcome = tokio::time::timeout(Duration::from_secs(2), task)
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(outcome.is_ok(), stage.is_none());
                let mut client = BufReader::new(client);
                let mut line = String::new();
                client.read_line(&mut line).await.unwrap();
                if stage.is_none() {
                    let response: serde_json::Value =
                        serde_json::from_str(line.trim_end()).unwrap();
                    assert!(response["error"].is_object());
                    assert!(response.get("result").is_none());
                } else {
                    assert!(!line.ends_with('\n'));
                }
                assert!(watched_delivery.published_deadline().is_none());
                assert!(!watched_delivery.session_published());
                assert!(!watched_delivery.armed_committed());
                assert!(watched.wait_owners.snapshot("ch-1").is_none());
                assert_eq!(watched.wait_owners.armed_count(), 0);
                assert_eq!(watched.wait_owners.provider_io_count(), 0);
                assert!(watched.subscriptions.lock().await.is_empty());
                assert!(mock.received_requests().await.unwrap().is_empty());
            }
        }
    }
    #[tokio::test]
    async fn channel_follow_later_validation_uses_original_deadline_without_early_exemption() {
        use crate::follow_delivery::{tests::HeldWriter, ChannelDelivery};
        use tokio::io::BufReader;
        use tokio::net::UnixStream;
        let mock = wiremock::MockServer::start().await;
        let mut state = state_with_failed_ws(&[]).await;
        state.profile.server_url = mock.uri();
        state.client = MattermostClient::new(&state.profile, "synthetic-token".into()).unwrap();
        let (server, _client) = UnixStream::pair().unwrap();
        let (read, write) = server.into_split();
        let mut writer = HeldWriter::new(write, Some(0), false);
        let mut reader = BufReader::new(read);
        let client_gone = tokio_util::sync::CancellationToken::new();
        let delivery = ChannelDelivery::new(client_gone.clone());
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        let follow = wait_with_params_follow(
            &state,
            WaitRequest {
                channel: "ops",
                timeout_secs: 1,
                team: Some("org"),
                contains: None,
                pattern: Some("["),
                mention: false,
                after: None,
                replace_wait_id: None,
                emit_wait_ids: true,
            },
            tx,
            None,
            client_gone,
            delivery.clone(),
        );
        assert!(tokio::time::timeout(
            Duration::from_secs(3),
            delivery.serve(&mut writer, &mut reader, uuid::Uuid::nil(), rx, follow)
        )
        .await
        .unwrap()
        .is_err());
        assert!(Instant::now() >= delivery.published_deadline().unwrap());
        assert!(!delivery.session_published());
        assert!(!delivery.armed_committed());
        assert_eq!(state.wait_owners.armed_count(), 0);
        assert_eq!(state.wait_owners.provider_io_count(), 0);
        assert!(mock.received_requests().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn channel_follow_eof_interrupts_actual_preacquire_provider_future() {
        use crate::follow_delivery::ChannelDelivery;
        use tokio::io::{AsyncWriteExt, BufReader};
        use tokio::net::UnixStream;
        let mock = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::any())
            .respond_with(
                wiremock::ResponseTemplate::new(200)
                    .set_body_json(serde_json::json!({}))
                    .set_delay(Duration::from_secs(5)),
            )
            .mount(&mock)
            .await;
        let mut state = state_with_failed_ws(&[]).await;
        state.profile.server_url = mock.uri();
        state.client = MattermostClient::new(&state.profile, "synthetic-token".into()).unwrap();
        let state = Arc::new(state);
        let watched = Arc::clone(&state);
        let (server, mut client) = UnixStream::pair().unwrap();
        let (read, mut writer) = server.into_split();
        writer.as_ref().writable().await.unwrap();
        let mut reader = BufReader::new(read);
        let client_gone = tokio_util::sync::CancellationToken::new();
        let delivery = ChannelDelivery::new(client_gone.clone());
        let watched_delivery = delivery.clone();
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        let task = tokio::spawn(async move {
            let follow = wait_with_params_follow(
                &state,
                WaitRequest {
                    channel: "ops",
                    timeout_secs: 3,
                    team: Some("org"),
                    contains: None,
                    pattern: None,
                    mention: false,
                    after: None,
                    replace_wait_id: None,
                    emit_wait_ids: true,
                },
                tx,
                None,
                client_gone,
                delivery.clone(),
            );
            delivery
                .serve(&mut writer, &mut reader, uuid::Uuid::nil(), rx, follow)
                .await
        });
        tokio::time::timeout(Duration::from_secs(2), async {
            while mock.received_requests().await.unwrap().is_empty() {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap();
        client.shutdown().await.unwrap();
        assert!(tokio::time::timeout(Duration::from_secs(1), task)
            .await
            .unwrap()
            .unwrap()
            .is_ok());
        assert!(Instant::now() < watched_delivery.published_deadline().unwrap());
        assert!(!watched_delivery.session_published());
        assert!(!watched_delivery.armed_committed());
        assert_eq!(watched.wait_owners.armed_count(), 0);
        assert!(watched.subscriptions.lock().await.is_empty());
        assert_eq!(mock.received_requests().await.unwrap().len(), 1);
    }
}
