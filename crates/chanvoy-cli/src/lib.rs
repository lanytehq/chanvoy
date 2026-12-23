mod managed_entry;
mod managed_environment;
mod managed_launch;
mod managed_retire;
pub use managed_entry::{prepare_process_entry, PreparedInvocation};
use std::io::{ErrorKind, IsTerminal, Read, Write};
mod daemon_assessment;
mod generation;
mod lifecycle;
mod profile_diagnostics;
use chanvoy_core::recovery::DaemonDisposition;
use chanvoy_core::startup::{self, Outcome as StartupOutcome, Phase as StartupPhase};
use profile_diagnostics::check_target;
#[cfg(unix)]
use std::os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process;
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::{env, ffi::OsStr};

use chanvoy_core::{
    check_search_operator_conflicts, classify_wait_dm_username, clock_check_from_observation,
    current_ws_observation_degraded, doctor_exit_code, format_basic as format_host_basic,
    format_extended as format_host_extended, host_generation_match, is_mattermost_post_id,
    load_active_profile, load_profile, load_token, observe_native_runtime_diagnostics,
    parse_after_channel_flag, parse_qualified_wait_selector, parse_time_window,
    pid_path_for_profile, provider_status_class, refuse_inbox_after, resolve_host_build_info,
    socket_path_for_profile, store_active_profile, store_profile, validate_wait_channels_params,
    AckResult, AttentionListResult, AttentionShowResult, AttentionSource, CapabilityClass, Channel,
    ChanvoyScopes, CheckResult, CheckVerdict, ClockCheck, CredentialMode, DaemonHealthState,
    DaemonStatus, DmConversation, Identity, LegacyChannel, MattermostClient, Message,
    NativeRuntimeDiagnostics, Notification, PinResult, PostReceipt, Profile, ProfileInventory,
    ProfileStatus, Provider, ReactionResult, SearchResult, SeedCursorsResult, SeededChannelOutcome,
    SocketAccessStatus, TimeWindowDefaultUnit, UnpinResult, UnreadNotifications, WaitChannelArm,
    WaitChannelSelector, WaitChannelV3Params, WaitChannelsParams, WaitChannelsResult,
    WaitDmFollowV2Params, WaitDmV1Params, WaitDmV1Result, WaitFollowEvent, WaitFollowEventKind,
    WaitFollowMode, WaitFollowV1Params, WaitFollowV2Params, WaitInboxFollowEvent,
    WaitInboxFollowV2Event, WaitInboxFollowV2Params, WaitInboxV1Params, WaitInboxV1Result,
    WaitResult, WsConnectionState, NOT_A_WAITABLE_PEER, POST_ID_NOT_INBOX_CURSOR,
    RPC_WAIT_ALREADY_ACTIVE, RPC_WAIT_CONFLICT_CHANGED, RPC_WAIT_REPLACED,
    RPC_WAIT_REPLACE_UNCONFIRMED, WAIT_CHANNELS_MAX_ARMS, WAIT_CHANNELS_MIN_ARMS, WAIT_DM_HELP,
    WAIT_FOLLOW_COALESCE_MS_MAX, WAIT_INBOX_HELP,
};
use chanvoy_daemon::{daemon_client, ping, start, status, DaemonError};
use clap::{Args, Parser, Subcommand, ValueEnum};
use thiserror::Error;
use time::{macros::format_description, OffsetDateTime};
use tokio::process::Command;
use tokio::sync::oneshot;

#[derive(Debug, Error)]
pub enum CliError {
    #[error(transparent)]
    Daemon(#[from] DaemonError),
    #[error(transparent)]
    Core(#[from] chanvoy_core::CoreError),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error("bootstrap error: {0}")]
    Bootstrap(String),
    #[error("identity probe rejected credential (HTTP {status})")]
    IdentityRejected { status: u16 },
    #[error("parent identity mismatch; configured profile identity refused")]
    ParentIdentityMismatch,
    #[error("{disposition:?}: {detail}")]
    DaemonAssessment {
        disposition: DaemonDisposition,
        detail: String,
    },
    /// CHAN-TASK-001: a background daemon spawn that never reached
    /// readiness. Distinct from `Daemon(NotRunning)` — that means "no daemon
    /// is listening", this means "we started one and it died during startup",
    /// which is a different operator action.
    #[error("daemon startup failed for profile {profile}: {detail}")]
    DaemonStartup { profile: String, detail: String },
    #[error(transparent)]
    Resolver(chanvoy_core::ResolverError),
    /// A running daemon that predates the verb the operator just used.
    ///
    /// Installing a new chanvoy unlinks the old binary rather than
    /// overwriting it, so a daemon that was already running keeps
    /// serving from its own copy until someone restarts it. The operator
    /// then has a CLI that knows a verb talking to a daemon that does
    /// not, and the honest wire answer is a JSON-RPC "method not found".
    /// Left unmapped that surfaces as `rpc error -32601: unknown method
    /// get_post` — a numeric code and an internal method name, neither
    /// of which is the operator's verb and neither of which says what to
    /// do. The action is always the same, so name it.
    #[error(
        "the running daemon does not support `{verb}`; it was started from an \
         earlier chanvoy and keeps that binary until it is restarted. Cycle it \
         with `chanvoy daemon stop` then `chanvoy auto-setup`, and run the \
         command again."
    )]
    DaemonPredatesVerb { verb: String },
}

impl From<chanvoy_core::ResolverError> for CliError {
    fn from(value: chanvoy_core::ResolverError) -> Self {
        CliError::Resolver(value)
    }
}

/// JSON-RPC "method not found". A daemon that has never heard of the
/// method the CLI just called answers with this and nothing else.
const RPC_UNKNOWN_METHOD: i64 = -32601;

/// Turn "unknown method" into the one instruction that resolves it.
///
/// Applied only at the call sites for verbs new enough to outrun a
/// long-lived daemon, so `verb` is the operator's spelling rather than
/// the internal method name. Every other failure passes through
/// untouched — this must not become a catch-all that recommends a
/// daemon restart for unrelated causes.
fn map_daemon_predates_verb(error: DaemonError, verb: &str) -> CliError {
    match &error {
        DaemonError::Rpc {
            code: RPC_UNKNOWN_METHOD,
            ..
        } => CliError::DaemonPredatesVerb {
            verb: verb.to_string(),
        },
        _ => error.into(),
    }
}

#[derive(Debug, Parser)]
#[command(
    name = "chanvoy",
    version,
    about = "Mattermost control-plane client for Lanyte"
)]
struct Cli {
    #[arg(long, global = true)]
    profile: Option<String>,
    /// Machine-readable stdout (JSON).
    #[arg(long, global = true)]
    json: bool,
    #[command(subcommand)]
    command: CommandSet,
}

#[derive(Debug, Subcommand)]
enum CommandSet {
    /// Start/stop/status for the long-lived daemon process.
    #[command(subcommand)]
    Daemon(DaemonCommand),
    /// Create, list, and manage local profiles.
    #[command(subcommand)]
    Profile(ProfileCommand),
    /// Bot identity for this profile.
    Whoami,
    /// List channels the bot can see (optionally one team).
    Channels(ChannelsArgs),
    /// List DM conversations.
    Dms,
    /// List recent posts (time / id modes); pure observe unless --advance.
    Read(ReadArgs),
    /// Exit 0 if the channel has new posts since the cursor; exit 1 if none.
    Check(CheckArgs),
    /// Post a message; --reply-to for threads.
    Post(PostArgs),
    /// Direct messages (send / read).
    #[command(subcommand)]
    Dm(DmCommand),
    /// Notify another bot (mention payload).
    Notify(NotifyArgs),
    /// List notifications / unread mentions.
    Notifications(ReadWindowArgs),
    /// Block for a matching channel post (or any non-self post), or deadman; prefer --after + --contains. Repeated --channel waits on 2–8 channels.
    Wait(WaitArgs),
    /// Fetch a channel's pinned posts. Pure read, no cursor side
    /// effects. Uses the cross-team channel resolver; accepts
    /// <team>/<channel> syntax and the --team flag.
    Pinned(PinnedArgs),
    /// Fetch a single post by id from a named channel. Refuses if the
    /// post is not in that channel, before returning any of its
    /// content. Pure read, no cursor side effects. Accepts
    /// <team>/<channel> syntax and the --team flag.
    Show(ShowArgs),
    /// Read a whole thread — the root post plus every reply. The id may
    /// be the root's or any reply's; both read the same thread. Pure
    /// read, no cursor side effects. Accepts <team>/<channel> syntax
    /// and the --team flag.
    Thread(ThreadArgs),
    /// Advance the attention cursor to the channel's current latest
    /// post without fetching content. Uses the cross-team channel
    /// resolver; accepts <team>/<channel> syntax.
    Ack(AckArgs),
    /// Add an emoji reaction to a post under the bot's identity.
    /// Channel positional for multi-provider portability (Slack's
    /// reactions API requires channel + message_ts even though
    /// Mattermost keys by post-id alone). Idempotent on duplicate-react.
    React(ReactArgs),
    /// Remove the bot's emoji reaction. Idempotent on missing-reaction
    /// (success exit).
    Unreact(ReactArgs),
    /// Pin a post under the bot's identity. Channel positional matches
    /// the cross-team γ hybrid resolver convention; accepts
    /// <team>/<channel> syntax and the --team flag. Idempotent on
    /// already-pinned: JSON output surfaces `was_already_pinned`.
    Pin(PinArgs),
    /// Unpin a post. Symmetric to `pin`. Idempotent on already-unpinned;
    /// JSON output surfaces `was_already_unpinned`.
    Unpin(PinArgs),
    /// Channel-scoped search via Mattermost's
    /// `/teams/{id}/posts/search` endpoint. Channel positional and
    /// required (cross-channel search not yet supported). Refuses
    /// with a diagnostic on inline operator conflicts (`in:`,
    /// `from:`, `before:` / `after:`).
    Search(SearchArgs),
    /// Create / archive / restore channels and membership.
    #[command(subcommand)]
    Channel(ChannelCommand),
    /// Refresh profile from env and ensure the daemon is healthy.
    /// Reuses only a generation-matched daemon; a different or unverifiable
    /// build is retained and setup exits 6. Profile/credential refresh is unchanged.
    AutoSetup(AutoSetupArgs),
    /// Inspect daemon-held attention state (cursors, staleness verdicts).
    /// Strictly read-only: never mutates daemon state, never issues
    /// Mattermost API calls.
    #[command(subcommand)]
    Attention(AttentionCommand),
    /// Print the installed binary version (semver). Use `--extended` for
    /// CLI host identity and, when a daemon is reachable, the daemon pin
    /// (PER-038A dual identity for dirty dogfood after install).
    Version(VersionArgs),
    /// Read-visibility self-diagnostic: identity, dual pin, server-time
    /// clock skew, and optional channel access. Cursor-neutral — never
    /// posts, acks, advances, or calls `check`.
    Doctor(DoctorArgs),
    /// MCP 2026-07-28 access face on this profile's daemon (stdio or
    /// loopback HTTP). Same identity and DaemonClient as the CLI. Blocking
    /// `wait` does not wake Grok Bot.
    Mcp(McpArgs),
}

/// `chanvoy mcp` — stdio by default; `--listen 127.0.0.1:PORT` for HTTP.
#[derive(Debug, Args)]
struct McpArgs {
    /// Bind Streamable HTTP at this address. Must be `127.0.0.1:port`.
    /// Omit for newline-delimited JSON-RPC on stdio.
    #[arg(long, value_name = "ADDR")]
    listen: Option<String>,
}

/// `chanvoy doctor [channel]` — CHAN-TASK-003.
#[derive(Debug, Args)]
struct DoctorArgs {
    /// Optional channel to probe for membership / resolve access.
    /// Pure resolve only; does not read posts or touch attention state.
    channel: Option<String>,
    /// Team slug when the channel name is ambiguous, or for explicit
    /// `<team>` membership checks with the channel argument.
    #[arg(long)]
    team: Option<String>,
}

#[derive(Debug, Args)]
struct VersionArgs {
    /// Print host build identity: commit, built time, rustc, platform, dirty.
    /// With a live daemon, also reports the daemon process pin and whether
    /// CLI and daemon generations match.
    #[arg(long, short = 'e')]
    extended: bool,
}

#[derive(Debug, Subcommand)]
enum AttentionCommand {
    /// List tracked channels and cursor state for a profile.
    List,
    /// Show single-channel attention-state detail.
    Show(AttentionShowArgs),
}

#[derive(Debug, Args)]
struct ChannelsArgs {
    /// Filter to a single team. Without this, `chanvoy channels`
    /// lists every team the bot is a member of, grouped.
    #[arg(long, conflicts_with = "primary_team")]
    team: Option<String>,
    /// Print only the profile's primary team in the pre-cross-team
    /// single-team format. Back-compat escape hatch for tooling that
    /// depends on the old shape; the legacy JSON shape is preserved
    /// exactly (no `last_post_at` field added).
    #[arg(long, conflicts_with = "team")]
    primary_team: bool,
    /// Sort channels by recency. `active` = most-recent-first within
    /// each team group; channels with missing or zero activity sort
    /// last within their group. Preserves cross-team grouping; does
    /// NOT flatten globally.
    #[arg(long, conflicts_with = "primary_team", value_parser = ["active"])]
    sort: Option<String>,
}

#[derive(Debug, Args)]
struct AttentionShowArgs {
    /// Channel name.
    channel: String,
    /// Explicit team override for cross-team channel resolution.
    #[arg(long)]
    team: Option<String>,
}

#[derive(Debug, Args)]
struct AutoSetupArgs {
    /// Also set the resulting profile as the host-wide `active_profile` marker. Off by
    /// default: auto-setup never sets or overwrites a global default implicitly. Seats
    /// should pin `CHANVOY_PROFILE` (identity script) or pass `--profile` instead.
    #[arg(long, conflicts_with = "no_activate")]
    activate: bool,
    /// Deprecated no-op (now the default): auto-setup does not touch the `active_profile`
    /// marker unless `--activate` is passed. Accepted for script compatibility.
    #[arg(long, hide = true)]
    #[allow(dead_code)]
    no_activate: bool,
    /// PER-035: register an identity-reduction policy on this profile.
    /// The value is the bare family profile name to reduce to. After
    /// bootstrap, channel-targeted writes whose resolved channel lives
    /// outside this profile's team post under the family identity
    /// instead — no per-call `--profile` discipline needed. The scope
    /// marker is the profile's own `team_name` (set from the sourced
    /// identity); there is no separate `--reduce-outside-team` flag.
    /// Omitting the flag on a refresh preserves any existing policy;
    /// passing a new value updates it (surfaced as a refresh).
    #[arg(long, value_name = "FAMILY_PROFILE")]
    reduce_profile: Option<String>,
}

#[derive(Debug, Subcommand)]
enum DaemonCommand {
    /// Start a durable background daemon for an existing profile and return.
    ///
    /// The daemon is detached into its own session, so it survives the shell
    /// or agent tool invocation that started it and serves later, independent
    /// invocations. Identity and team access are validated in this process
    /// before the daemon is spawned. Requires an explicit profile
    /// (`--profile`, `CHANVOY_PROFILE`, or a sourced agent identity); never
    /// creates or modifies a profile.
    Start,
    /// Run the daemon in the foreground, attached to this terminal.
    ///
    /// Diagnostic mode: logs go to your terminal and `Ctrl-C` stops it. It is
    /// not a background start — the difference from `daemon start` is
    /// lifetime and detachment, not just where stdio points.
    Serve(ManagedServeArgs),
    /// Stop the daemon for a profile. Requires an explicit profile.
    Stop,
    /// Quarantine a listenerless legacy socket with no PID or managed record.
    /// Requires a literal --profile. Never signals a process or starts a daemon.
    RecoverOrphan,
    /// Restart the daemon for a profile.
    ///
    /// Retires any running owned daemon for the profile, confirms whole-process
    /// exit and socket cleanup, and starts a replacement daemon. When the
    /// current runtime epoch is already retiring, completes that retirement
    /// without starting a successor (`cycled = false`). Requires an explicit
    /// profile (`--profile`, `CHANVOY_PROFILE`, or a sourced agent identity).
    Restart,
    /// Report daemon health, including a live Mattermost identity probe.
    Status,
    /// Exit 0 if the current credential matches the live daemon's bot identity.
    ///
    /// This does not prove native process inspection or stop/restart permission.
    ///
    /// Loads the profile token, runs whoami and compares the result to the
    /// live daemon's verified bot identity. The installer uses this as an
    /// identity filter; a selected daemon must still pass independent process
    /// ownership and termination checks before replacement.
    /// Requires an explicit profile (`--profile` / `CHANVOY_PROFILE` / identity).
    Ownable,
}

#[derive(Debug, Args)]
struct ManagedServeArgs {
    #[arg(long, hide = true, requires_all = ["runtime_instance", "runtime_config_root"])]
    runtime_namespace: Option<String>,
    #[arg(long, hide = true, requires_all = ["runtime_namespace", "runtime_config_root"])]
    runtime_instance: Option<String>,
    #[arg(long, hide = true, requires_all = ["runtime_namespace", "runtime_instance"])]
    runtime_config_root: Option<String>,
}

#[derive(Debug, Subcommand)]
enum ProfileCommand {
    /// Check a profile file or all configured directories without contacting the server.
    Validate {
        #[arg(required_unless_present = "all", conflicts_with = "all")]
        path: Option<PathBuf>,
        #[arg(long)]
        all: bool,
    },
    List,
    Active,
    Create(ProfileCreateArgs),
    CreateFromEnv(ProfileCreateFromEnvArgs),
    /// PER-035 diagnostic: report a profile's identity + reduction
    /// policy. Read-only; operates on profile storage directly (no
    /// daemon, no resolver) so it works for a freshly-provisioned
    /// stream profile before its daemon is up.
    Show(ProfileShowArgs),
}

#[derive(Debug, Args)]
struct ProfileShowArgs {
    /// Profile name to inspect (e.g. `dataeng-galaxy-s2`).
    name: String,
}

#[derive(Debug, Subcommand)]
enum DmCommand {
    Send(DmSendArgs),
    Read(DmReadArgs),
    #[command(external_subcommand)]
    Raw(Vec<String>),
}

#[derive(Debug, Subcommand)]
enum ChannelCommand {
    Create(ChannelCreateArgs),
    Archive(ChannelNameArgs),
    Restore(ChannelNameArgs),
    AddMember(ChannelAddMemberArgs),
}

#[derive(Debug, Args)]
struct ReadArgs {
    channel: String,
    /// Time window for the read. Accepts s/m/h/d suffixes; bare
    /// integer = minutes (today's semantics). Mutually exclusive
    /// with --after / --since-last-mine / --since-bootstrap.
    #[arg(
        long,
        conflicts_with_all = ["after", "since_last_mine", "since_bootstrap"],
        long_help = "Time window for the read. Bare integer = minutes (today's default). Accepted suffixes: s/m/h/d (e.g., 30s, 5m, 4h, 2d). Rejected: uppercase 'M', 'mo' (months/minutes ambiguity). Mutually exclusive with --after / --since-last-mine / --since-bootstrap.",
    )]
    since: Option<String>,
    #[arg(long, conflicts_with_all = ["since", "since_last_mine", "since_bootstrap"])]
    after: Option<String>,
    #[arg(long, conflicts_with_all = ["since", "after", "since_bootstrap"])]
    since_last_mine: bool,
    /// Bounded most-recent-N posts (default N=50; override with
    /// --limit). Use this to bootstrap into a long channel without
    /// scanning history.
    #[arg(
        long,
        conflicts_with_all = ["since", "after", "since_last_mine"],
        long_help = "Bounded most-recent-N posts (default 50; override with --limit). Use this to bootstrap into a long channel without scanning history. Replaces the --since 999999 hack."
    )]
    since_bootstrap: bool,
    /// Hard cap on the result set. Composes with any read-mode flag
    /// — `--limit` truncates the existing read-mode result; it does
    /// NOT add full-window pagination semantics. Bare `--limit N`
    /// (no read-mode flag) is rejected — use
    /// `--since-bootstrap --limit N` for "give me the latest N".
    #[arg(long)]
    limit: Option<u32>,
    /// Advance the attention cursor to the latest post **returned**
    /// by this read (mode-independent rule). No-op when zero posts
    /// are returned.
    #[arg(long)]
    advance: bool,
    /// Explicit team override for cross-team channel resolution
    /// (per-invocation only). Equivalent to the `<team>/<channel>`
    /// positional syntax. When unset, the cross-team resolver tries
    /// the profile's primary team first, then falls back across
    /// other teams the bot is a member of.
    #[arg(long)]
    team: Option<String>,
}

#[derive(Debug, Args)]
struct ReadWindowArgs {
    /// Time window for notifications. Accepts s/m/h/d suffixes;
    /// bare integer = minutes (today's semantics).
    ///
    /// Resolution note: minute-rounded — sub-minute suffixes (e.g.
    /// `30s`) round up to the next whole minute because the underlying
    /// MM notifications surface is minute-keyed. For second-precise
    /// time windows, use `chanvoy read --since` (millisecond precision
    /// against MM `posts?since=`).
    ///
    /// `--unread` interaction: this value is still parsed and
    /// validated (a malformed suffix on either path still rejects
    /// loudly), but the parsed window is not used for `--unread`
    /// counts — those count since the stored anchor cursor instead.
    #[arg(
        long,
        default_value = "1440",
        long_help = "Time window for notifications. Bare integer = minutes (today's default; default 1440 = 24h). Accepted suffixes: s/m/h/d. Rejected: uppercase 'M', 'mo'. Resolution: minute-rounded (sub-minute suffixes round up to the next whole minute; the underlying MM notifications surface is minute-keyed). --unread interaction: the value is still parsed/validated (malformed suffix rejects loudly on either path), but the parsed window is not used for --unread counts (those count since the stored anchor cursor)."
    )]
    since: String,
    /// Filter to unread mentions only. The parsed `--since` value is
    /// unused on this branch — unread counts run from the stored
    /// anchor cursor, not from a time window. (`--since` is still
    /// parsed/validated for shape, so malformed suffixes reject.)
    #[arg(long)]
    unread: bool,
}

#[derive(Debug, Args)]
struct PinnedArgs {
    channel: String,
    /// Explicit team override for cross-team channel resolution.
    #[arg(long)]
    team: Option<String>,
}

#[derive(Debug, Args)]
struct AckArgs {
    channel: String,
    /// Explicit team override for cross-team channel resolution.
    #[arg(long)]
    team: Option<String>,
}

#[derive(Debug, Args)]
struct CheckArgs {
    channel: String,
    #[arg(long)]
    after: Option<String>,
    /// Explicit team override for cross-team channel resolution.
    #[arg(long)]
    team: Option<String>,
}

#[derive(Debug, Args)]
struct WaitArgs {
    /// Single-channel wait. Mutually exclusive with repeated `--channel`.
    #[arg(required_unless_present_any = ["channels", "dm", "inbox"])]
    channel: Option<String>,
    /// Fan-in arm. Repeat 2–8 times with explicit `team/channel` selectors.
    #[arg(long = "channel", value_name = "TEAM/CHANNEL", action = clap::ArgAction::Append)]
    channels: Vec<String>,
    /// wait for a DM from this user; do not pass a channel id.
    #[arg(long, value_name = "USERNAME", help = WAIT_DM_HELP)]
    dm: Option<String>,
    /// wait for any DM to this bot; do not pass a channel id.
    #[arg(long, help = WAIT_INBOX_HELP)]
    inbox: bool,
    /// Per-arm exclusive baseline: `team/channel=post-id`. Repeatable. Fan-in only.
    #[arg(
        long = "after-channel",
        value_name = "TEAM/CHANNEL=POST_ID",
        action = clap::ArgAction::Append
    )]
    after_channels: Vec<String>,
    /// Deadman timeout (default 10m). Match exit 0; clean deadman 1; hard 2. Self-posts never wake.
    #[arg(
        long,
        default_value = "10",
        long_help = "Deadman timeout for the wait. Bare integer = minutes (default 10 = 10m). Accepted suffixes: s/m/h/d (e.g., 30s, 5m, 4h, 2d). Rejected: uppercase 'M', 'mo'.\n\nOutcomes: match exits 0 with one message payload; clean deadman exits 1 with timeout:true; hard/config/provider/ownership failures exit 2 (never timeout:true).\n\nThis profile daemon allows one active wait per canonical channel. A second wait without --replace-wait <id> is a hard conflict. --replace-wait is compare-and-replace only (no --force). This is not a host-wide or cross-seat lock.\n\nFilters are case-sensitive by default; use --pattern '(?i)…' when case should not matter. Body-only matching; --contains and --pattern AND when both set. Empty filter values are refused. Each filter source is limited to 256 UTF-8 bytes; compiled regex size is limited to 64 KiB. --after is exclusive (only posts strictly after that id). Without --after, baseline is tip-at-arm (miss model A/B expected — prefer read then wait --after).\n\nHeld follow is a stream, not a harness doorbell. --follow is single-channel and requires exactly one sink: --out PATH or --follow-stdout. --follow-stdout is JSONL-only (no human preamble on stdout). On a shared host pass --profile. After a terminal record, resume from the last live tip. It emits self-identifying JSONL while retaining the same waitprims bind: armed first, backlog/live records (one message each unless --coalesce is set), then an optional terminal record. --coalesce is default off; recommended 5s, hard max 10s / 32 messages. See docs/guides/wait-follow.md. Deadman exits 1; replacement or failed exits 2; Ctrl-C writes canceled and exits 130. Sink failure is a hard exit and releases the waiter.\n\nFan-in: repeat --channel team/channel (2–8 arms). Use --after-channel team/channel=post-id per arm; --after, --team, and --replace-wait are refused in fan-in. First match wins under one shared deadline. A daemon that does not implement multi-channel wait is a hard failure — cycle it after install.\n\nThe bot's own posts never wake the wait (self-post ignore) — peer posts required for match dogfood."
    )]
    timeout: String,
    /// Literal body substring (case-sensitive). Self-posts never match.
    #[arg(long, value_name = "TEXT")]
    contains: Option<String>,
    /// Rust regex over message body. Invalid/oversize patterns refuse before wait.
    #[arg(long, value_name = "REGEX")]
    pattern: Option<String>,
    /// only wake when this bot is mentioned. ANDs with --contains / --pattern.
    #[arg(
        long,
        help = "only wake when this bot is mentioned.",
        long_help = "Only wake when this bot is mentioned. Not any @, not a username substring (@bot-suffix is a non-match). Logical AND with --contains and --pattern when those are set. Non-matching posts are not tips. --follow --mention live JSONL is mention-only. See docs/guides/wait-follow.md."
    )]
    mention: bool,
    /// Exclusive baseline post id: only posts after this id can wake the wait.
    #[arg(long, value_name = "POST_ID")]
    after: Option<String>,
    /// Explicit team override for cross-team channel resolution.
    #[arg(long)]
    team: Option<String>,
    /// Replace the active wait on this profile daemon + channel only if the id still matches.
    #[arg(
        long = "replace-wait",
        value_name = "WAIT_ID",
        long_help = "Compare-and-replace the active wait on this profile daemon for the same canonical channel. Supply the opaque wait id from a wait_already_active conflict. There is no --force. This is not a host-wide or cross-seat lock."
    )]
    replace_wait: Option<String>,
    /// Keep one single-channel wait armed as a held stream (not a harness doorbell).
    #[arg(
        long,
        long_help = "Held follow is a stream, not a harness doorbell. It keeps one single-channel wait armed and emits self-identifying JSONL records: armed first, then backlog/live records, then an optional terminal record. Without --coalesce, each backlog/live record has one message. Optional --coalesce is default off (recommended 5s, hard max 10s / 32 messages). Requires exactly one sink. After a terminal record, resume from the last live tip. On a shared host pass --profile so seats do not replace each other."
    )]
    follow: bool,
    /// Append held-wait JSONL to a secure caller-named file.
    #[arg(
        long,
        value_name = "PATH",
        requires = "follow",
        conflicts_with = "follow_stdout"
    )]
    out: Option<PathBuf>,
    /// Emit held-wait JSONL only on stdout (human breadcrumb stays on stderr).
    #[arg(
        long,
        requires = "follow",
        conflicts_with = "out",
        long_help = "Emit held-wait JSONL only on stdout. No human preamble on stdout. The static following-new-messages breadcrumb stays on stderr and never includes a post body. Requires --follow. Conflicts with --out (exactly one sink)."
    )]
    follow_stdout: bool,
    /// Optional coalescing window for --follow. Default off. Recommended 5s; hard max 10s.
    #[arg(
        long,
        value_name = "DURATION",
        requires = "follow",
        long_help = "Optional coalescing window for --follow. Default off: omit this flag to keep one-message v1 records. Bare integer = seconds (5 and 5s are five seconds). Recommended 5s; hard maximum 10s / 32 messages. See docs/guides/wait-follow.md."
    )]
    coalesce: Option<String>,
}

#[derive(Debug, Args)]
struct PostArgs {
    channel: String,
    /// Message body. Optional: omit it and use `--message-file <path>`,
    /// or pass `-` to read the body from stdin. Exactly one source must
    /// be supplied (positional / `--message-file` / `-`).
    message: Option<String>,
    /// PER-036: read the message body from this file instead of the
    /// positional argument. Mutually exclusive with a positional
    /// message and with `-` (stdin). Body is posted verbatim
    /// (trailing newline preserved).
    #[arg(long, value_name = "PATH")]
    message_file: Option<PathBuf>,
    /// When set, the post is created as a thread reply under the
    /// named parent post (Mattermost `root_id` / Slack `thread_ts`
    /// semantic). Channel resolution unchanged from the top-level
    /// post case. Validation: refuse with a clear diagnostic if the
    /// parent doesn't exist on the resolved channel.
    #[arg(long)]
    reply_to: Option<String>,
    /// Explicit team override for cross-team channel resolution.
    #[arg(long)]
    team: Option<String>,
}

#[derive(Debug, Args)]
struct SearchArgs {
    /// Channel positional + required (cross-channel search not yet
    /// supported). Accepts `<team>/<channel>` syntax for cross-team
    /// resolution.
    channel: String,
    /// Search query — passed through to Mattermost's search endpoint
    /// as the `terms` field after chanvoy composes its owned scopes
    /// (`in:<resolved-channel>` always; `from:<author>` and
    /// `after:<date>` if `--from` / `--since` are set). Inline
    /// operators that conflict with chanvoy-owned scopes refuse
    /// with a clear diagnostic; non-conflicting operators pass
    /// through verbatim.
    query: String,
    /// Cap result count (default 20).
    #[arg(long, default_value_t = 20)]
    limit: u32,
    /// Narrow to a specific author (folded into the Mattermost
    /// `terms` field as `from:<author>`). Conflicts with an inline
    /// `from:` in the query — refuses with a diagnostic.
    #[arg(long)]
    from: Option<String>,
    /// Time-window suffix (s/m/h/d). Folded into the Mattermost
    /// `terms` field as `after:<computed-date>` (date granularity is
    /// the Mattermost-native surface). Conflicts with an inline
    /// `before:` / `after:` in the query.
    #[arg(long)]
    since: Option<String>,
    /// Explicit team override for cross-team channel resolution.
    #[arg(long)]
    team: Option<String>,
}

#[derive(Debug, Args)]
struct ReactArgs {
    /// Channel context (positional, required for multi-provider
    /// portability). Accepts `<team>/<channel>` syntax for cross-team
    /// resolution.
    channel: String,
    /// Post ID to react/unreact on. Format matches `chanvoy post`'s
    /// returned ID and `chanvoy read --json`'s `id` field.
    post_id: String,
    /// Emoji name. Bare names (`+1`, `eyes`) preferred; colon-wrapped
    /// MM-UI form (`:+1:`) is accepted with the colons stripped before
    /// the API call.
    emoji: String,
    /// Explicit team override for cross-team channel resolution.
    #[arg(long)]
    team: Option<String>,
}

#[derive(Debug, Args)]
struct PinArgs {
    /// Channel context (positional, required). Accepts
    /// `<team>/<channel>` syntax for cross-team resolution; uses the
    /// γ hybrid resolver (same shape as `pinned` / `react`).
    channel: String,
    /// Post ID to pin / unpin. Format matches `chanvoy post`'s
    /// returned ID and `chanvoy read --json`'s `id` field.
    post_id: String,
    /// Explicit team override for cross-team channel resolution.
    #[arg(long)]
    team: Option<String>,
}

#[derive(Debug, Args)]
struct ShowArgs {
    /// Channel context (positional, required). Accepts
    /// `<team>/<channel>` syntax for cross-team resolution.
    channel: String,
    /// Post ID to fetch. Format matches `chanvoy post`'s returned ID
    /// and the `id=` crumb on `chanvoy read`'s output.
    post_id: String,
    /// Explicit team override for cross-team channel resolution.
    #[arg(long)]
    team: Option<String>,
}

#[derive(Debug, Args)]
struct ThreadArgs {
    /// Channel context (positional, required). Accepts
    /// `<team>/<channel>` syntax for cross-team resolution.
    channel: String,
    /// Any post ID in the thread — the root or a reply. The thread is
    /// the same either way.
    post_id: String,
    /// Return only the most recent message in the thread. The output
    /// is still a list; `--json` still emits an array.
    #[arg(long)]
    latest: bool,
    /// Explicit team override for cross-team channel resolution.
    #[arg(long)]
    team: Option<String>,
}

#[derive(Debug, Args)]
struct DmSendArgs {
    username: String,
    /// Message body. Optional: omit and use `--message-file <path>`, or
    /// pass `-` to read from stdin. Exactly one source must be supplied.
    message: Option<String>,
    /// PER-036: read the message body from this file. Mutually
    /// exclusive with a positional message and `-` (stdin).
    #[arg(long, value_name = "PATH")]
    message_file: Option<PathBuf>,
}

#[derive(Debug, Args)]
struct DmReadArgs {
    username: String,
    #[arg(long, default_value_t = 60)]
    since: u64,
}

#[derive(Debug, Args)]
struct NotifyArgs {
    bot_username: String,
    /// Message body. Optional: omit and use `--message-file <path>`, or
    /// pass `-` to read from stdin. Exactly one source must be supplied.
    message: Option<String>,
    /// PER-036: read the message body from this file. Mutually
    /// exclusive with a positional message and `-` (stdin).
    #[arg(long, value_name = "PATH")]
    message_file: Option<PathBuf>,
}

#[derive(Debug, Args)]
struct ChannelCreateArgs {
    name: String,
    display_name: String,
    purpose: Option<String>,
    /// Explicit team override. When unset, the channel lands on the
    /// profile's primary team (legacy default). When set, the
    /// channel is created on the named alternate team (which must
    /// be a team the bot is a member of). Cross-team channel
    /// creation parallels the cross-team channel resolver used for
    /// reads and writes.
    #[arg(long)]
    team: Option<String>,
}

#[derive(Debug, Args)]
struct ChannelNameArgs {
    name: String,
}

#[derive(Debug, Args)]
struct ChannelAddMemberArgs {
    channel: String,
    username: String,
}

#[derive(Debug, Args)]
struct ProfileCreateArgs {
    name: String,
    role: String,
    scope: String,
    bot_username: String,
    server_url: String,
    #[arg(long = "env-name")]
    env_name: String,
    /// Team name (e.g., `org-lanytehq`). Defaults to `org-${scope}`
    /// derived from the positional `<scope>` argument; pass
    /// explicitly only when the team name does not follow the
    /// convention.
    #[arg(long)]
    team_name: Option<String>,
    #[arg(long)]
    env_file: Option<PathBuf>,
    #[arg(long, value_enum, default_value_t = CliCredentialMode::EnvName)]
    credential_mode: CliCredentialMode,
    #[arg(long, value_enum, default_value_t = CliCapabilityClass::Standard)]
    capability_class: CliCapabilityClass,
    #[arg(long)]
    activate: bool,
}

#[derive(Debug, Args)]
struct ProfileCreateFromEnvArgs {
    #[arg(long)]
    name: Option<String>,
    #[arg(long)]
    team_name: Option<String>,
    #[arg(long = "env-name", default_value = "LANYTE_MM_TOKEN")]
    env_name: String,
    #[arg(long)]
    env_file: Option<PathBuf>,
    #[arg(long, value_enum, default_value_t = CliCredentialMode::EnvName)]
    credential_mode: CliCredentialMode,
    #[arg(long, value_enum, default_value_t = CliCapabilityClass::Standard)]
    capability_class: CliCapabilityClass,
    #[arg(long)]
    activate: bool,
}

#[derive(Debug, Clone, ValueEnum)]
enum CliCredentialMode {
    EnvName,
    EnvFile,
    SeclusorRun,
}

#[derive(Debug, Clone, ValueEnum)]
enum CliCapabilityClass {
    Standard,
    Elevated,
}

pub async fn run() -> Result<(), CliError> {
    init_tracing();
    let cli = Cli::parse();
    execute(cli).await
}

fn init_tracing() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_writer(std::io::stderr)
        .without_time()
        .try_init();
}

/// Best-effort profile name for dual-identity daemon probe (PER-038A).
/// Explicit `--profile` wins; otherwise the active_profile marker if present.
fn version_probe_profile(explicit: Option<&str>) -> Option<String> {
    if let Some(name) = explicit {
        let trimmed = name.trim();
        if !trimmed.is_empty() {
            return Some(trimmed.to_string());
        }
    }
    load_active_profile().ok().flatten()
}

/// Whether this process environment may restart the live daemon for `profile`.
///
/// PER-038A FIX-2: ownable iff (1) profile token + start preflight whoami
/// succeeds and matches the persisted bot expectation, and (2) the live
/// daemon's reported `mattermost_username` equals that whoami. Never compares
/// `LANYTE_MM_BOT_USERNAME` to TOML — those strings follow divergent seat
/// naming conventions on shared hosts.
#[derive(Debug, Clone, serde::Serialize)]
struct RestartOwnership {
    ownable: bool,
    profile: String,
    cli_username: Option<String>,
    daemon_username: Option<String>,
    reason: String,
}

/// Evidence from the parent identity endpoint, distinct from daemon evidence
/// and team-access errors. No printable ownership reason is classification input.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ParentIdentityEvidence {
    VerifiedExpected,
    RejectedCredential(u16),
    WrongUsername,
    Unknown,
}

impl ParentIdentityEvidence {
    fn from_preflight_error(error: &CliError) -> Self {
        match error {
            CliError::IdentityRejected { status } => Self::RejectedCredential(*status),
            CliError::ParentIdentityMismatch
            | CliError::Core(chanvoy_core::CoreError::ProfileIdentityMismatch { .. }) => {
                Self::WrongUsername
            }
            _ => Self::Unknown,
        }
    }
}

#[derive(Default)]
struct ParentIdentityAssessment {
    refusal: Option<ParentIdentityEvidence>,
}

impl ParentIdentityAssessment {
    fn absorb(&mut self, evidence: ParentIdentityEvidence) {
        match evidence {
            ParentIdentityEvidence::VerifiedExpected => self.refusal = None,
            ParentIdentityEvidence::RejectedCredential(_)
            | ParentIdentityEvidence::WrongUsername => {
                self.refusal = Some(evidence);
            }
            ParentIdentityEvidence::Unknown => {}
        }
    }
}

/// Operator-facing summary of an identity-preflight failure.
///
/// `CoreError::Api` carries the provider's response body verbatim. For a
/// profile this environment cannot speak for, that body is a full server
/// error payload — internal error ids, a `detailed_error` string, and a
/// per-request correlation id. None of it tells an operator what to do, and
/// splicing it into the one-line `Generation: not scored (…)` reason buries
/// the single fact that matters: this environment does not hold that
/// profile's identity. Classify the failure and keep the body off the line.
///
/// Detail is not lost — it is one command away, under the seat that owns
/// the profile: `chanvoy --profile <name> whoami`.
fn preflight_failure_summary(err: &CliError) -> String {
    match err {
        CliError::IdentityRejected { status } => {
            format!("server rejected this environment's credential (HTTP {status})")
        }
        // `CoreError::Api` is every non-success response, not only a refusal
        // of this credential. Reading them all as "your credential was
        // rejected" would send an operator to re-source an identity that is
        // fine while the provider is down or throttling, so the wording is
        // status-aware: only the statuses that actually speak about the
        // caller's identity say so.
        CliError::Core(chanvoy_core::CoreError::Api { status, .. }) => {
            let code = status.as_u16();
            match code {
                401 | 403 => {
                    format!("server rejected this environment's credential (HTTP {code})")
                }
                429 => format!("server throttled the identity check (HTTP {code})"),
                _ => format!("identity check failed at the server (HTTP {code})"),
            }
        }
        CliError::Core(chanvoy_core::CoreError::Http(_)) => {
            "could not reach the server for the identity check".to_string()
        }
        CliError::Core(chanvoy_core::CoreError::MissingCredential(source)) => {
            format!("no credential available from {source} in this environment")
        }
        CliError::Core(chanvoy_core::CoreError::ProfileIdentityMismatch { expected, actual }) => {
            format!("token authenticates as {actual}, profile expects {expected}")
        }
        _ => "identity check failed in this environment".to_string(),
    }
}

/// Whether a generation verdict may be scored, and what it is.
///
/// PER-038A FIX-1 gate, kept pure so it can be exercised without a live
/// daemon or a token: a verdict is scored **only** when this environment
/// owns the probed daemon. Matching pins on a daemon we do not own are not
/// evidence of anything — the daemon can be cycled out from under us by the
/// seat that does own it — so the verdict is withheld rather than reported.
fn score_generation(
    ownership: Option<&RestartOwnership>,
    cli: &chanvoy_core::HostBuildInfo,
    daemon: Option<&chanvoy_core::HostBuildInfo>,
) -> (bool, Option<bool>) {
    let scored = ownership.is_some_and(|o| o.ownable);
    let verdict = if scored {
        host_generation_match(cli, daemon)
    } else {
        None
    };
    (scored, verdict)
}

async fn probe_restart_ownership(profile_name: &str) -> RestartOwnership {
    let profile = match load_profile(profile_name) {
        Ok(profile) => profile,
        Err(error) => {
            return RestartOwnership {
                ownable: false,
                profile: profile_name.into(),
                cli_username: None,
                daemon_username: None,
                reason: format!("profile load failed: {error}"),
            }
        }
    };
    probe_restart_ownership_with_status(&profile, daemon_assessment::deadline())
        .await
        .0
}

fn ownership_from_status(
    profile: &Profile,
    identity: &Identity,
    status: &DaemonStatus,
) -> RestartOwnership {
    let ownable = daemon_assessment::verified_expected_identity(status, &identity.username);
    RestartOwnership {
        ownable,
        profile: profile.name.clone(),
        cli_username: Some(identity.username.clone()),
        daemon_username: daemon_assessment::observed_username(status).map(str::to_owned),
        reason: if ownable {
            "cli whoami matches a verified daemon identity"
        } else {
            "daemon identity is refused or unverified; configured fallback cannot prove ownership"
        }
        .into(),
    }
}

/// Return the actual daemon evidence as well as the ownership verdict, so a
/// diagnostic cannot discard a refusal discovered by its generation probe.
async fn probe_restart_ownership_with_status(
    profile: &Profile,
    deadline: tokio::time::Instant,
) -> (
    RestartOwnership,
    Option<DaemonStatus>,
    ParentIdentityEvidence,
) {
    let identity =
        match within_health_budget(deadline, validate_persisted_profile_identity(profile)).await {
            Ok(identity) => identity,
            Err(error) => {
                return (
                    RestartOwnership {
                        ownable: false,
                        profile: profile.name.clone(),
                        cli_username: None,
                        daemon_username: None,
                        reason: format!(
                            "start preflight failed: {}",
                            preflight_failure_summary(&error)
                        ),
                    },
                    None,
                    ParentIdentityEvidence::from_preflight_error(&error),
                )
            }
        };
    if deadline.saturating_duration_since(tokio::time::Instant::now())
        >= daemon_assessment::REMOTE_BUDGET
    {
        if let Ok(Ok(status)) =
            tokio::time::timeout(daemon_assessment::REMOTE_BUDGET, status(&profile.name)).await
        {
            return (
                ownership_from_status(profile, &identity, &status),
                Some(status),
                ParentIdentityEvidence::VerifiedExpected,
            );
        }
    }
    (
        RestartOwnership {
            ownable: false,
            profile: profile.name.clone(),
            cli_username: Some(identity.username),
            daemon_username: None,
            reason: "daemon identity probe unavailable within the remaining budget".into(),
        },
        None,
        ParentIdentityEvidence::VerifiedExpected,
    )
}

async fn handle_version(
    json: bool,
    profile_flag: Option<&str>,
    args: VersionArgs,
) -> Result<(), CliError> {
    let cli_info = resolve_host_build_info();
    if !args.extended {
        if json {
            let value = serde_json::json!({
                "name": "chanvoy",
                "version": cli_info.version,
            });
            println!(
                "{}",
                profile_diagnostics::pretty(&value)
                    .map_err(|e| CliError::Bootstrap(e.to_string()))?
            );
        } else {
            println!("{}", format_host_basic(&cli_info));
        }
        return Ok(());
    }

    // PER-038A: best-effort daemon pin. Never fail version on daemon down —
    // the CLI pin alone is still useful; absence is reported honestly.
    let probe_profile = version_probe_profile(profile_flag)
        .filter(|n| chanvoy_core::validate_profile_name(n).is_ok());
    let (daemon_info, daemon_profile, daemon_error, daemon_username) =
        match probe_profile.as_deref() {
            Some(profile) => match status(profile).await {
                Ok(st) => (
                    st.binary,
                    Some(st.profile_name),
                    None,
                    Some(st.mattermost_username),
                ),
                Err(e) => (None, Some(profile.to_string()), Some(e.to_string()), None),
            },
            None => (None, None, None, None),
        };

    // FIX-1: only score generation when this environment owns the probed
    // daemon. A bare `active_profile` pointing at another seat must never
    // print a confident Generation: match that conceals a stale local daemon.
    let ownership = match daemon_profile.as_deref() {
        Some(p) => Some(probe_restart_ownership(p).await),
        None => None,
    };
    let (generation_scored, gen_match) =
        score_generation(ownership.as_ref(), &cli_info, daemon_info.as_ref());

    if json {
        // Top-level fields remain the CLI pin (back-compat for scripts that
        // already pin on `commit` / `commit_short`). Additive keys carry
        // dual identity.
        let mut value =
            serde_json::to_value(&cli_info).map_err(|e| CliError::Bootstrap(e.to_string()))?;
        if let Some(obj) = value.as_object_mut() {
            obj.insert(
                "cli".into(),
                serde_json::to_value(&cli_info).map_err(|e| CliError::Bootstrap(e.to_string()))?,
            );
            obj.insert(
                "daemon".into(),
                serde_json::to_value(&daemon_info)
                    .map_err(|e| CliError::Bootstrap(e.to_string()))?,
            );
            obj.insert(
                "daemon_profile".into(),
                serde_json::to_value(&daemon_profile)
                    .map_err(|e| CliError::Bootstrap(e.to_string()))?,
            );
            obj.insert(
                "daemon_username".into(),
                serde_json::to_value(&daemon_username)
                    .map_err(|e| CliError::Bootstrap(e.to_string()))?,
            );
            obj.insert(
                "generation_scored".into(),
                serde_json::Value::Bool(generation_scored),
            );
            obj.insert(
                "generation_match".into(),
                serde_json::to_value(gen_match).map_err(|e| CliError::Bootstrap(e.to_string()))?,
            );
            if let Some(own) = &ownership {
                obj.insert(
                    "ownership".into(),
                    serde_json::to_value(own).map_err(|e| CliError::Bootstrap(e.to_string()))?,
                );
            }
            if let Some(err) = daemon_error {
                obj.insert("daemon_probe_error".into(), serde_json::Value::String(err));
            }
        }
        println!(
            "{}",
            profile_diagnostics::pretty(&value).map_err(|e| CliError::Bootstrap(e.to_string()))?
        );
        return Ok(());
    }

    // Human extended: CLI block first, then daemon pin / match verdict.
    println!("{}", format_host_extended(&cli_info));
    match (daemon_info.as_ref(), daemon_profile.as_deref()) {
        (Some(d), Some(profile)) => {
            println!("Daemon profile: {profile}");
            if let Some(user) = daemon_username.as_deref() {
                println!("Daemon identity: {user}");
            }
            println!("Daemon commit: {}", d.commit_short);
            if d.commit != "unknown" && d.commit != cli_info.commit_short && d.commit.len() >= 7 {
                // full pin when short alone is ambiguous vs CLI short
                if d.commit != cli_info.commit {
                    println!("Daemon commit (full): {}", d.commit);
                }
            }
            if let Some(dirty) = d.dirty {
                println!("Daemon dirty: {dirty}");
            }
            if generation_scored {
                match gen_match {
                    Some(true) => println!("Generation: match (CLI and daemon same pin)"),
                    Some(false) => {
                        println!("Generation: MISMATCH — CLI and daemon are different binaries");
                        println!(
                            "[!!] Cycle the daemon onto this CLI before trusting new verbs / wait:"
                        );
                        println!("     chanvoy daemon stop --profile {profile}");
                        println!("     chanvoy auto-setup");
                        println!(
                            "     # or: make install-restart-daemons  (identity-matched profiles; stop must also succeed)"
                        );
                    }
                    None => println!("Generation: unknown (incomplete pin on one side)"),
                }
            } else {
                // FIX-1 fail-closed: never a bare match/MISMATCH about a
                // daemon this environment does not own.
                let why = ownership
                    .as_ref()
                    .map(|o| o.reason.as_str())
                    .unwrap_or("ownership not determined");
                println!("Generation: not scored ({why})");
                println!(
                    "         probed profile `{profile}` has no verified bot-identity match in this environment"
                );
                println!(
                    "         target your seat: chanvoy --profile <your-profile> version --extended"
                );
            }
        }
        (None, Some(profile)) => {
            println!("Daemon profile: {profile}");
            if let Some(err) = daemon_error {
                println!("Daemon: unreachable ({err})");
            } else {
                println!("Daemon: reachable but no binary pin (pre-038A daemon or empty status)");
            }
            if generation_scored {
                println!(
                    "[!!] Cycle the daemon to report dual identity: chanvoy daemon stop --profile {profile} && chanvoy auto-setup"
                );
            } else {
                let why = ownership
                    .as_ref()
                    .map(|o| o.reason.as_str())
                    .unwrap_or("ownership not determined");
                println!("Generation: not scored ({why})");
                println!(
                    "         target your seat: chanvoy --profile <your-profile> version --extended"
                );
            }
        }
        _ => {
            println!("Daemon: not probed (pass --profile or set active_profile)");
            println!("Generation: not scored (no daemon profile resolved)");
            println!(
                "         target your seat: chanvoy --profile <your-profile> version --extended"
            );
        }
    }
    Ok(())
}

async fn execute(cli: Cli) -> Result<(), CliError> {
    // Version is local binary identity; extended mode best-effort probes a
    // daemon for PER-038A dual identity. Never requires a healthy daemon.
    if let CommandSet::Version(args) = cli.command {
        return handle_version(cli.json, cli.profile.as_deref(), args).await;
    }
    if let CommandSet::Profile(ProfileCommand::Validate { path, .. }) = &cli.command {
        return profile_diagnostics::validate(cli.json, path.as_deref());
    }
    let inventory = chanvoy_core::scan_profiles(&chanvoy_core::default_profile_dir())?;
    let warnings: Vec<_> = inventory.invalid.iter().map(|(_, w)| w.clone()).collect();
    profile_diagnostics::report(cli.json, &warnings);
    let json = cli.json;
    profile_diagnostics::WARNINGS
        .scope(warnings, async {
            let result = dispatch(cli, &inventory).await;
            if let (true, Err(CliError::Core(chanvoy_core::CoreError::InvalidProfile(item)))) =
                (json, &result)
            {
                println!(
                    "{}",
                    profile_diagnostics::pretty(
                        &serde_json::json!({"error":"invalid_profile", "message":item.to_string()})
                    )?
                );
            }
            result
        })
        .await
}

async fn dispatch(cli: Cli, inventory: &ProfileInventory) -> Result<(), CliError> {
    // auto-setup is the bootstrap / repair surface and must not depend on resolving
    // an existing persisted profile — a malformed unrelated profile would otherwise
    // block the very path meant to fix it. Dispatch before resolve_profile_name.
    // The --profile flag (cli.profile) acts as an explicit name override for
    // auto-setup; it is NOT resolved against the persisted profile set.
    if let CommandSet::AutoSetup(args) = cli.command {
        return handle_auto_setup(cli.json, cli.profile.as_deref(), args, inventory).await;
    }
    // PER-012 secrev follow-up: profile-management verbs operate on
    // profile storage directly and do not need a resolved target — and
    // running them through the resolver breaks bootstrap. A fresh
    // operator (including a new-org adopter) running
    // `chanvoy profile list` or `chanvoy profile create` with no env,
    // no daemons, and an empty config dir would otherwise hit
    // `CannotResolve` before the command surface even ran. Dispatch
    // them before the resolver, like `auto-setup`.
    if let CommandSet::Profile(command) = cli.command {
        return handle_profile(cli.json, command, inventory).await;
    }
    // Side-effecting verbs that could disrupt another operator's daemon
    // on a shared dev machine resolve via explicit sources only.
    // Read/inspect/post verbs may consult the broader fallback chain.
    //
    // CHAN-TASK-001 widens this from `daemon stop` to `daemon start`, which
    // the brief's Step 2 requires: a durable `daemon start` now validates a
    // live credential against a persisted identity and spawns a long-lived
    // process under it, so resolving the target from the `active_profile`
    // marker or "whichever single daemon happens to be running" is exactly
    // the fall-back-to-another-identity case that must not happen. Explicit
    // sources — `--profile`, `CHANVOY_PROFILE`, or an exact
    // `LANYTE_AGENT_ROLE`+`LANYTE_AGENT_SCOPE` name match — still cover every
    // identity-sourced agent session. `daemon serve` needs no widening: it is
    // only ever reached with an explicit `--profile`, either from an operator
    // debugging in the foreground or from `spawn_durable_daemon`.
    if matches!(
        &cli.command,
        CommandSet::Daemon(DaemonCommand::RecoverOrphan)
    ) && cli.profile.is_none()
    {
        return Err(CliError::Bootstrap(
            "daemon recover-orphan requires --profile <name>".into(),
        ));
    }
    let policy = match &cli.command {
        CommandSet::Daemon(
            DaemonCommand::Stop
            | DaemonCommand::RecoverOrphan
            | DaemonCommand::Start
            | DaemonCommand::Restart
            | DaemonCommand::Ownable,
        ) => chanvoy_core::FallbackPolicy::ExplicitOnly,
        _ => chanvoy_core::FallbackPolicy::AllowReadFallbacks,
    };
    let profile = match resolve_profile_name(cli.profile.as_deref(), policy, inventory) {
        // A failed selection never armed a wait. Exit 1 denotes a clean timeout.
        Err(err) if matches!(cli.command, CommandSet::Wait(_)) => {
            let CommandSet::Wait(args) = &cli.command else {
                unreachable!()
            };
            return exit_wait_hard(
                cli.json,
                args.channel.as_deref().unwrap_or_default(),
                "input",
                false,
                &err.to_string(),
            );
        }
        Err(err)
            if matches!(cli.command, CommandSet::Doctor(_)) && !inventory.invalid.is_empty() =>
        {
            if cli.json {
                println!(
                    "{}",
                    profile_diagnostics::pretty(
                        &serde_json::json!({"profiles":"FAIL","exit_code":2})
                    )?
                );
            } else {
                for (_, w) in &inventory.invalid {
                    println!("FAIL {w}");
                }
            }
            eprintln!("Error: {err}");
            process::exit(2);
        }
        other => other?,
    };
    match cli.command {
        CommandSet::Version(_) | CommandSet::AutoSetup(_) | CommandSet::Profile(_) => {
            unreachable!("dispatched above")
        }
        CommandSet::Daemon(command) => handle_daemon(&profile, cli.json, command).await,
        CommandSet::Whoami => print_identity(cli.json, &daemon_client(&profile).whoami().await?),
        CommandSet::Channels(args) => handle_channels_command(&profile, cli.json, args).await,
        CommandSet::Dms => print_value(cli.json, &daemon_client(&profile).list_dms().await?),
        CommandSet::Read(args) => {
            // PER-023 §Resolved Decisions (PR #47): bare `read --limit N`
            // (no read-mode flag) is rejected with diagnostic suggesting
            // `--since-bootstrap --limit N`. Loud failure on
            // ambiguous-intent input; reject-then-relax preserves
            // optionality for a future shorthand.
            if args.limit.is_some()
                && args.since.is_none()
                && args.after.is_none()
                && !args.since_last_mine
                && !args.since_bootstrap
            {
                return Err(CliError::Bootstrap(
                    "`--limit` requires an explicit read-mode flag — use \
                     `--since-bootstrap --limit N` for 'give me the latest N posts', \
                     or `--since <window> --limit N` to cap a time-window read. \
                     Bare `read --limit N` is rejected."
                        .to_string(),
                ));
            }
            let since_secs = match args.since.as_deref() {
                Some(raw) => Some(
                    parse_time_window(raw, TimeWindowDefaultUnit::Minutes)
                        .map_err(CliError::Bootstrap)?,
                ),
                None => None,
            };
            print_value(
                cli.json,
                &daemon_client(&profile)
                    .read_channel(
                        &args.channel,
                        since_secs,
                        args.after.clone(),
                        args.since_last_mine,
                        args.since_bootstrap,
                        args.limit,
                        args.advance,
                        args.team.clone(),
                    )
                    .await?,
            )
        }
        CommandSet::Check(args) => match daemon_client(&profile)
            .check_channel(&args.channel, args.after.clone(), args.team.clone())
            .await?
        {
            result if result.has_new_messages => print_value(cli.json, &result),
            result => {
                print_value(cli.json, &result)?;
                process::exit(1);
            }
        },
        CommandSet::Post(args) => {
            let body = resolve_message_body(args.message.as_deref(), args.message_file.as_deref())?;
            let char_count = body.chars().count();
            let receipt = daemon_client(&profile)
                .post_message(
                    &args.channel,
                    &body,
                    args.team.clone(),
                    args.reply_to.clone(),
                )
                .await
                .map_err(|err| map_post_error(err.into(), char_count))?;
            print_receipt(cli.json, "posted", &receipt)
        }
        CommandSet::Dm(DmCommand::Send(args)) => {
            let body = resolve_message_body(args.message.as_deref(), args.message_file.as_deref())?;
            let char_count = body.chars().count();
            let receipt = daemon_client(&profile)
                .direct_message(&args.username, &body)
                .await
                .map_err(|err| map_post_error(err.into(), char_count))?;
            print_dm_receipt(cli.json, &args.username, &receipt)
        }
        CommandSet::Dm(DmCommand::Read(args)) => print_value(
            cli.json,
            &daemon_client(&profile)
                .read_direct_messages(&args.username, args.since)
                .await?,
        ),
        CommandSet::Dm(DmCommand::Raw(args)) => handle_dm_raw(&profile, cli.json, args).await,
        CommandSet::Notify(args) => {
            let body = resolve_message_body(args.message.as_deref(), args.message_file.as_deref())?;
            let char_count = body.chars().count();
            let receipt = daemon_client(&profile)
                .notify(&args.bot_username, &body)
                .await
                .map_err(|err| map_post_error(err.into(), char_count))?;
            print_notify_receipt(cli.json, &args.bot_username, &receipt)
        }
        CommandSet::Notifications(args) => {
            let since_secs = parse_time_window(&args.since, TimeWindowDefaultUnit::Minutes)
                .map_err(CliError::Bootstrap)?;
            print_value(
                cli.json,
                &if args.unread {
                    serde_json::from_value::<UnreadNotifications>(
                        daemon_client(&profile)
                            .notifications(since_secs, true)
                            .await?,
                    )?
                } else {
                    return print_value(
                        cli.json,
                        &serde_json::from_value::<Vec<Notification>>(
                            daemon_client(&profile)
                                .notifications(since_secs, false)
                                .await?,
                        )?,
                    );
                },
            )
        }
        CommandSet::Mcp(args) => handle_mcp(&profile, args).await,
        CommandSet::Wait(args) => handle_wait(&profile, cli.json, args).await,
        CommandSet::Pinned(args) => print_value(
            cli.json,
            &daemon_client(&profile)
                .pinned_channel(&args.channel, args.team.clone())
                .await?,
        ),
        CommandSet::Show(args) => print_value(
            cli.json,
            &daemon_client(&profile)
                .get_post(&args.channel, &args.post_id, args.team.clone())
                .await
                .map_err(|error| map_daemon_predates_verb(error, "show"))?,
        ),
        CommandSet::Thread(args) => print_value(
            cli.json,
            &daemon_client(&profile)
                .read_thread(&args.channel, &args.post_id, args.latest, args.team.clone())
                .await
                .map_err(|error| map_daemon_predates_verb(error, "thread"))?,
        ),
        CommandSet::Ack(args) => print_value(
            cli.json,
            &daemon_client(&profile)
                .ack_channel(&args.channel, args.team.clone())
                .await?,
        ),
        CommandSet::React(args) => print_value(
            cli.json,
            &daemon_client(&profile)
                .react_post(&args.channel, &args.post_id, &args.emoji, args.team.clone())
                .await?,
        ),
        CommandSet::Unreact(args) => print_value(
            cli.json,
            &daemon_client(&profile)
                .unreact_post(&args.channel, &args.post_id, &args.emoji, args.team.clone())
                .await?,
        ),
        CommandSet::Pin(args) => print_value(
            cli.json,
            &daemon_client(&profile)
                .pin_post(&args.channel, &args.post_id, args.team.clone())
                .await?,
        ),
        CommandSet::Unpin(args) => print_value(
            cli.json,
            &daemon_client(&profile)
                .unpin_post(&args.channel, &args.post_id, args.team.clone())
                .await?,
        ),
        CommandSet::Search(args) => {
            // PER-025 AC #4a: scan the query for inline operators that
            // conflict with chanvoy-owned scopes BEFORE issuing the
            // daemon RPC. Refuses with a diagnostic naming the
            // conflicting flag/arg explicitly per the broadened pin
            // from entarch's #brief-per-025 review.
            let scopes = ChanvoyScopes {
                channel_arg: true, // channel positional is always set
                from_flag: args.from.is_some(),
                since_flag: args.since.is_some(),
            };
            check_search_operator_conflicts(&args.query, &scopes).map_err(CliError::Bootstrap)?;
            // PER-023 time-window suffix parsing on `--since` (the
            // PER-025 brief soft-deps on PER-023 for this exact path).
            let since_secs = match args.since.as_deref() {
                Some(raw) => Some(
                    parse_time_window(raw, TimeWindowDefaultUnit::Minutes)
                        .map_err(CliError::Bootstrap)?,
                ),
                None => None,
            };
            print_value(
                cli.json,
                &daemon_client(&profile)
                    .search_channel(
                        &args.channel,
                        &args.query,
                        Some(args.limit),
                        args.from.clone(),
                        since_secs,
                        args.team.clone(),
                    )
                    .await?,
            )
        }
        CommandSet::Channel(ChannelCommand::Create(args)) => print_value(
            cli.json,
            &daemon_client(&profile)
                .create_channel(
                    &args.name,
                    &args.display_name,
                    args.purpose,
                    args.team.clone(),
                )
                .await?,
        ),
        CommandSet::Channel(ChannelCommand::Archive(args)) => {
            daemon_client(&profile).archive_channel(&args.name).await?;
            print_bool_action(
                cli.json,
                serde_json::json!({ "archived": true, "channel": args.name }),
                &format!("archived: #{}", args.name),
            )
        }
        CommandSet::Channel(ChannelCommand::Restore(args)) => {
            daemon_client(&profile).restore_channel(&args.name).await?;
            print_bool_action(
                cli.json,
                serde_json::json!({ "restored": true, "channel": args.name }),
                &format!("restored: #{}", args.name),
            )
        }
        CommandSet::Channel(ChannelCommand::AddMember(args)) => {
            daemon_client(&profile)
                .add_member(&args.channel, &args.username)
                .await?;
            print_bool_action(
                cli.json,
                serde_json::json!({
                    "added": true,
                    "channel": args.channel,
                    "username": args.username,
                }),
                &format!("added: @{} → #{}", args.username, args.channel),
            )
        }
        CommandSet::Attention(AttentionCommand::List) => {
            let result = daemon_client(&profile).attention_list().await?;
            print_json_or_text(cli.json, &result, &render_attention_list_text(&result))
        }
        CommandSet::Attention(AttentionCommand::Show(args)) => {
            let result = daemon_client(&profile)
                .attention_show(&args.channel, args.team.clone())
                .await?;
            print_json_or_text(cli.json, &result, &render_attention_show_text(&result))
        }
        CommandSet::Doctor(args) => handle_doctor(&profile, cli.json, args, inventory).await,
    }
}

// ----------------------------------------------------------------------
// PER-036: message-body input resolution (positional / --message-file / stdin)
// ----------------------------------------------------------------------

/// PER-036: resolve a message body from the three input shapes —
/// positional literal, `--message-file <path>`, or `-` (stdin). Shared
/// by every message-writing verb (`post`, `dm send`, legacy `dm`,
/// `notify`) so the ergonomics are identical regardless of surface.
///
/// Mutex: at most one source may be supplied; zero sources is an error
/// (no body to send). The `-` positional is the stdin sentinel.
///
/// Body is returned **verbatim** — trailing newlines and CRLF line
/// endings are preserved, because the file/stdin bytes are the
/// operator's intent (PER-036 §Open questions lean). Empty- and
/// whitespace-only file/stdin content is rejected (MM rejects empty
/// posts; surface it earlier with a clearer diagnostic). A literal
/// positional message is passed through unchanged — existing behavior,
/// no new validation, so existing scripts can't break.
fn resolve_message_body(
    positional: Option<&str>,
    message_file: Option<&Path>,
) -> Result<String, CliError> {
    let stdin_requested = positional == Some("-");
    let literal = positional.filter(|m| *m != "-");

    let source_count = [literal.is_some(), stdin_requested, message_file.is_some()]
        .into_iter()
        .filter(|present| *present)
        .count();
    if source_count > 1 {
        return Err(message_source_conflict());
    }
    if source_count == 0 {
        return Err(no_message_source());
    }

    if let Some(message) = literal {
        Ok(message.to_string())
    } else if stdin_requested {
        read_message_stdin()
    } else {
        read_message_file(message_file.expect("source_count==1 with no literal/stdin ⇒ file"))
    }
}

fn message_source_conflict() -> CliError {
    CliError::Bootstrap(
        "more than one message source supplied — pass exactly one of a positional message, \
         `--message-file <path>`, or `-` (stdin). They are mutually exclusive so message \
         content is never silently dropped."
            .to_string(),
    )
}

fn no_message_source() -> CliError {
    CliError::Bootstrap(
        "no message body supplied — pass a positional message, `--message-file <path>`, \
         or `-` to read from stdin."
            .to_string(),
    )
}

/// PER-036 (devrev PR #38 hardening): an upper bound on message-body
/// input read from a file or stdin. This is a **resource guard** against
/// OOM / endless-pipe / huge-file footguns — NOT a content-policy limit.
/// It is deliberately far above any realistic MM `Posts.MaxPostSize`
/// (default 16384 characters, server-configurable), so legitimate posts
/// always pass through to MM and only MM enforces the actual post-size
/// policy (see `map_post_error`). Inputs over this cap are refused
/// before the body is fully materialized.
const MAX_MESSAGE_BYTES: u64 = 4 * 1024 * 1024;

fn read_message_file(path: &Path) -> Result<String, CliError> {
    read_message_file_capped(path, MAX_MESSAGE_BYTES)
}

fn read_message_file_capped(path: &Path, max_bytes: u64) -> Result<String, CliError> {
    // ADR-0016 (agent-critical file input symlink policy): a
    // `--message-file` body becomes a chat post / DM / notification, so
    // the named path is part of the trust assertion — the file the
    // caller named must be the file we read. On a shared dev machine
    // (multiple agent roles, shared /tmp per AGENTS.local.md) a planted
    // symlink at the named path would redirect the read to any
    // operator-readable file and exfil it into a channel. We fail
    // CLOSED: `symlink_metadata` (which does NOT follow the final
    // component) lets us refuse a symlinked final component before any
    // read. This is the ADR-0016 reference implementation; the portable
    // baseline rejects the final-component symlink (the realistic
    // shared-temp attack). Intermediate-directory symlinks and the
    // metadata→open TOCTOU race are documented out-of-scope at this
    // floor (O_NOFOLLOW+fstat is the named Unix hardening upgrade).
    let meta = match std::fs::symlink_metadata(path) {
        Ok(meta) => meta,
        Err(err) if err.kind() == ErrorKind::NotFound => {
            return Err(CliError::Bootstrap(format!(
                "message file not found: {}",
                path.display()
            )));
        }
        Err(err) => {
            return Err(CliError::Bootstrap(format!(
                "failed to read message file {}: {err}",
                path.display()
            )));
        }
    };
    if meta.file_type().is_symlink() {
        return Err(CliError::Bootstrap(format!(
            "message file {} is a symlink; symlinks are not followed for agent-critical \
             message files (ADR-0016) — pass the real path",
            path.display()
        )));
    }
    // Refuse non-regular files (FIFO, device, socket, directory) and
    // over-cap files BEFORE reading, so a special file or a multi-GB
    // file can't block or OOM the CLI.
    if !meta.is_file() {
        return Err(CliError::Bootstrap(format!(
            "message file {} is not a regular file (FIFO, device, socket, or directory); \
             refusing to read",
            path.display()
        )));
    }
    if meta.len() > max_bytes {
        return Err(CliError::Bootstrap(format!(
            "message file {} is {} bytes, over chanvoy's {max_bytes}-byte input cap \
             (a resource guard, not Mattermost's post-size limit); split or trim the file",
            path.display(),
            meta.len()
        )));
    }
    let file = std::fs::File::open(path).map_err(|err| {
        CliError::Bootstrap(format!(
            "failed to read message file {}: {err}",
            path.display()
        ))
    })?;
    // Bounded read as belt-and-suspenders against a file that grows
    // between the stat and the read (TOCTOU).
    let body = read_capped_utf8(file, &format!("message file {}", path.display()), max_bytes)?;
    if body.trim().is_empty() {
        return Err(CliError::Bootstrap(format!(
            "message file {} is empty (or whitespace-only); nothing to post",
            path.display()
        )));
    }
    Ok(body)
}

fn read_message_stdin() -> Result<String, CliError> {
    let stdin = std::io::stdin();
    read_message_from_reader(stdin.is_terminal(), stdin.lock())
}

/// Inner, injectable stdin reader so the TTY guard, the cap, and the
/// empty/UTF-8 diagnostics are unit-testable without a real terminal
/// (PER-036 AC #9 + devrev PR #38 bounded-read hardening).
fn read_message_from_reader(is_terminal: bool, reader: impl Read) -> Result<String, CliError> {
    read_message_from_reader_capped(is_terminal, reader, MAX_MESSAGE_BYTES)
}

fn read_message_from_reader_capped(
    is_terminal: bool,
    reader: impl Read,
    max_bytes: u64,
) -> Result<String, CliError> {
    if is_terminal {
        return Err(CliError::Bootstrap(
            "`-` specified but stdin is a TTY; either pipe input \
             (e.g. `echo ... | chanvoy post <ch> -`) or supply `--message-file <path>`."
                .to_string(),
        ));
    }
    let body = read_capped_utf8(reader, "stdin", max_bytes)?;
    if body.trim().is_empty() {
        return Err(CliError::Bootstrap(
            "stdin produced no message body (empty or whitespace-only); nothing to post"
                .to_string(),
        ));
    }
    Ok(body)
}

/// Read at most `max_bytes` from `reader` and decode as UTF-8, refusing
/// input that exceeds the cap (an endless pipe or oversized stream is
/// bounded by `Take(max_bytes + 1)` so we never allocate without limit).
/// `source` labels the input in diagnostics ("stdin", "message file …").
fn read_capped_utf8(reader: impl Read, source: &str, max_bytes: u64) -> Result<String, CliError> {
    let mut bytes = Vec::new();
    reader
        .take(max_bytes + 1)
        .read_to_end(&mut bytes)
        .map_err(|err| CliError::Bootstrap(format!("failed to read {source}: {err}")))?;
    if bytes.len() as u64 > max_bytes {
        return Err(CliError::Bootstrap(format!(
            "{source} exceeds chanvoy's {max_bytes}-byte input cap \
             (a resource guard, not Mattermost's post-size limit); trim the input"
        )));
    }
    String::from_utf8(bytes).map_err(|_| {
        CliError::Bootstrap(format!(
            "{source} is not valid UTF-8 text; chanvoy posts text bodies only"
        ))
    })
}

/// PER-036 AC #8: chanvoy does not enforce a local length limit (MM's
/// `Posts.MaxPostSize` is server-configurable, default 16384, and the
/// CLI has no reliable source-of-truth for the actual value). When MM
/// rejects an over-length post, normalize the diagnostic to name the
/// received character count and point at the server setting, rather than
/// surfacing a raw `api error 400: ...`. Detection keys off MM's stable
/// `length` signature in the returned error text. Non-length errors pass
/// through unchanged.
fn map_post_error(err: CliError, char_count: usize) -> CliError {
    let text = err.to_string();
    let length_related = text.to_ascii_lowercase().contains("length");
    if length_related {
        CliError::Bootstrap(format!(
            "message rejected by Mattermost as too long ({char_count} characters). \
             Trim the message, or check the server's `Posts.MaxPostSize` setting \
             (default 16384 characters, but server-configurable). Underlying error: {text}"
        ))
    } else {
        err
    }
}

/// MCP access face. Same profile / DaemonClient as every other verb.
/// stdio is the default; `--listen` is loopback Streamable HTTP only.
async fn handle_mcp(profile: &str, args: McpArgs) -> Result<(), CliError> {
    let backend = chanvoy_mcp::ToolBackend::live(profile);
    match args.listen {
        None => chanvoy_mcp::serve_stdio(backend)
            .await
            .map_err(|err| CliError::Bootstrap(format!("mcp stdio: {err}")))?,
        Some(addr) => {
            if let Err(err) = chanvoy_mcp::parse_loopback_bind(&addr) {
                return Err(CliError::Bootstrap(err));
            }
            chanvoy_mcp::serve_http(backend, &addr)
                .await
                .map_err(|err| CliError::Bootstrap(format!("mcp http: {err}")))?
        }
    }
    Ok(())
}

/// PER-040 wait: always use `wait_channel_v3`. No v2/legacy fallback —
/// ownership claims require the v3 daemon. Fan-in (`--channel` ×2–8)
/// uses `wait_channels_v1` and never falls back.
async fn handle_wait(profile: &str, json: bool, args: WaitArgs) -> Result<(), CliError> {
    if args.inbox {
        return handle_wait_inbox(profile, json, args).await;
    }
    if args.dm.is_some() {
        return handle_wait_dm(profile, json, args).await;
    }
    if args.follow {
        return handle_wait_follow(profile, json, args).await;
    }
    if !args.channels.is_empty() || args.channel.is_none() {
        return handle_wait_fan_in(profile, json, args).await;
    }
    let channel = args.channel.clone().expect("single-channel wait");
    let timeout_secs = match parse_time_window(&args.timeout, TimeWindowDefaultUnit::Minutes) {
        Ok(secs) => secs,
        Err(err) => {
            return exit_wait_hard(
                json,
                &channel,
                "input",
                false,
                &format!("invalid --timeout: {err}"),
            );
        }
    };
    // D4: zero window is input hard — never a clean deadman.
    if timeout_secs == 0 {
        return exit_wait_hard(
            json,
            &channel,
            "input",
            false,
            "wait --timeout must be greater than zero",
        );
    }

    if let Some(ref c) = args.contains {
        if c.is_empty() {
            return exit_wait_hard(
                json,
                &channel,
                "input",
                false,
                "empty --contains is refused (not match-all)",
            );
        }
    }
    if let Some(ref p) = args.pattern {
        if p.is_empty() {
            return exit_wait_hard(
                json,
                &channel,
                "input",
                false,
                "empty --pattern is refused (not match-all)",
            );
        }
    }

    if !json {
        eprintln!("waiting for new message in #{channel} (timeout: {timeout_secs}s)...");
    }

    let client = daemon_client(profile);
    let result = match client
        .wait_channel_v3(WaitChannelV3Params {
            channel: channel.clone(),
            timeout_secs,
            team: args.team.clone(),
            contains: args.contains.clone(),
            pattern: args.pattern.clone(),
            mention: args.mention,
            after: args.after.clone(),
            replace_wait_id: args.replace_wait.clone(),
        })
        .await
    {
        Ok(result) => Ok(result),
        Err(DaemonError::Rpc {
            code: RPC_UNKNOWN_METHOD,
            ..
        }) => {
            return exit_wait_hard(
                json,
                &channel,
                "capability",
                false,
                "the running daemon does not support single-waiter wait \
                 (wait_channel_v3); it was started from an earlier \
                 chanvoy. Cycle it with `chanvoy daemon stop` then \
                 `chanvoy auto-setup`, and run the command again.",
            );
        }
        Err(other) => Err(other),
    };

    match result {
        Ok(result) => {
            if result.messages.is_empty() {
                return exit_wait_hard(
                    json,
                    &channel,
                    "input",
                    false,
                    "wait returned success with no message payload",
                );
            }
            if !json {
                eprintln!("--- new message ---");
            }
            let one = WaitResult {
                channel: result.channel,
                messages: vec![result.messages.into_iter().next().expect("non-empty")],
                wait_id: result.wait_id,
                replaced_wait_id: result.replaced_wait_id,
            };
            print_value(json, &one)
        }
        Err(err) => classify_wait_error(json, &channel, timeout_secs, err),
    }
}

fn refuse_inbox_selector_mix(args: &WaitArgs) -> Option<&'static str> {
    if args.dm.is_some() {
        return Some("wait --inbox refuses --dm; do not pass a channel id");
    }
    if args.channel.is_some() {
        return Some("wait --inbox refuses a positional channel; do not pass a channel id");
    }
    if !args.channels.is_empty() {
        return Some("wait --inbox refuses repeated --channel fan-in");
    }
    if !args.after_channels.is_empty() {
        return Some("wait --inbox refuses --after-channel");
    }
    if args.team.is_some() {
        return Some("wait --inbox refuses --team; DMs are not team channels");
    }
    None
}

async fn handle_wait_inbox(profile: &str, json: bool, args: WaitArgs) -> Result<(), CliError> {
    if let Some(message) = refuse_inbox_selector_mix(&args) {
        return exit_wait_hard(json, "inbox", "input", false, message);
    }
    if let Some(after) = args.after.as_deref() {
        if is_mattermost_post_id(after)
            || refuse_inbox_after(after).is_err() && is_mattermost_post_id(after)
        {
            return exit_wait_hard(json, "inbox", "input", false, POST_ID_NOT_INBOX_CURSOR);
        }
        if let Err(err) = refuse_inbox_after(after) {
            return exit_wait_hard(json, "inbox", "input", false, &err.to_string());
        }
    }
    if args.follow {
        return handle_wait_inbox_follow(profile, json, args).await;
    }
    let timeout_secs = match parse_time_window(&args.timeout, TimeWindowDefaultUnit::Minutes) {
        Ok(secs) if secs > 0 => secs,
        Ok(_) => {
            return exit_wait_hard(
                json,
                "inbox",
                "input",
                false,
                "wait --timeout must be greater than zero",
            );
        }
        Err(err) => {
            return exit_wait_hard(
                json,
                "inbox",
                "input",
                false,
                &format!("invalid --timeout: {err}"),
            );
        }
    };
    if args.contains.as_deref() == Some("") || args.pattern.as_deref() == Some("") {
        return exit_wait_hard(
            json,
            "inbox",
            "input",
            false,
            "empty wait filters are refused",
        );
    }
    if !json {
        eprintln!("waiting for any DM to this bot (timeout: {timeout_secs}s)...");
    }
    let client = daemon_client(profile);
    let result = match client
        .wait_inbox_v1(WaitInboxV1Params {
            timeout_secs,
            contains: args.contains.clone(),
            pattern: args.pattern.clone(),
            mention: args.mention,
            after: args.after.clone(),
            replace_wait_id: args.replace_wait.clone(),
        })
        .await
    {
        Ok(result) => Ok(result),
        Err(DaemonError::Rpc {
            code: RPC_UNKNOWN_METHOD,
            ..
        }) => {
            return exit_wait_hard(
                json,
                "inbox",
                "capability",
                false,
                "the running daemon does not support wait --inbox (wait_inbox_v1); \
                 cycle it with `chanvoy daemon stop` then `chanvoy auto-setup`",
            );
        }
        Err(other) => Err(other),
    };
    match result {
        Ok(result) => {
            if result.messages.is_empty() {
                return exit_wait_hard(
                    json,
                    "inbox",
                    "input",
                    false,
                    "wait --inbox returned success with no message payload",
                );
            }
            if !json {
                eprintln!("--- new DM from @{} ---", result.peer_username);
            }
            print_value(json, &result)
        }
        Err(err) => classify_wait_error(json, "inbox", timeout_secs, err),
    }
}

async fn handle_wait_inbox_follow(
    profile: &str,
    json: bool,
    args: WaitArgs,
) -> Result<(), CliError> {
    let timeout_secs = match parse_time_window(&args.timeout, TimeWindowDefaultUnit::Minutes) {
        Ok(secs) if secs > 0 => secs,
        Ok(_) => {
            return exit_wait_hard(
                json,
                "inbox",
                "input",
                false,
                "wait --follow --timeout must be greater than zero",
            )
        }
        Err(err) => {
            return exit_wait_hard(
                json,
                "inbox",
                "input",
                false,
                &format!("invalid --timeout: {err}"),
            )
        }
    };
    if args.contains.as_deref() == Some("") || args.pattern.as_deref() == Some("") {
        return exit_wait_hard(
            json,
            "inbox",
            "input",
            false,
            "empty follow filters are refused",
        );
    }
    let coalesce_ms = match args.coalesce.as_deref() {
        None => None,
        Some(raw) => match parse_coalesce_ms(raw) {
            Ok(ms) => Some(ms),
            Err(err) => {
                return exit_wait_hard(json, "inbox", "input", false, &err);
            }
        },
    };
    let sink = match open_follow_sink(&args) {
        Ok(sink) => Arc::new(Mutex::new(sink)),
        Err(err) => {
            return exit_wait_hard(json, "inbox", "sink", false, &err.to_string());
        }
    };
    if !json {
        eprintln!("following any DM to this bot (timeout: {timeout_secs}s)...");
    }
    let seen_wait_id = Arc::new(Mutex::new(None::<String>));
    let seen_cursor = Arc::new(Mutex::new(None::<String>));
    let outcome = {
        let callback_wait_id = Arc::clone(&seen_wait_id);
        let callback_cursor = Arc::clone(&seen_cursor);
        let callback_sink = Arc::clone(&sink);
        let client = daemon_client(profile);
        if let Some(coalesce_ms) = coalesce_ms {
            let (cancel_tx, cancel_rx) = oneshot::channel();
            let saw_canceled = Arc::new(AtomicBool::new(false));
            let saw_canceled_cb = Arc::clone(&saw_canceled);
            let follow = client.wait_inbox_follow_v2(
                WaitInboxFollowV2Params {
                    timeout_secs,
                    contains: args.contains.clone(),
                    pattern: args.pattern.clone(),
                    mention: args.mention,
                    after: args.after.clone(),
                    replace_wait_id: args.replace_wait.clone(),
                    coalesce_ms,
                },
                |event: WaitInboxFollowV2Event| {
                    if event.mode() == WaitFollowMode::Canceled {
                        saw_canceled_cb.store(true, Ordering::SeqCst);
                    }
                    if let Ok(mut slot) = callback_wait_id.lock() {
                        *slot = Some(event.wait_id.clone());
                    }
                    callback_sink
                        .lock()
                        .map_err(|_| {
                            DaemonError::Io(std::io::Error::other("follow sink lock poisoned"))
                        })?
                        .emit_json(&event)
                        .map_err(DaemonError::from)?;
                    if matches!(event.mode(), WaitFollowMode::Backlog | WaitFollowMode::Live) {
                        if let Some(cursor) = event.inbox_cursor() {
                            if let Ok(mut slot) = callback_cursor.lock() {
                                *slot = Some(cursor.to_string());
                            }
                        }
                    }
                    Ok(())
                },
                Some(cancel_rx),
            );
            await_v2_follow_or_ctrl_c(follow, cancel_tx, &seen_wait_id, &saw_canceled).await
        } else {
            let follow = client.wait_inbox_follow_v1(
                WaitInboxV1Params {
                    timeout_secs,
                    contains: args.contains.clone(),
                    pattern: args.pattern.clone(),
                    mention: args.mention,
                    after: args.after.clone(),
                    replace_wait_id: args.replace_wait.clone(),
                },
                |event: WaitInboxFollowEvent| {
                    if let Ok(mut slot) = callback_wait_id.lock() {
                        *slot = Some(event.wait_id.clone());
                    }
                    callback_sink
                        .lock()
                        .map_err(|_| {
                            DaemonError::Io(std::io::Error::other("follow sink lock poisoned"))
                        })?
                        .emit_json(&event)
                        .map_err(DaemonError::from)?;
                    if matches!(event.mode(), WaitFollowMode::Backlog | WaitFollowMode::Live) {
                        if let Some(cursor) = event.inbox_cursor() {
                            if let Ok(mut slot) = callback_cursor.lock() {
                                *slot = Some(cursor.to_string());
                            }
                        }
                    }
                    Ok(())
                },
            );
            tokio::pin!(follow);
            tokio::select! {
                result = &mut follow => result,
                signal = tokio::signal::ctrl_c() => {
                    let emitted = signal
                        .map_err(std::io::Error::other)
                        .and_then(|()| {
                            let wait_id = seen_wait_id.lock().ok().and_then(|slot| slot.clone());
                            let inbox_cursor = seen_cursor.lock().ok().and_then(|slot| slot.clone());
                            let Some(wait_id) = wait_id else {
                                return Ok(());
                            };
                            let canceled = WaitInboxFollowEvent {
                                schema: chanvoy_core::WaitInboxFollowSchema::V1,
                                wait_id,
                                kind: chanvoy_core::WaitInboxFollowEventKind::Canceled {
                                    inbox_cursor,
                                },
                            };
                            sink.lock()
                                .map_err(|_| std::io::Error::other("follow sink lock poisoned"))?
                                .emit_json(&canceled)
                        });
                    match emitted {
                        Ok(()) => process::exit(130),
                        Err(err) => {
                            return exit_wait_hard(json, "inbox", "sink", false, &err.to_string());
                        }
                    }
                }
            }
        }
    };

    match outcome {
        Ok(result)
            if matches!(
                result.kind,
                chanvoy_core::WaitInboxFollowResultKind::Deadman { .. }
            ) =>
        {
            process::exit(1)
        }
        Ok(result)
            if matches!(
                result.kind,
                chanvoy_core::WaitInboxFollowResultKind::Replaced { .. }
            ) =>
        {
            process::exit(EXIT_ENV_INPUT)
        }
        Ok(_) => exit_wait_hard(
            json,
            "inbox",
            "provider",
            false,
            "held inbox wait returned a non-terminal result",
        ),
        Err(DaemonError::Io(err)) => exit_wait_hard(json, "inbox", "sink", false, &err.to_string()),
        Err(DaemonError::Rpc {
            code: RPC_UNKNOWN_METHOD,
            ..
        }) => exit_wait_hard(
            json,
            "inbox",
            "capability",
            false,
            if coalesce_ms.is_some() {
                "the running daemon does not support wait --inbox --follow --coalesce; cycle it with \
                 `chanvoy daemon stop` then `chanvoy auto-setup`"
            } else {
                "the running daemon does not support wait --inbox --follow; cycle it with \
                 `chanvoy daemon stop` then `chanvoy auto-setup`"
            },
        ),
        Err(err) => classify_wait_error(json, "inbox", timeout_secs, err),
    }
}

fn refuse_dm_selector_mix(args: &WaitArgs) -> Option<&'static str> {
    if args.channel.is_some() {
        return Some("wait --dm refuses a positional channel; do not pass a channel id");
    }
    if !args.channels.is_empty() {
        return Some("wait --dm refuses repeated --channel fan-in");
    }
    if !args.after_channels.is_empty() {
        return Some("wait --dm refuses --after-channel");
    }
    if args.team.is_some() {
        return Some("wait --dm refuses --team; DMs are not team channels");
    }
    None
}

async fn handle_wait_dm(profile: &str, json: bool, args: WaitArgs) -> Result<(), CliError> {
    let username = args.dm.clone().expect("wait --dm");
    if let Some(message) = refuse_dm_selector_mix(&args) {
        return exit_wait_hard(json, &username, "input", false, message);
    }
    if classify_wait_dm_username(&username).is_err() {
        return exit_wait_hard(json, &username, "input", false, NOT_A_WAITABLE_PEER);
    }
    match load_profile(profile) {
        Ok(cfg) if cfg.bot_username == username => {
            return exit_wait_hard(json, &username, "input", false, NOT_A_WAITABLE_PEER);
        }
        _ => {}
    }
    if args.follow {
        return handle_wait_dm_follow(profile, json, args, username).await;
    }
    let timeout_secs = match parse_time_window(&args.timeout, TimeWindowDefaultUnit::Minutes) {
        Ok(secs) if secs > 0 => secs,
        Ok(_) => {
            return exit_wait_hard(
                json,
                &username,
                "input",
                false,
                "wait --timeout must be greater than zero",
            );
        }
        Err(err) => {
            return exit_wait_hard(
                json,
                &username,
                "input",
                false,
                &format!("invalid --timeout: {err}"),
            );
        }
    };
    if args.contains.as_deref() == Some("") || args.pattern.as_deref() == Some("") {
        return exit_wait_hard(
            json,
            &username,
            "input",
            false,
            "empty wait filters are refused",
        );
    }
    if !json {
        eprintln!("waiting for a DM from @{username} (timeout: {timeout_secs}s)...");
    }
    let client = daemon_client(profile);
    let result = match client
        .wait_dm_v1(WaitDmV1Params {
            username: username.clone(),
            timeout_secs,
            contains: args.contains.clone(),
            pattern: args.pattern.clone(),
            mention: args.mention,
            after: args.after.clone(),
            replace_wait_id: args.replace_wait.clone(),
        })
        .await
    {
        Ok(result) => Ok(result),
        Err(DaemonError::Rpc {
            code: RPC_UNKNOWN_METHOD,
            ..
        }) => {
            return exit_wait_hard(
                json,
                &username,
                "capability",
                false,
                "the running daemon does not support wait --dm (wait_dm_v1); \
                 cycle it with `chanvoy daemon stop` then `chanvoy auto-setup`",
            );
        }
        Err(other) => Err(other),
    };
    match result {
        Ok(result) => {
            if result.messages.is_empty() {
                return exit_wait_hard(
                    json,
                    &username,
                    "input",
                    false,
                    "wait --dm returned success with no message payload",
                );
            }
            if !json {
                eprintln!("--- new DM from @{} ---", result.peer_username);
            }
            print_value(json, &result)
        }
        Err(err) => classify_wait_error(json, &username, timeout_secs, err),
    }
}

async fn handle_wait_dm_follow(
    profile: &str,
    json: bool,
    args: WaitArgs,
    username: String,
) -> Result<(), CliError> {
    let timeout_secs = match parse_time_window(&args.timeout, TimeWindowDefaultUnit::Minutes) {
        Ok(secs) if secs > 0 => secs,
        Ok(_) => {
            return exit_wait_hard(
                json,
                &username,
                "input",
                false,
                "wait --follow --timeout must be greater than zero",
            )
        }
        Err(err) => {
            return exit_wait_hard(
                json,
                &username,
                "input",
                false,
                &format!("invalid --timeout: {err}"),
            )
        }
    };
    if args.contains.as_deref() == Some("") || args.pattern.as_deref() == Some("") {
        return exit_wait_hard(
            json,
            &username,
            "input",
            false,
            "empty follow filters are refused",
        );
    }
    let coalesce_ms = match args.coalesce.as_deref() {
        None => None,
        Some(raw) => match parse_coalesce_ms(raw) {
            Ok(ms) => Some(ms),
            Err(err) => {
                return exit_wait_hard(json, &username, "input", false, &err);
            }
        },
    };
    let sink = match open_follow_sink(&args) {
        Ok(sink) => Arc::new(Mutex::new(sink)),
        Err(err) => {
            return exit_wait_hard(json, &username, "sink", false, &err.to_string());
        }
    };
    if !json {
        eprintln!("following DMs from @{username} (timeout: {timeout_secs}s)...");
    }
    let seen_wait_id = Arc::new(Mutex::new(None::<String>));
    let outcome = {
        let callback_wait_id = Arc::clone(&seen_wait_id);
        let callback_sink = Arc::clone(&sink);
        let client = daemon_client(profile);
        if let Some(coalesce_ms) = coalesce_ms {
            let (cancel_tx, cancel_rx) = oneshot::channel();
            let saw_canceled = Arc::new(AtomicBool::new(false));
            let saw_canceled_cb = Arc::clone(&saw_canceled);
            let follow = client.wait_dm_follow_v2(
                WaitDmFollowV2Params {
                    username: username.clone(),
                    timeout_secs,
                    contains: args.contains.clone(),
                    pattern: args.pattern.clone(),
                    mention: args.mention,
                    after: args.after.clone(),
                    replace_wait_id: args.replace_wait.clone(),
                    coalesce_ms,
                },
                |event| {
                    if event.mode() == WaitFollowMode::Canceled {
                        saw_canceled_cb.store(true, Ordering::SeqCst);
                    }
                    if let Ok(mut slot) = callback_wait_id.lock() {
                        *slot = Some(event.wait_id.clone());
                    }
                    callback_sink
                        .lock()
                        .map_err(|_| {
                            DaemonError::Io(std::io::Error::other("follow sink lock poisoned"))
                        })?
                        .emit_json(&event)
                        .map_err(DaemonError::from)
                },
                Some(cancel_rx),
            );
            await_v2_follow_or_ctrl_c(follow, cancel_tx, &seen_wait_id, &saw_canceled).await
        } else {
            let follow = client.wait_dm_follow_v1(
                WaitDmV1Params {
                    username: username.clone(),
                    timeout_secs,
                    contains: args.contains.clone(),
                    pattern: args.pattern.clone(),
                    mention: args.mention,
                    after: args.after.clone(),
                    replace_wait_id: args.replace_wait.clone(),
                },
                |event| {
                    if let Ok(mut slot) = callback_wait_id.lock() {
                        *slot = Some(event.wait_id.clone());
                    }
                    callback_sink
                        .lock()
                        .map_err(|_| {
                            DaemonError::Io(std::io::Error::other("follow sink lock poisoned"))
                        })?
                        .emit(&event)
                        .map_err(DaemonError::from)
                },
            );
            tokio::pin!(follow);
            tokio::select! {
                result = &mut follow => result,
                signal = tokio::signal::ctrl_c() => {
                    let emitted = signal
                        .map_err(std::io::Error::other)
                        .and_then(|()| {
                            let wait_id = seen_wait_id.lock().ok().and_then(|slot| slot.clone());
                            let Some(wait_id) = wait_id else {
                                return Ok(());
                            };
                            let canceled =
                                WaitFollowEvent::terminal(wait_id, WaitFollowEventKind::Canceled);
                            sink.lock()
                                .map_err(|_| std::io::Error::other("follow sink lock poisoned"))?
                                .emit(&canceled)
                        });
                    match emitted {
                        Ok(()) => process::exit(130),
                        Err(err) => {
                            return exit_wait_hard(json, &username, "sink", false, &err.to_string());
                        }
                    }
                }
            }
        }
    };

    match outcome {
        Ok(result)
            if matches!(
                result.kind,
                chanvoy_core::WaitFollowResultKind::Deadman { .. }
            ) =>
        {
            process::exit(1)
        }
        Ok(result)
            if matches!(
                result.kind,
                chanvoy_core::WaitFollowResultKind::Replaced { .. }
            ) =>
        {
            process::exit(EXIT_ENV_INPUT)
        }
        Ok(_) => exit_wait_hard(
            json,
            &username,
            "provider",
            false,
            "held dm wait returned a non-terminal result",
        ),
        Err(DaemonError::Io(err)) => {
            exit_wait_hard(json, &username, "sink", false, &err.to_string())
        }
        Err(DaemonError::Rpc {
            code: RPC_UNKNOWN_METHOD,
            ..
        }) => exit_wait_hard(
            json,
            &username,
            "capability",
            false,
            "the running daemon does not support wait --dm --follow; cycle it with \
             `chanvoy daemon stop` then `chanvoy auto-setup`",
        ),
        Err(err) => classify_wait_error(json, &username, timeout_secs, err),
    }
}

enum FollowSink {
    File(std::fs::File),
    Stdout(std::io::Stdout),
}

enum FollowWaitOutcome {
    Completed(Result<chanvoy_core::WaitFollowResult, DaemonError>),
    Interrupted(Result<(), std::io::Error>),
}

async fn await_v2_follow_or_ctrl_c<T>(
    follow: impl std::future::Future<Output = Result<T, DaemonError>>,
    cancel_tx: oneshot::Sender<()>,
    armed: &Arc<Mutex<Option<String>>>,
    saw_canceled: &AtomicBool,
) -> Result<T, DaemonError> {
    tokio::pin!(follow);
    tokio::select! {
        result = &mut follow => result,
        signal = tokio::signal::ctrl_c() => {
            let _ = signal;
            if armed.lock().ok().and_then(|slot| slot.clone()).is_none() {
                process::exit(130);
            }
            let _ = cancel_tx.send(());
            let result = follow.await;
            if saw_canceled.load(Ordering::SeqCst) {
                process::exit(130);
            }
            result
        }
    }
}

impl FollowSink {
    fn emit(&mut self, event: &WaitFollowEvent) -> Result<(), std::io::Error> {
        self.emit_json(event)
    }

    fn emit_json<T: serde::Serialize>(&mut self, event: &T) -> Result<(), std::io::Error> {
        match self {
            Self::File(file) => {
                profile_diagnostics::write_event(&mut *file, event)
                    .map_err(std::io::Error::other)?;
                file.write_all(b"\n")?;
                file.flush()
            }
            Self::Stdout(stdout) => {
                profile_diagnostics::write_event(&mut *stdout, event)
                    .map_err(std::io::Error::other)?;
                stdout.write_all(b"\n")?;
                stdout.flush()
            }
        }
    }
}

fn parse_coalesce_ms(raw: &str) -> Result<u64, String> {
    let secs = parse_time_window(raw, TimeWindowDefaultUnit::Seconds)?;
    if secs == 0 {
        return Err("wait --coalesce must be greater than zero".into());
    }
    let Some(ms) = secs.checked_mul(1000) else {
        return Err(
            "wait --coalesce maximum is 10s (recommended 5s, 32 messages); see docs/guides/wait-follow.md"
                .into(),
        );
    };
    if ms > WAIT_FOLLOW_COALESCE_MS_MAX {
        return Err(
            "wait --coalesce maximum is 10s (recommended 5s, 32 messages); see docs/guides/wait-follow.md"
                .into(),
        );
    }
    Ok(ms)
}

fn open_follow_sink(args: &WaitArgs) -> Result<FollowSink, CliError> {
    match (&args.out, args.follow_stdout) {
        (Some(path), false) => {
            #[cfg(unix)]
            {
                if let Ok(meta) = std::fs::symlink_metadata(path) {
                    if meta.file_type().is_symlink() {
                        return Err(CliError::Bootstrap(format!(
                            "wait --follow refuses symlinked --out {}",
                            path.display()
                        )));
                    }
                    if !meta.file_type().is_file() {
                        return Err(CliError::Bootstrap(format!(
                            "wait --follow --out is not a regular file: {}",
                            path.display()
                        )));
                    }
                }
                let file = std::fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .mode(0o600)
                    .custom_flags(libc::O_NOFOLLOW)
                    .open(path)
                    .map_err(|err| {
                        CliError::Bootstrap(format!(
                            "cannot open wait --follow --out {}: {err}",
                            path.display()
                        ))
                    })?;
                let meta = file.metadata()?;
                if !meta.file_type().is_file() {
                    return Err(CliError::Bootstrap(format!(
                        "wait --follow --out is not a regular file: {}",
                        path.display()
                    )));
                }
                if meta.uid() != unsafe { libc::geteuid() } {
                    return Err(CliError::Bootstrap(format!(
                        "wait --follow --out is not owned by the current user: {}",
                        path.display()
                    )));
                }
                if meta.permissions().mode() & 0o777 != 0o600 {
                    return Err(CliError::Bootstrap(format!(
                        "wait --follow --out permissions must be 0600: {}",
                        path.display()
                    )));
                }
                Ok(FollowSink::File(file))
            }
            #[cfg(not(unix))]
            {
                let file = std::fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(path)?;
                if !file.metadata()?.file_type().is_file() {
                    return Err(CliError::Bootstrap(format!(
                        "wait --follow --out is not a regular file: {}",
                        path.display()
                    )));
                }
                Ok(FollowSink::File(file))
            }
        }
        (None, true) => Ok(FollowSink::Stdout(std::io::stdout())),
        _ => Err(CliError::Bootstrap(
            "wait --follow requires exactly one of --out PATH or --follow-stdout".into(),
        )),
    }
}

async fn handle_wait_follow(profile: &str, json: bool, args: WaitArgs) -> Result<(), CliError> {
    let Some(channel) = args.channel.clone() else {
        return exit_wait_hard(
            json,
            "",
            "input",
            false,
            "wait --follow requires one positional channel",
        );
    };
    if !args.channels.is_empty() || !args.after_channels.is_empty() {
        return exit_wait_hard(
            json,
            &channel,
            "input",
            false,
            "wait --follow v1 is single-channel; repeated --channel and --after-channel are refused",
        );
    }
    let timeout_secs = match parse_time_window(&args.timeout, TimeWindowDefaultUnit::Minutes) {
        Ok(secs) if secs > 0 => secs,
        Ok(_) => {
            return exit_wait_hard(
                json,
                &channel,
                "input",
                false,
                "wait --follow --timeout must be greater than zero",
            )
        }
        Err(err) => {
            return exit_wait_hard(
                json,
                &channel,
                "input",
                false,
                &format!("invalid --timeout: {err}"),
            )
        }
    };
    if args.contains.as_deref() == Some("") || args.pattern.as_deref() == Some("") {
        return exit_wait_hard(
            json,
            &channel,
            "input",
            false,
            "empty follow filters are refused",
        );
    }
    let coalesce_ms = match args.coalesce.as_deref() {
        None => None,
        Some(raw) => match parse_coalesce_ms(raw) {
            Ok(ms) => Some(ms),
            Err(err) => {
                return exit_wait_hard(json, &channel, "input", false, &err);
            }
        },
    };

    // Sink establishment precedes daemon admission: an unwritable or
    // unsafe path can never leave an unseen held wait behind.
    let sink = match open_follow_sink(&args) {
        Ok(sink) => Arc::new(Mutex::new(sink)),
        Err(err) => {
            return exit_wait_hard(json, &channel, "sink", false, &err.to_string());
        }
    };
    if !json {
        eprintln!("following new messages in #{channel} (timeout: {timeout_secs}s)...");
    }
    let seen_wait_id = Arc::new(Mutex::new(None::<String>));
    let outcome = {
        let callback_wait_id = Arc::clone(&seen_wait_id);
        let callback_sink = Arc::clone(&sink);
        let client = daemon_client(profile);
        if let Some(coalesce_ms) = coalesce_ms {
            let (cancel_tx, cancel_rx) = oneshot::channel();
            let saw_canceled = Arc::new(AtomicBool::new(false));
            let saw_canceled_cb = Arc::clone(&saw_canceled);
            let follow = client.wait_follow_v2(
                WaitFollowV2Params {
                    channel: channel.clone(),
                    timeout_secs,
                    team: args.team.clone(),
                    contains: args.contains.clone(),
                    pattern: args.pattern.clone(),
                    mention: args.mention,
                    after: args.after.clone(),
                    replace_wait_id: args.replace_wait.clone(),
                    coalesce_ms,
                },
                |event| {
                    if event.mode() == WaitFollowMode::Canceled {
                        saw_canceled_cb.store(true, Ordering::SeqCst);
                    }
                    if let Ok(mut slot) = callback_wait_id.lock() {
                        *slot = Some(event.wait_id.clone());
                    }
                    callback_sink
                        .lock()
                        .map_err(|_| {
                            DaemonError::Io(std::io::Error::other("follow sink lock poisoned"))
                        })?
                        .emit_json(&event)
                        .map_err(DaemonError::from)
                },
                Some(cancel_rx),
            );
            FollowWaitOutcome::Completed(
                await_v2_follow_or_ctrl_c(follow, cancel_tx, &seen_wait_id, &saw_canceled).await,
            )
        } else {
            let follow = client.wait_follow_v1(
                WaitFollowV1Params {
                    channel: channel.clone(),
                    timeout_secs,
                    team: args.team.clone(),
                    contains: args.contains.clone(),
                    pattern: args.pattern.clone(),
                    mention: args.mention,
                    after: args.after.clone(),
                    replace_wait_id: args.replace_wait.clone(),
                },
                |event| {
                    if let Ok(mut slot) = callback_wait_id.lock() {
                        *slot = Some(event.wait_id.clone());
                    }
                    callback_sink
                        .lock()
                        .map_err(|_| {
                            DaemonError::Io(std::io::Error::other("follow sink lock poisoned"))
                        })?
                        .emit(&event)
                        .map_err(DaemonError::from)
                },
            );
            tokio::pin!(follow);
            tokio::select! {
                result = &mut follow => FollowWaitOutcome::Completed(result),
                signal = tokio::signal::ctrl_c() => {
                    let emitted = signal
                        .map_err(std::io::Error::other)
                        .and_then(|()| {
                            let wait_id = seen_wait_id.lock().ok().and_then(|slot| slot.clone());
                            let Some(wait_id) = wait_id else {
                                return Ok(());
                            };
                            let canceled =
                                WaitFollowEvent::terminal(wait_id, WaitFollowEventKind::Canceled);
                            sink.lock()
                                .map_err(|_| std::io::Error::other("follow sink lock poisoned"))?
                                .emit(&canceled)
                        });
                    FollowWaitOutcome::Interrupted(emitted)
                }
            }
        }
    };

    let result = match outcome {
        FollowWaitOutcome::Completed(result) => result,
        FollowWaitOutcome::Interrupted(Ok(())) => process::exit(130),
        FollowWaitOutcome::Interrupted(Err(err)) => {
            return exit_wait_hard(json, &channel, "sink", false, &err.to_string());
        }
    };

    match result {
        Ok(result) if result.mode() == WaitFollowMode::Deadman => process::exit(1),
        Ok(result) if result.mode() == WaitFollowMode::Replaced => process::exit(EXIT_ENV_INPUT),
        Ok(_) => exit_wait_hard(
            json,
            &channel,
            "provider",
            false,
            "held wait returned a non-terminal result",
        ),
        Err(DaemonError::Io(err)) => {
            exit_wait_hard(json, &channel, "sink", false, &err.to_string())
        }
        Err(DaemonError::Rpc {
            code: RPC_UNKNOWN_METHOD,
            ..
        }) => exit_wait_hard(
            json,
            &channel,
            "capability",
            false,
            if coalesce_ms.is_some() {
                "the running daemon does not support wait --follow --coalesce; cycle it with \
                 `chanvoy daemon stop` then `chanvoy auto-setup`"
            } else {
                "the running daemon does not support wait --follow; cycle it with \
                 `chanvoy daemon stop` then `chanvoy auto-setup`"
            },
        ),
        Err(err) => classify_wait_error(json, &channel, timeout_secs, err),
    }
}

fn build_fan_in_params(args: &WaitArgs, timeout_secs: u64) -> Result<WaitChannelsParams, String> {
    if args.replace_wait.is_some() {
        return Err("fan-in wait refuses --replace-wait; single-channel wait owns one key".into());
    }
    if args.channel.is_some() {
        return Err("positional <channel> cannot be mixed with repeated --channel".into());
    }
    if args.team.is_some() {
        return Err("fan-in wait refuses --team; use explicit team/channel selectors".into());
    }
    if args.after.is_some() {
        return Err("fan-in wait refuses --after; use --after-channel team/channel=post-id".into());
    }
    let n = args.channels.len();
    if !(WAIT_CHANNELS_MIN_ARMS..=WAIT_CHANNELS_MAX_ARMS).contains(&n) {
        return Err(format!(
            "fan-in wait requires {WAIT_CHANNELS_MIN_ARMS}–{WAIT_CHANNELS_MAX_ARMS} --channel selectors, got {n}"
        ));
    }
    let mut arms: Vec<WaitChannelArm> = Vec::with_capacity(n);
    let mut seen = Vec::new();
    for raw in &args.channels {
        let selector = parse_qualified_wait_selector(raw).map_err(|e| e.to_string())?;
        let key = selector.requested_key();
        if seen.iter().any(|k| k == &key) {
            return Err(format!("duplicate wait arm {}", selector.qualified()));
        }
        seen.push(key);
        arms.push(WaitChannelArm {
            team: selector.team,
            channel: selector.channel,
            after: None,
        });
    }
    for raw in &args.after_channels {
        let (selector, after) = parse_after_channel_flag(raw).map_err(|e| e.to_string())?;
        let exact = arms
            .iter_mut()
            .find(|arm| arm.team == selector.team && arm.channel == selector.channel);
        let Some(arm) = exact else {
            return Err(format!(
                "--after-channel {} does not match a requested --channel",
                selector.qualified()
            ));
        };
        if arm.after.is_some() {
            return Err(format!(
                "duplicate --after-channel for {}",
                selector.qualified()
            ));
        }
        arm.after = Some(after);
    }
    let params = WaitChannelsParams {
        arms,
        timeout_secs,
        contains: args.contains.clone(),
        pattern: args.pattern.clone(),
        mention: args.mention,
    };
    validate_wait_channels_params(&params).map_err(|e| e.to_string())?;
    Ok(params)
}

async fn handle_wait_fan_in(profile: &str, json: bool, args: WaitArgs) -> Result<(), CliError> {
    let timeout_secs = match parse_time_window(&args.timeout, TimeWindowDefaultUnit::Minutes) {
        Ok(secs) => secs,
        Err(err) => {
            return exit_fan_in_hard(
                json,
                &[],
                "input",
                false,
                &format!("invalid --timeout: {err}"),
            );
        }
    };
    if timeout_secs == 0 {
        return exit_fan_in_hard(
            json,
            &[],
            "input",
            false,
            "wait --timeout must be greater than zero",
        );
    }
    let params = match build_fan_in_params(&args, timeout_secs) {
        Ok(params) => params,
        Err(message) => {
            return exit_fan_in_hard(json, &[], "input", false, &message);
        }
    };
    let channels: Vec<WaitChannelSelector> = params.arms.iter().map(|a| a.selector()).collect();
    if !json {
        let listed = channels
            .iter()
            .map(WaitChannelSelector::qualified)
            .collect::<Vec<_>>()
            .join(", ");
        eprintln!("waiting for new message in {listed} (timeout: {timeout_secs}s)...");
    }
    let client = daemon_client(profile);
    match client.wait_channels_v1(params).await {
        Ok(result) => {
            if result.messages.is_empty() || result.mode != WaitChannelsResult::MODE_FAN_IN {
                return exit_fan_in_hard(
                    json,
                    &channels,
                    "input",
                    false,
                    "wait returned success with no fan-in match payload",
                );
            }
            if !json {
                eprintln!(
                    "--- new message in {} ---",
                    result.matched_channel.qualified()
                );
            }
            print_value(json, &result)
        }
        Err(DaemonError::Rpc {
            code: RPC_UNKNOWN_METHOD,
            ..
        }) => exit_fan_in_hard(
            json,
            &channels,
            "capability",
            false,
            "the running daemon does not support multi-channel wait; \
             it was started from an earlier chanvoy. Cycle it with \
             `chanvoy daemon stop` then `chanvoy auto-setup`, and run \
             the command again.",
        ),
        Err(err) => classify_fan_in_error(json, &channels, timeout_secs, err),
    }
}

fn classify_fan_in_error(
    json: bool,
    channels: &[WaitChannelSelector],
    timeout_secs: u64,
    err: DaemonError,
) -> Result<(), CliError> {
    match &err {
        DaemonError::Rpc { code: -32005, .. } => {
            if json {
                println!(
                    "{}",
                    profile_diagnostics::pretty(&serde_json::json!({
                        "mode": WaitChannelsResult::MODE_FAN_IN,
                        "timeout": true,
                        "timeout_secs": timeout_secs,
                        "channels": channels,
                    }))
                    .unwrap_or_else(|_| r#"{"mode":"fan_in","timeout":true}"#.into())
                );
            } else {
                eprintln!("timeout: true (no matching messages after {timeout_secs} seconds)");
            }
            process::exit(1);
        }
        DaemonError::Rpc {
            code: -32007,
            message,
            ..
        } => exit_fan_in_hard(json, channels, "input", false, message),
        DaemonError::Rpc {
            code: -32008,
            message,
            ..
        } => exit_fan_in_hard(json, channels, "provider", true, message),
        DaemonError::Rpc {
            code: RPC_UNKNOWN_METHOD,
            ..
        } => exit_fan_in_hard(
            json,
            channels,
            "capability",
            false,
            "the running daemon does not support multi-channel wait; \
             cycle it with `chanvoy daemon stop` then `chanvoy auto-setup`",
        ),
        DaemonError::Rpc {
            code: -32000,
            message,
            ..
        } => {
            let class = if message.contains("wait input")
                || message.contains("WaitFilterInvalid")
                || message.contains("resolve failed")
                || message.contains("duplicate wait arm")
            {
                "input"
            } else {
                "provider"
            };
            exit_fan_in_hard(json, channels, class, class == "provider", message)
        }
        DaemonError::NotRunning(path) => exit_fan_in_hard(
            json,
            channels,
            "provider",
            true,
            &format!("no chanvoy daemon is listening at {path}"),
        ),
        DaemonError::Rpc { message, .. } => {
            exit_fan_in_hard(json, channels, "provider", true, message)
        }
        other => exit_fan_in_hard(json, channels, "provider", true, &other.to_string()),
    }
}

fn exit_fan_in_hard(
    json: bool,
    channels: &[WaitChannelSelector],
    error_class: &str,
    retryable: bool,
    message: &str,
) -> Result<(), CliError> {
    if json {
        println!(
            "{}",
            profile_diagnostics::pretty(&serde_json::json!({
                "timeout": false,
                "mode": WaitChannelsResult::MODE_FAN_IN,
                "error_class": error_class,
                "retryable": retryable,
                "message": message,
                "channels": channels,
            }))
            .unwrap_or_else(|_| format!(r#"{{"timeout":false,"message":{message:?}}}"#))
        );
    } else {
        eprintln!("wait error ({error_class}): {message}");
    }
    process::exit(EXIT_ENV_INPUT);
}

/// Wait-local exhaustive outcome classifier (devrev D4): deadman exit 1
/// only for true timeout; every other failure is exit 2 with class.
fn classify_wait_error(
    json: bool,
    channel: &str,
    timeout_secs: u64,
    err: DaemonError,
) -> Result<(), CliError> {
    match &err {
        DaemonError::Rpc {
            code: -32005,
            message,
            ..
        } => {
            if json {
                println!(
                    "{}",
                    profile_diagnostics::pretty(&serde_json::json!({
                        "timeout": true,
                        "channel": channel,
                        "message": message
                    }))
                    .unwrap_or_else(|_| r#"{"timeout":true}"#.into())
                );
            } else {
                eprintln!(
                    "timeout: true (no matching messages in #{channel} after {timeout_secs} seconds)"
                );
            }
            process::exit(1);
        }
        DaemonError::Rpc {
            code:
                RPC_WAIT_ALREADY_ACTIVE
                | RPC_WAIT_CONFLICT_CHANGED
                | RPC_WAIT_REPLACED
                | RPC_WAIT_REPLACE_UNCONFIRMED,
            message,
            data,
        } => exit_wait_ownership(json, channel, message, data.as_ref()),
        DaemonError::Rpc {
            code: -32007,
            message,
            ..
        } => exit_wait_hard(json, channel, "input", false, message),
        DaemonError::Rpc {
            code: -32008,
            message,
            ..
        } => exit_wait_hard(json, channel, "provider", true, message),
        DaemonError::Rpc {
            code: RPC_UNKNOWN_METHOD,
            ..
        } => exit_wait_hard(
            json,
            channel,
            "input",
            false,
            "the running daemon does not support this wait method; cycle it with \
             `chanvoy daemon stop` then `chanvoy auto-setup`",
        ),
        DaemonError::Rpc {
            code: -32000,
            message,
            ..
        } if message.contains("wait input error")
            || message.contains("WaitFilterInvalid")
            || message.contains("empty --")
            || message.contains("wait --after")
            || message.contains("invalid --timeout")
            || message.contains("AnchorNotFound")
            || message.contains("AnchorChannelMismatch")
            || message.contains("not found")
            || message.contains("channel") && message.contains("refused") =>
        {
            exit_wait_hard(json, channel, "input", false, message)
        }
        DaemonError::Rpc {
            code: -32000,
            message,
            ..
        } if message.contains("wait observation failed")
            || message.contains("WaitProviderDegraded")
            || message.contains("stalled")
            || message.contains("api error 5")
            || message.contains("api error 429")
            || message.contains("api error 401")
            || message.contains("api error 403") =>
        {
            let retryable = !message.contains("401") && !message.contains("403");
            let class = if message.contains("401") || message.contains("403") {
                "input"
            } else {
                "provider"
            };
            exit_wait_hard(json, channel, class, retryable, message)
        }
        DaemonError::NotRunning(path) => exit_wait_hard(
            json,
            channel,
            "provider",
            true,
            &format!("no chanvoy daemon is listening at {path}"),
        ),
        DaemonError::Rpc { message, .. } => {
            // Any other RPC failure from wait is hard, never exit-1 deadman.
            exit_wait_hard(json, channel, "provider", true, message)
        }
        other => exit_wait_hard(json, channel, "provider", true, &other.to_string()),
    }
}

fn exit_wait_ownership(
    json: bool,
    channel: &str,
    message: &str,
    data: Option<&serde_json::Value>,
) -> Result<(), CliError> {
    let class = data
        .and_then(|d| d.get("class"))
        .and_then(|c| c.as_str())
        .unwrap_or("wait_conflict");
    if json {
        let mut payload = serde_json::json!({
            "timeout": false,
            "channel": channel,
            "error_class": class,
            "retryable": false,
            "message": message,
        });
        if let Some(data) = data {
            payload["error"] = data.clone();
        }
        println!(
            "{}",
            profile_diagnostics::pretty(&payload)
                .unwrap_or_else(|_| format!(r#"{{"timeout":false,"message":{message:?}}}"#))
        );
    } else {
        eprintln!("wait error ({class}): {message}");
    }
    process::exit(EXIT_ENV_INPUT);
}

fn exit_wait_hard(
    json: bool,
    channel: &str,
    error_class: &str,
    retryable: bool,
    message: &str,
) -> Result<(), CliError> {
    if json {
        println!(
            "{}",
            profile_diagnostics::pretty(&serde_json::json!({
                "timeout": false,
                "channel": channel,
                "error_class": error_class,
                "retryable": retryable,
                "message": message
            }))
            .unwrap_or_else(|_| format!(r#"{{"timeout":false,"message":{message:?}}}"#))
        );
    } else {
        eprintln!("wait error ({error_class}): {message}");
    }
    process::exit(EXIT_ENV_INPUT);
}

async fn handle_dm_raw(profile: &str, json: bool, args: Vec<String>) -> Result<(), CliError> {
    if args.first().map(String::as_str) == Some("read") {
        let username = args.get(1).ok_or_else(dm_usage_error)?;
        let since = parse_since_arg(&args[2..])?;
        return print_value(
            json,
            &daemon_client(profile)
                .read_direct_messages(username, since)
                .await?,
        );
    }

    // Legacy send form: `dm <user> [<message...>] [--message-file <path>]`.
    // This arm is an `external_subcommand`, so clap hands us the raw
    // token vec without flag parsing — PER-036 input shapes are parsed
    // by hand here so the legacy form gets the same ergonomics as
    // `dm send` (brief §CLI surface; devrev F1/F2 kept it in scope).
    let mut iter = args.into_iter();
    let username = iter.next().ok_or_else(dm_usage_error)?;
    let mut message_file: Option<PathBuf> = None;
    let mut words: Vec<String> = Vec::new();
    while let Some(token) = iter.next() {
        if token == "--message-file" {
            let path = iter.next().ok_or_else(|| {
                CliError::Bootstrap("--message-file requires a path argument".to_string())
            })?;
            // Reject a repeated flag rather than last-wins, to honor the
            // single-source/single-file contract (devrev PR #38). The
            // clap-parsed verbs reject duplicates automatically; this
            // manual-parse path must do it explicitly.
            if message_file.is_some() {
                return Err(CliError::Bootstrap(
                    "--message-file specified more than once; supply exactly one".to_string(),
                ));
            }
            message_file = Some(PathBuf::from(path));
        } else {
            words.push(token);
        }
    }
    let positional = (!words.is_empty()).then(|| words.join(" "));
    let body = resolve_message_body(positional.as_deref(), message_file.as_deref())?;
    let char_count = body.chars().count();
    let receipt = daemon_client(profile)
        .direct_message(&username, &body)
        .await
        .map_err(|err| map_post_error(err.into(), char_count))?;
    print_dm_receipt(json, &username, &receipt)
}

fn parse_since_arg(args: &[String]) -> Result<u64, CliError> {
    match args {
        [] => Ok(60),
        [flag, value] if flag == "--since" => value
            .parse::<u64>()
            .map_err(|_| CliError::Bootstrap("invalid --since value for dm read".to_string())),
        _ => Err(dm_usage_error()),
    }
}

fn dm_usage_error() -> CliError {
    CliError::Bootstrap(
        "usage: chanvoy dm <username> <message>\n       chanvoy dm read <username> [--since <minutes>]"
            .to_string(),
    )
}

async fn handle_daemon(profile: &str, json: bool, command: DaemonCommand) -> Result<(), CliError> {
    match command {
        DaemonCommand::Ownable => {
            let report = probe_restart_ownership(profile).await;
            if json {
                println!(
                    "{}",
                    profile_diagnostics::pretty(&report)
                        .map_err(|e| CliError::Bootstrap(e.to_string()))?
                );
            } else if report.ownable {
                println!(
                    "ownable: yes (profile {profile}; cli={} daemon={})",
                    report.cli_username.as_deref().unwrap_or("?"),
                    report.daemon_username.as_deref().unwrap_or("?"),
                );
            } else {
                println!("ownable: no (profile {profile}; {})", report.reason);
            }
            if report.ownable {
                Ok(())
            } else {
                process::exit(1);
            }
        }
        DaemonCommand::Start => {
            // CHAN-TASK-001: `daemon start` is a *durable* background start.
            // It used to spawn `daemon serve` directly — no bootstrap
            // handoff, no `setsid()` — which left the child doing its own
            // network identity check on the wrong side of the sandbox
            // boundary and living in the spawning invocation's session. The
            // observable failure was a successful start receipt followed by
            // `Daemon(NotRunning)` from the very next tool invocation.
            //
            // The spawn mechanics are now shared with `auto-setup` via
            // `spawn_durable_daemon`. The profile-management semantics are
            // deliberately NOT shared: `daemon start` operates on an
            // already-persisted profile and never creates or refreshes one,
            // never moves the `active_profile` marker, never seeds cursors,
            // and never rewrites `bot_username`. It starts a daemon for a
            // profile that already exists, or it fails.
            let profile_config = load_profile(profile)?;
            let deadline = daemon_assessment::deadline();
            let existing = daemon_assessment::assess_until(&profile_config, deadline).await;
            if existing.disposition.successful() {
                return print_start_assessment(json, &profile_config, &existing, "already running");
            }
            let identity = match within_health_budget(
                deadline,
                validate_persisted_profile_identity(&profile_config),
            )
            .await
            {
                Ok(identity) => identity,
                Err(error) => {
                    print_start_failure(
                        json,
                        &profile_config,
                        failure_disposition(&error, existing.disposition),
                        &error,
                    )?;
                    return Err(error);
                }
            };
            let launched = match ensure_daemon_running_assessed(
                &profile_config,
                &identity,
                existing,
                deadline,
            )
            .await
            {
                Ok(launched) => launched,
                Err(error) => {
                    print_start_failure(
                        json,
                        &profile_config,
                        failure_disposition(&error, DaemonDisposition::UnresponsiveLocal),
                        &error,
                    )?;
                    return Err(error);
                }
            };
            print_start_assessment(json, &profile_config, &launched.assessment, "started")
        }
        DaemonCommand::Serve(args) => {
            if args.runtime_namespace.is_some() {
                return Err(CliError::Bootstrap(
                    "managed serve requires process-entry handoff".into(),
                ));
            }
            let health = start(profile).await?;
            print_json_or_text(
                json,
                &health,
                &format!(
                    "daemon listening for profile {} at {}",
                    health.profile,
                    health.socket_path.display()
                ),
            )
        }
        DaemonCommand::RecoverOrphan => {
            let path = chanvoy_core::runtime::quarantine_orphan(profile)
                .await
                .map_err(DaemonError::from)?;
            if json {
                println!(
                    "{}",
                    serde_json::json!({"profile":profile,"quarantined_socket":path})
                );
            } else {
                println!(
                    "quarantined orphan socket for profile {profile} at {}",
                    path.display()
                );
            }
            Ok(())
        }
        DaemonCommand::Stop => {
            stop_daemon_if_present(profile).await?;
            if json {
                println!(
                    "{}",
                    profile_diagnostics::pretty(
                        &serde_json::json!({"stopped": true, "profile": profile})
                    )?
                );
            } else {
                println!("stopped daemon for profile {profile}");
            }
            Ok(())
        }
        DaemonCommand::Restart => handle_daemon_restart(profile, json).await,
        DaemonCommand::Status => {
            let mut daemon_status = status(profile).await.map_err(|error| match error {
                DaemonError::Json(_) => {
                    CliError::Bootstrap("daemon status response could not be decoded".into())
                }
                other => other.into(),
            })?;
            let generation = generation::Evidence::compare(
                resolve_host_build_info(),
                daemon_status.binary.clone(),
                false,
            );
            daemon_status.binary = generation.daemon_binary.clone();
            let mut value = serde_json::to_value(&daemon_status)?;
            let object = value.as_object_mut().expect("daemon status object");
            object.insert(
                "cli_binary".into(),
                serde_json::to_value(&generation.cli_binary)?,
            );
            object.insert(
                "generation_match".into(),
                serde_json::to_value(generation.generation_match)?,
            );
            object.insert(
                "generation_reason".into(),
                serde_json::to_value(generation.generation_reason)?,
            );
            if json {
                println!("{}", profile_diagnostics::pretty(&value)?);
            } else {
                println!("{}", daemon_status.to_human_string());
                println!(
                    "cli_version: {}\ncli_commit: {}\ngeneration: {}\ngeneration_reason: {}",
                    generation.cli_binary.version,
                    generation.cli_binary.commit_short,
                    generation
                        .generation_match
                        .map(|matched| if matched { "match" } else { "mismatch" })
                        .unwrap_or("unknown"),
                    generation.generation_reason.label()
                );
            }
            Ok(())
        }
    }
}

async fn handle_profile(
    json: bool,
    command: ProfileCommand,
    inventory: &ProfileInventory,
) -> Result<(), CliError> {
    match command {
        ProfileCommand::Validate { .. } => unreachable!("handled before discovery"),
        ProfileCommand::List => print_value(json, &inventory.profiles),
        ProfileCommand::Active => {
            // PER-012: display the marker file's contents directly. The
            // pre-PER-012 shortcut of falling back to the resolver-derived
            // name when the marker was empty conflated "what's persisted"
            // with "what would resolve right now" — operator could see a
            // profile name and reasonably believe it was activated when it
            // was just env-derived. Truthful answer: print null/empty when
            // no marker is set.
            let active = load_active_profile()?;
            if json {
                println!(
                    "{}",
                    profile_diagnostics::pretty(&serde_json::json!({ "active_profile": active }))?
                );
            } else {
                match active {
                    Some(name) => println!("{name}"),
                    None => println!("(none)"),
                }
            }
            Ok(())
        }
        ProfileCommand::Create(args) => {
            let profile = profile_from_create_args(&args);
            check_target(inventory, &profile.name, false)?;
            store_profile_and_maybe_activate(json, &profile, args.activate)
        }
        ProfileCommand::CreateFromEnv(args) => {
            let profile = profile_from_env_args(&args).await?;
            check_target(inventory, &profile.name, false)?;
            store_profile_and_maybe_activate(json, &profile, args.activate)
        }
        ProfileCommand::Show(args) => {
            check_target(inventory, &args.name, true)?;
            handle_profile_show(json, &args.name)
        }
    }
}

/// PER-035: report a profile's identity + reduction policy. The
/// `reduce` block, when present, is reported with the family target and
/// a one-line semantics reminder so an operator can confirm a stream
/// profile is configured before relying on auto-reduction. Surfaces
/// whether the named `use_profile` exists on disk (a dangling target is
/// the negative case the daemon refuses to start on).
fn handle_profile_show(json: bool, name: &str) -> Result<(), CliError> {
    let profile = load_profile(name)?;
    let reduce_target_exists = profile
        .reduce
        .as_ref()
        .map(|r| load_profile(&r.use_profile).is_ok());
    if json {
        println!(
            "{}",
            profile_diagnostics::pretty(&serde_json::json!({
                "name": profile.name,
                "role": profile.role,
                "scope": profile.scope,
                "bot_username": profile.bot_username,
                "team_name": profile.team_name,
                "server_url": profile.server_url,
                "reduce": profile.reduce.as_ref().map(|r| serde_json::json!({
                    "use_profile": r.use_profile,
                    "use_profile_exists": reduce_target_exists,
                })),
            }))?
        );
        return Ok(());
    }
    println!("profile:      {}", profile.name);
    println!(
        "identity:     {} ({}/{})",
        profile.bot_username, profile.role, profile.scope
    );
    println!("team_name:    {}", profile.team_name);
    println!("server_url:   {}", profile.server_url);
    match &profile.reduce {
        Some(policy) => {
            println!("reduce:       → {} (identity-reduce)", policy.use_profile);
            println!(
                "              posts inside {} keep this identity; posts elsewhere reduce to {}",
                profile.team_name, policy.use_profile
            );
            if reduce_target_exists == Some(false) {
                println!(
                    "  WARNING:    reduce target '{}' does not exist on disk — the daemon will \
                     refuse to start until it is created or the policy is corrected",
                    policy.use_profile
                );
            }
        }
        None => println!("reduce:       (none — this profile posts as itself everywhere)"),
    }
    Ok(())
}

async fn handle_auto_setup(
    json: bool,
    profile_override: Option<&str>,
    args: AutoSetupArgs,
    inventory: &ProfileInventory,
) -> Result<(), CliError> {
    let deadline = daemon_assessment::deadline();
    let desired =
        match build_desired_profile_from_env(profile_override, args.reduce_profile.as_deref()) {
            Ok(profile) => profile,
            Err(err) => {
                print_auto_setup_failure(
                    json,
                    "env_input",
                    &err.to_string(),
                    DaemonDisposition::UnresponsiveLocal,
                    profile_override,
                    &generation::Evidence::compare(resolve_host_build_info(), None, false),
                )?;
                process::exit(EXIT_ENV_INPUT);
            }
        };

    check_target(inventory, &desired.name, false)?;
    let setup_name = desired.name.clone();
    let existing = match chanvoy_core::load_profile(&desired.name) {
        Ok(existing) => Some(existing),
        Err(chanvoy_core::CoreError::ProfileNotFound(_)) => None,
        Err(err) => return Err(err.into()),
    };

    let action = decide_profile_action(&desired, existing.as_ref());
    let mut existing_assessment = None;
    let mut reuse_candidate = None;
    let mut predecessor_generation = None;
    let mut predecessor_candidate = None;
    let mut profile_refresh = false;
    let mut identity_refresh = false;
    let (profile_state, persisted_profile, persisted_identity, refresh_diff) = match action {
        ProfileAction::Create => {
            let (validated, identity) = match within_health_budget(
                deadline,
                validate_and_finalize_profile(desired),
            )
            .await
            {
                Ok(pair) => pair,
                Err(err) => return exit_on_preflight(json, &setup_name, err, None),
            };
            store_profile(&validated)?;
            (ProfileState::Created, validated, identity, Vec::new())
        }
        ProfileAction::Refresh(diff) => {
            let existing = existing.clone().expect("Refresh implies existing profile");
            let merged = merge_forward_for_refresh(desired, &existing);
            let (validated, identity) =
                match within_health_budget(deadline, validate_and_finalize_profile(merged)).await {
                    Ok(pair) => pair,
                    Err(err) => return exit_on_preflight(json, &setup_name, err, None),
                };
            predecessor_candidate = lifecycle::ReuseCandidate::capture(&existing.name).await;
            let mut observed = match predecessor_candidate.as_ref() {
                Some(candidate) => observe_generation_bound(candidate.binding().clone()).await,
                None => observe_generation(&existing.name).await,
            };
            if observed.generation_match.is_some()
                && !candidate_unchanged(predecessor_candidate.as_ref(), &existing.name).await
            {
                observed = observed.unconfirmed();
                predecessor_candidate = None;
            }
            predecessor_generation = Some(observed);
            profile_refresh = true;
            store_profile(&validated)?;
            // A running daemon holds Profile + token in-memory from the last start
            // (`chanvoy-daemon::start`). Refresh writes to disk but the live daemon
            // keeps its stale copy, so env_name / credential_mode / capability_class
            // changes — and crucially a rotated token — would not take effect until
            // an unrelated restart. Stop the daemon if present (even when healthy)
            // so the subsequent `ensure_daemon_running` spawns a fresh one against
            // the updated profile. The Reuse path gets analogous zombie protection
            // inside `ensure_daemon_running` itself.
            if let Err(err) = stop_daemon_if_present(&validated.name).await {
                let generation = observe_generation(&validated.name).await.refreshed(
                    predecessor_generation.clone().expect("refresh predecessor"),
                    true,
                    false,
                    false,
                );
                print_auto_setup_failure(
                    json,
                    "daemon_refresh_stop",
                    &err.to_string(),
                    failure_disposition(&err, DaemonDisposition::UnresponsiveLocal),
                    Some(&setup_name),
                    &generation,
                )?;
                process::exit(EXIT_DAEMON_FAILED);
            }
            (ProfileState::Refreshed, validated, identity, diff)
        }
        ProfileAction::Reuse => {
            let existing = existing.expect("Reuse implies existing profile");
            reuse_candidate = lifecycle::ReuseCandidate::capture(&existing.name).await;
            let assessment = match match reuse_candidate.as_ref() {
                Some(candidate) => Some(candidate.binding().clone()),
                None => chanvoy_core::runtime::RuntimeBinding::resolve_profile(&existing.name)
                    .map_err(DaemonError::from)?,
            } {
                Some(binding) => {
                    daemon_assessment::assess_binding_until(&existing, deadline, binding).await?
                }
                None => daemon_assessment::Assessment {
                    disposition: DaemonDisposition::UnresponsiveLocal,
                    status: None,
                    observation_ready: None,
                    pin_invalid: false,
                },
            };
            if assessment.disposition == DaemonDisposition::DegradedRemote {
                let generation =
                    require_matching_reuse(json, &existing, &assessment, reuse_candidate.as_ref())
                        .await?;
                return print_preserved_setup(
                    json,
                    &existing,
                    assessment,
                    args.activate,
                    generation,
                );
            }
            existing_assessment = Some(assessment);
            // A responsive but remotely inconclusive daemon was preserved
            // above without claiming fresh parent identity. Any replacement
            // still requires validation against the current parent credential.
            let (validated, identity) = match within_health_budget(
                deadline,
                validate_and_finalize_profile(existing.clone()),
            )
            .await
            {
                Ok(pair) => pair,
                Err(err) => {
                    let authoritative = match &err {
                        CliError::IdentityRejected { .. } | CliError::ParentIdentityMismatch => {
                            true
                        }
                        CliError::Core(chanvoy_core::CoreError::Api { status, .. }) => {
                            matches!(status.as_u16(), 401 | 403)
                        }
                        _ => false,
                    };
                    if !authoritative
                        && existing_assessment
                            .as_ref()
                            .is_some_and(|a| a.disposition.successful())
                    {
                        let mut assessment = existing_assessment.take().unwrap();
                        assessment.disposition = DaemonDisposition::DegradedRemote;
                        let generation = require_matching_reuse(
                            json,
                            &existing,
                            &assessment,
                            reuse_candidate.as_ref(),
                        )
                        .await?;
                        return print_preserved_setup(
                            json,
                            &existing,
                            assessment,
                            args.activate,
                            generation,
                        );
                    }
                    let generation = existing_assessment.as_ref().map(generation_from_assessment);
                    return exit_on_preflight(json, &setup_name, err, generation.as_ref());
                }
            };
            // If the env credential now authenticates as a different bot than
            // the persisted profile, the running daemon (if any) is holding a
            // token for a different identity. Promote to a refresh-style
            // reload so the daemon uses the env-current credential and the
            // stored profile reflects reality. bot_username drift on a Reuse
            // is not classified as EXIT_IDENTITY_DRIFT because the brief lists
            // bot_username as "derived / ignored for drift" at the
            // decide_profile_action phase; treating a post-whoami change as a
            // surfaced refresh is consistent with that rule.
            if validated.bot_username != existing.bot_username {
                predecessor_generation = Some(generation_from_assessment(
                    existing_assessment.as_ref().expect("reuse assessment"),
                ));
                predecessor_candidate = reuse_candidate.take();
                identity_refresh = true;
                reuse_candidate = None;
                existing_assessment = None;
                store_profile(&validated)?;
                if let Err(err) = stop_daemon_if_present(&validated.name).await {
                    let generation = observe_generation(&validated.name).await.refreshed(
                        predecessor_generation
                            .clone()
                            .expect("identity predecessor"),
                        false,
                        true,
                        false,
                    );
                    print_auto_setup_failure(
                        json,
                        "daemon_refresh_stop",
                        &err.to_string(),
                        failure_disposition(&err, DaemonDisposition::UnresponsiveLocal),
                        Some(&setup_name),
                        &generation,
                    )?;
                    process::exit(EXIT_DAEMON_FAILED);
                }
                let diff = vec![ProfileFieldDiff {
                    field: "bot_username".to_string(),
                    from: existing.bot_username.clone(),
                    to: validated.bot_username.clone(),
                }];
                (ProfileState::Refreshed, validated, identity, diff)
            } else {
                if let Some(assessment) = existing_assessment.as_ref().filter(|a| {
                    a.disposition.successful()
                        || (reuse_candidate.is_some()
                            && a.disposition == DaemonDisposition::UnresponsiveLocal)
                        || a.status
                            .as_ref()
                            .and_then(daemon_assessment::observed_username)
                            .is_some_and(|owner| owner != existing.bot_username)
                }) {
                    require_matching_reuse(json, &existing, assessment, reuse_candidate.as_ref())
                        .await?;
                }
                (ProfileState::Reused, validated, identity, Vec::new())
            }
        }
        ProfileAction::IdentityDrift(diff) => {
            print_identity_drift_error(json, &setup_name, &diff)?;
            process::exit(EXIT_IDENTITY_DRIFT);
        }
    };

    // Auto-setup never moves the host-wide active marker implicitly: only an
    // explicit `--activate` writes it (a second seat bootstrapping on a shared
    // host must not steal other seats' default resolution).
    //
    // PER-012 AC #3: persist the active marker unconditionally when
    // activate_requested. Previous logic skipped the store when the
    // file already matched, which was order-dependent in subtle ways
    // (a stale on-disk write between load and store, or any external
    // mutation, could leave the printed "active:" line out of sync
    // with the file). Always-persist removes the gap entirely; the
    // store is one small idempotent write.
    let launch_result = if let Some(assessment) = existing_assessment {
        ensure_daemon_running_assessed(
            &persisted_profile,
            &persisted_identity,
            assessment,
            deadline,
        )
        .await
    } else {
        ensure_daemon_running(&persisted_profile, &persisted_identity, deadline).await
    };
    let launched = match launch_result {
        Ok(state) => state,
        Err(err) => {
            let mut generation = observe_generation(&setup_name).await;
            if let Some(predecessor) = predecessor_generation {
                generation =
                    generation.refreshed(predecessor, profile_refresh, identity_refresh, false);
            }
            print_auto_setup_failure(
                json,
                "daemon_start",
                &err.to_string(),
                failure_disposition(&err, DaemonDisposition::UnresponsiveLocal),
                Some(&setup_name),
                &generation,
            )?;
            process::exit(EXIT_DAEMON_FAILED);
        }
    };

    // Revalidate after the parent probes and before any marker/cursor writes.
    let mut generation = generation_from_assessment(&launched.assessment);
    if launched.state == DaemonState::AlreadyRunning && profile_state == ProfileState::Reused {
        generation = require_matching_reuse(
            json,
            &persisted_profile,
            &launched.assessment,
            reuse_candidate.as_ref(),
        )
        .await?;
    }
    if let Some(predecessor) = predecessor_generation {
        let confirmed_cycle = predecessor_candidate
            .as_ref()
            .is_some_and(|candidate| candidate.terminated())
            && generation.generation_match == Some(true)
            && launched.state == DaemonState::Started;
        generation = generation.refreshed(
            predecessor,
            profile_refresh,
            identity_refresh,
            confirmed_cycle,
        );
    }
    let is_active_now = if args.activate {
        store_active_profile(&persisted_profile.name)?;
        true
    } else {
        load_active_profile()?.as_deref() == Some(persisted_profile.name.as_str())
    };

    let seed_outcomes: Vec<SeedOutcome> = if launched.assessment.disposition
        == DaemonDisposition::DegradedRemote
    {
        Vec::new()
    } else {
        match daemon_client(&persisted_profile.name).seed_cursors().await {
            Ok(SeedCursorsResult { outcomes }) => {
                outcomes.into_iter().map(SeedOutcome::from).collect()
            }
            Err(DaemonError::NotRunning(_)) => {
                // Daemon died between the health check and the seed RPC. This is a
                // daemon health failure (exit 4), not a per-channel seed problem
                // (exit 1). auto-setup's contract requires a healthy daemon at the
                // point of success — soft-degraded would mask the collapse.
                let mut failed_generation = observe_generation(&setup_name).await;
                if let Some(predecessor) = &generation.predecessor {
                    let prior = generation::Evidence::compare(
                        resolve_host_build_info(),
                        predecessor.predecessor_binary.clone(),
                        predecessor.predecessor_generation_reason == generation::Reason::PinInvalid,
                    );
                    failed_generation = failed_generation.refreshed(
                        prior,
                        profile_refresh,
                        identity_refresh,
                        false,
                    );
                }
                print_auto_setup_failure(
                json,
                "daemon_unreachable",
                "daemon socket unavailable during seed_cursors RPC — daemon exited after the health check",
                DaemonDisposition::UnresponsiveLocal,
                Some(&setup_name),
                &failed_generation,
            )?;
                process::exit(EXIT_DAEMON_FAILED);
            }
            Err(err) => {
                // Other failures (upstream Mattermost errors during enumeration,
                // serialization issues) surface as a single synthetic seed failure.
                // Profile is still coherent; readiness flips to degraded (exit 1).
                vec![SeedOutcome::Failed {
                    channel: "<membership-enumeration>".to_string(),
                    reason: err.to_string(),
                }]
            }
        }
    };
    let degraded = launched.assessment.disposition == DaemonDisposition::DegradedRemote
        || seed_outcomes
            .iter()
            .any(|outcome| matches!(outcome, SeedOutcome::Failed { .. }));

    let report = AutoSetupReport {
        profile_name: persisted_profile.name.clone(),
        bot_username: persisted_profile.bot_username.clone(),
        profile_state,
        daemon_state: launched.state,
        daemon_disposition: if degraded {
            DaemonDisposition::DegradedRemote
        } else {
            launched.assessment.disposition
        },
        observation_ready: launched.assessment.observation_ready,
        is_active: is_active_now,
        refresh_diff,
        seed_outcomes,
        degraded,
        generation,
    };

    print_auto_setup_report(json, &report)?;
    Ok(())
}

const EXIT_ENV_INPUT: i32 = 2;
const EXIT_PREFLIGHT_FAILED: i32 = 3;
const EXIT_DAEMON_FAILED: i32 = 4;
const EXIT_IDENTITY_DRIFT: i32 = 5;

fn generation_from_assessment(assessment: &daemon_assessment::Assessment) -> generation::Evidence {
    generation::Evidence::compare(
        resolve_host_build_info(),
        assessment
            .status
            .as_ref()
            .and_then(|status| status.binary.clone()),
        assessment.pin_invalid,
    )
}

async fn observe_generation(profile: &str) -> generation::Evidence {
    let Some(binding) = chanvoy_core::runtime::RuntimeBinding::resolve_profile(profile)
        .ok()
        .flatten()
    else {
        return generation::Evidence::compare(resolve_host_build_info(), None, false);
    };
    observe_generation_bound(binding).await
}
async fn observe_generation_bound(
    binding: chanvoy_core::runtime::RuntimeBinding,
) -> generation::Evidence {
    let client = match chanvoy_daemon::DaemonClient::from_runtime_binding(binding) {
        Ok(client) => client,
        Err(_) => {
            return generation::Evidence::compare(resolve_host_build_info(), None, false)
                .unconfirmed()
        }
    };
    match tokio::time::timeout(daemon_assessment::LOCAL_BUDGET, client.daemon_observation()).await {
        Ok(Ok(status)) => {
            generation::Evidence::compare(resolve_host_build_info(), status.binary, false)
        }
        Ok(Err(DaemonError::Json(_))) => {
            generation::Evidence::compare(resolve_host_build_info(), None, true)
        }
        _ => generation::Evidence::compare(resolve_host_build_info(), None, false),
    }
}

async fn require_matching_reuse(
    json: bool,
    profile: &Profile,
    assessment: &daemon_assessment::Assessment,
    candidate: Option<&lifecycle::ReuseCandidate>,
) -> Result<generation::Evidence, CliError> {
    let mut generation = generation_from_assessment(assessment);
    let confirmed = candidate_unchanged(candidate, &profile.name).await;
    if generation.generation_match.is_some() && !confirmed {
        generation = generation.unconfirmed();
    }
    if generation.generation_match != Some(true) {
        let owner = if confirmed {
            assessment
                .status
                .as_ref()
                .and_then(daemon_assessment::observed_username)
        } else {
            None
        };
        let ownable = owner == Some(profile.bot_username.as_str());
        let mut message = match owner {
            Some(owner) if !ownable => format!("Daemon retained; verified owner is {owner}. Resolve ownership before any retirement."),
            _ => generation.recovery(ownable).to_string(),
        };
        if !confirmed {
            message.push_str(" Health fields describe the earlier assessment, not the current unconfirmed candidate.");
        }
        if !ownable {
            // Profile names are validated before setup; still quote the
            // inspection-only command independently of that validation.
            let quoted = profile.name.replace('\'', "'\\''");
            message.push_str(&format!(
                " Inspect chanvoy --profile '{quoted}' daemon status."
            ));
        }
        if json {
            let mut report = serde_json::to_value(&generation)?;
            let object = report.as_object_mut().expect("generation object");
            object.insert("profile_name".into(), serde_json::json!(profile.name));
            object.insert(
                "error_code".into(),
                serde_json::json!(generation.error_code()),
            );
            object.insert("message".into(), serde_json::json!(message));
            object.insert(
                "daemon_disposition".into(),
                serde_json::to_value(assessment.disposition)?,
            );
            object.insert(
                "observation_ready".into(),
                serde_json::json!(assessment.observation_ready),
            );
            println!("{}", profile_diagnostics::pretty(&report)?);
        } else {
            let label = if generation.generation_match == Some(false) {
                "generation mismatch"
            } else {
                "generation unknown"
            };
            eprintln!(
                "{label}: {} ({})",
                profile.name,
                generation.generation_reason.label()
            );
            eprintln!(
                "cli: {} dirty={:?}; daemon: {} dirty={:?}",
                generation.cli_binary.commit,
                generation.cli_binary.dirty,
                generation
                    .daemon_binary
                    .as_ref()
                    .map(|pin| pin.commit.as_str())
                    .unwrap_or("unknown"),
                generation.daemon_binary.as_ref().and_then(|pin| pin.dirty)
            );
            eprintln!("{message}");
        }
        process::exit(generation::EXIT_GENERATION_REFUSED);
    }
    Ok(generation)
}

async fn candidate_unchanged(
    candidate: Option<&lifecycle::ReuseCandidate>,
    _profile: &str,
) -> bool {
    match candidate {
        Some(candidate) => candidate.unchanged().await,
        None => false,
    }
}

fn exit_on_preflight(
    json: bool,
    profile: &str,
    err: CliError,
    generation: Option<&generation::Evidence>,
) -> Result<(), CliError> {
    let (code, message) = classify_preflight_error(&err);
    let unknown = generation::Evidence::compare(resolve_host_build_info(), None, false);
    print_auto_setup_failure(
        json,
        code,
        &message,
        failure_disposition(&err, DaemonDisposition::UnresponsiveLocal),
        Some(profile),
        generation.unwrap_or(&unknown),
    )?;
    process::exit(EXIT_PREFLIGHT_FAILED);
}

fn classify_preflight_error(err: &CliError) -> (&'static str, String) {
    if let CliError::IdentityRejected { status } = err {
        return (
            "token_invalid",
            format!("identity probe rejected credential (HTTP {status})"),
        );
    }
    if let CliError::Core(chanvoy_core::CoreError::Api { status, .. }) = err {
        let code = match status.as_u16() {
            401 => "token_invalid",
            403 => "bot_not_in_team",
            404 => "team_missing",
            _ => "preflight_failed",
        };
        return (
            code,
            doctor_provider_error_summary(match err {
                CliError::Core(core) => core,
                _ => unreachable!(),
            })
            .1,
        );
    }
    ("preflight_failed", err.to_string())
}

fn merge_forward_for_refresh(mut desired: Profile, existing: &Profile) -> Profile {
    // Non-env-owned fields survive refresh to avoid wiping operator-configured state
    // (monitored_channels, IPC config, env_file). Env-owned fields come from `desired`.
    desired.monitored_channels = existing.monitored_channels.clone();
    desired.ipc = existing.ipc.clone();
    if desired.env_file.is_none() && existing.env_file.is_some() {
        desired.env_file = existing.env_file.clone();
    }
    // PER-035: reduction policy is flag-owned but sticky. Omitting
    // `--reduce-profile` on a refresh (desired.reduce == None) preserves
    // any previously-configured policy; passing the flag carries the new
    // value forward and is surfaced as a refresh diff. (Removing a
    // policy is YAGNI — no `--no-reduce` today; rewrite the profile or
    // edit the TOML.)
    if desired.reduce.is_none() {
        desired.reduce = existing.reduce.clone();
    }
    desired
}

fn print_auto_setup_failure(
    json: bool,
    code: &str,
    message: &str,
    disposition: DaemonDisposition,
    profile: Option<&str>,
    generation: &generation::Evidence,
) -> Result<(), CliError> {
    if json {
        let mut report = serde_json::to_value(generation)?;
        let object = report.as_object_mut().expect("generation object");
        object.extend(
            serde_json::json!({"profile_name": profile, "error_code": code,
            "message": message, "daemon_disposition": disposition, "observation_ready": null})
            .as_object()
            .unwrap()
            .clone(),
        );
        println!("{}", profile_diagnostics::pretty(&report)?);
    } else {
        eprintln!("{}: {code}: {message}", disposition.label());
    }
    Ok(())
}

fn print_identity_drift_error(
    json: bool,
    profile: &str,
    diff: &[ProfileFieldDiff],
) -> Result<(), CliError> {
    if json {
        let mut report = serde_json::to_value(generation::Evidence::compare(
            resolve_host_build_info(),
            None,
            false,
        ))?;
        report.as_object_mut().unwrap().extend(serde_json::json!({
                "profile_name": profile,
                "error_code": "identity_drift",
                "daemon_disposition": "identity-refused",
                "observation_ready": null,
                "message": "persisted profile identity does not match env-derived identity; refusing silent refresh",
                "drift": diff,
                "recovery": "resolve the mismatch (correct the env, or rename/remove the persisted profile), then re-run auto-setup",
            }).as_object().unwrap().clone());
        println!("{}", profile_diagnostics::pretty(&report)?);
    } else {
        eprintln!("identity_drift: persisted profile identity does not match env-derived identity");
        for field in diff {
            eprintln!(
                "  * {}: persisted={} env={}",
                field.field, field.from, field.to
            );
        }
        eprintln!(
            "recovery: resolve the mismatch (correct the env, or rename/remove the persisted profile), then re-run auto-setup"
        );
    }
    Ok(())
}

fn build_desired_profile_from_env(
    profile_override: Option<&str>,
    reduce_profile: Option<&str>,
) -> Result<Profile, CliError> {
    let role = required_env("LANYTE_AGENT_ROLE")?;
    let scope = required_env("LANYTE_AGENT_SCOPE")?;
    let server_url = required_env("LANYTE_MM_URL")?;
    // Precedence: explicit --profile flag > CHANVOY_PROFILE env > canonical
    // `<role>-<scope>` derived from sourced identity. PER-012 / entarch:
    // synthesizing a bare `<role>` here would undercut the resolver fix
    // every time auto-setup runs, since the materialized profile name
    // would not match the canonical resolution target.
    let name = profile_override
        .map(ToString::to_string)
        .or_else(|| env_var_nonempty("CHANVOY_PROFILE"))
        .unwrap_or_else(|| format!("{role}-{scope}"));
    let team_name = derive_team_name(&scope);

    let profile = Profile {
        name,
        role,
        scope,
        provider: Provider::Mattermost,
        bot_username: String::new(),
        team_name,
        server_url,
        env_name: env_var_nonempty("CHANVOY_TOKEN_ENV_NAME")
            .unwrap_or_else(|| "LANYTE_MM_TOKEN".to_string()),
        env_file: None,
        credential_mode: CredentialMode::EnvName,
        capability_class: CapabilityClass::Standard,
        monitored_channels: Vec::new(),
        ipc: None,
        // PER-035: reduction policy from the `--reduce-profile` flag.
        // The scope marker is `team_name` (derived above from scope), so
        // no second field is needed. None ⇒ no reduction (today's
        // behavior); on a refresh, a None here is merge-forward-preserved
        // from the existing profile so omitting the flag never wipes a
        // configured policy.
        reduce: reduce_profile.map(|name| chanvoy_core::ReducePolicy {
            use_profile: name.to_string(),
        }),
    };
    validate_profile_create_args(&profile)?;
    // Missing credential is an env-input problem (exit 2), not a remote preflight
    // failure (exit 3). Probe token availability here so the exit table matches
    // the brief contract.
    check_token_available(&profile)?;
    Ok(profile)
}

/// Probe the configured credential source for the token without returning its value.
/// Missing / empty credential maps to `CliError::Bootstrap` so the caller exits as
/// env-input (EXIT_ENV_INPUT). Other load errors (e.g., unreadable env_file) also
/// map here since they are local contract failures.
fn check_token_available(profile: &Profile) -> Result<(), CliError> {
    load_token(profile).map(|_| ()).map_err(|err| {
        CliError::Bootstrap(format!("token unavailable via {}: {err}", profile.env_name))
    })
}

async fn validate_and_finalize_profile(
    mut profile: Profile,
) -> Result<(Profile, Identity), CliError> {
    let token = load_token(&profile)?;
    let client = MattermostClient::new(&profile, token)?;
    let identity = parent_identity(&client, &profile.name, None).await?;
    validate_parent_team(&client, &profile.name, false).await?;
    profile.bot_username = identity.username.clone();
    Ok((profile, identity))
}

/// CHAN-TASK-001: parent-side identity validation for `daemon start`.
///
/// Sibling of [`validate_and_finalize_profile`], with one deliberate
/// difference: this one is **read-only with respect to the profile**. Where
/// auto-setup's variant adopts the `whoami` username into the profile it is
/// about to persist, `daemon start` treats the persisted `bot_username` as
/// the expectation and fails closed when the live credential disagrees.
/// Silently rewriting it here would let a mis-sourced token quietly rebind a
/// profile to a different bot — and would also break the handoff, since the
/// child recomputes `profile_fingerprint` from the on-disk profile.
///
/// An empty persisted `bot_username` (profile created without validation) is
/// not a mismatch: there is nothing to disagree with. It stays empty; only
/// `auto-setup` fills it in.
async fn validate_persisted_profile_identity(profile: &Profile) -> Result<Identity, CliError> {
    validate_profile_for_launch(profile, None).await
}

async fn validate_profile_for_launch(
    profile: &Profile,
    restart_deadline: Option<tokio::time::Instant>,
) -> Result<Identity, CliError> {
    let token = load_token(profile)?;
    let client = MattermostClient::new(profile, token)?;
    let identity = restart_validation_phase(
        restart_deadline,
        "parent identity",
        parent_identity(&client, &profile.name, restart_deadline),
    )
    .await?;
    if !profile.bot_username.is_empty() && identity.username != profile.bot_username {
        return Err(CliError::ParentIdentityMismatch);
    }
    restart_validation_phase(
        restart_deadline,
        "parent team access",
        validate_parent_team(&client, &profile.name, restart_deadline.is_some()),
    )
    .await?;
    Ok(identity)
}

async fn restart_validation_phase<T>(
    deadline: Option<tokio::time::Instant>,
    phase: &str,
    future: impl std::future::Future<Output = Result<T, CliError>>,
) -> Result<T, CliError> {
    let Some(deadline) = deadline else {
        return future.await;
    };
    // Tokio can poll an immediately ready future even after its deadline.
    if tokio::time::Instant::now() < deadline {
        match tokio::time::timeout_at(deadline, future).await {
            Ok(Err(error)) => return Err(error),
            Ok(Ok(value)) if tokio::time::Instant::now() < deadline => return Ok(value),
            _ => {}
        }
    }
    Err(CliError::Bootstrap(format!(
        "{phase} budget exhausted; no stop attempted"
    )))
}

// Leave a full team probe and at least a second for retirement. The
// same deadline governs v1 retirement and launch. Legacy stop and startup
// retain their own windows once preflight succeeds.
const RESTART_RETIREMENT_RESERVE: std::time::Duration = std::time::Duration::from_secs(1);
const RESTART_BACKOFF: std::time::Duration = std::time::Duration::from_millis(100);

async fn restart_retry_fits(deadline: tokio::time::Instant) -> bool {
    let required = startup::IDENTITY_BUDGET + startup::TEAM_BUDGET + RESTART_RETIREMENT_RESERVE;
    let wake = tokio::time::Instant::now() + RESTART_BACKOFF;
    if wake + required > deadline {
        return false;
    }
    tokio::time::sleep_until(wake).await;
    // A delayed wake must not spend the time reserved for later phases.
    tokio::time::Instant::now() + required <= deadline
}

async fn parent_identity(
    client: &MattermostClient,
    profile: &str,
    restart_deadline: Option<tokio::time::Instant>,
) -> Result<Identity, CliError> {
    let probe = || {
        startup::bounded(
            StartupPhase::ParentIdentity,
            profile,
            startup::IDENTITY_BUDGET,
            client.whoami(),
            startup::classify_core_error,
        )
    };
    let result = match (probe().await, restart_deadline) {
        (Err(failure), Some(deadline))
            if failure.outcome == StartupOutcome::Timeout && restart_retry_fits(deadline).await =>
        {
            probe().await
        }
        (result, _) => result,
    };
    match result {
        Ok(identity) => Ok(identity),
        Err(failure)
            if restart_deadline.is_some() && failure.outcome == StartupOutcome::Timeout =>
        {
            Err(CliError::Bootstrap(
                "parent identity probe timed out; credential refusal unproven; no stop attempted"
                    .into(),
            ))
        }
        Err(failure) => match failure.into_cause() {
            Some(chanvoy_core::CoreError::Api { status, .. })
                if matches!(status.as_u16(), 401 | 403) =>
            {
                Err(CliError::IdentityRejected {
                    status: status.as_u16(),
                })
            }
            Some(error) => Err(CliError::Bootstrap(doctor_provider_error_summary(&error).1)),
            None => Err(CliError::Bootstrap(
                "parent identity probe timed out; credential refusal unproven".into(),
            )),
        },
    }
}

async fn validate_parent_team(
    client: &MattermostClient,
    profile: &str,
    restarting: bool,
) -> Result<(), CliError> {
    match startup::bounded(
        StartupPhase::ParentTeam,
        profile,
        startup::TEAM_BUDGET,
        client.validate_team_access(),
        startup::classify_core_error,
    )
    .await
    {
        Ok(()) => Ok(()),
        Err(failure) => match failure.into_cause() {
            // Preserve endpoint status provenance while removing the provider body.
            Some(chanvoy_core::CoreError::Api { status, .. }) => {
                Err(chanvoy_core::CoreError::Api {
                    status,
                    message: "startup team-access probe failed".into(),
                }
                .into())
            }
            Some(error) => Err(CliError::Bootstrap(doctor_provider_error_summary(&error).1)),
            None if restarting => Err(CliError::Bootstrap(
                "parent team-access probe timed out; no stop attempted".into(),
            )),
            None => Err(CliError::Bootstrap(
                "parent team-access probe timed out".into(),
            )),
        },
    }
}

async fn within_health_budget<T>(
    deadline: tokio::time::Instant,
    future: impl std::future::Future<Output = Result<T, CliError>>,
) -> Result<T, CliError> {
    tokio::time::timeout_at(deadline, future)
        .await
        .map_err(|_| {
            CliError::Bootstrap(
                "health assessment budget exhausted; credential refusal unproven".into(),
            )
        })?
}

fn failure_disposition(error: &CliError, fallback: DaemonDisposition) -> DaemonDisposition {
    match error {
        CliError::IdentityRejected { .. }
        | CliError::ParentIdentityMismatch
        | CliError::Core(chanvoy_core::CoreError::ProfileIdentityMismatch { .. }) => {
            DaemonDisposition::IdentityRefused
        }
        CliError::DaemonAssessment { disposition, .. } => *disposition,
        _ => fallback,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DaemonReuseDecision {
    Reuse,
    PreserveDegraded,
    RestartOwnable,
    RefuseForeign,
}

fn daemon_reuse_decision(status: &DaemonStatus, cli_username: &str) -> DaemonReuseDecision {
    match daemon_assessment::status_disposition(status, cli_username) {
        DaemonDisposition::Healthy => DaemonReuseDecision::Reuse,
        DaemonDisposition::DegradedRemote => DaemonReuseDecision::PreserveDegraded,
        DaemonDisposition::IdentityRefused
            if status.remote_probe
                == Some(chanvoy_core::recovery::RemoteProbeOutcome::Verified)
                && status.mattermost_username != cli_username
                && !status.mattermost_identity_drift.unwrap_or(false) =>
        {
            DaemonReuseDecision::RefuseForeign
        }
        _ => DaemonReuseDecision::RestartOwnable,
    }
}

struct DaemonLaunch {
    state: DaemonState,
    assessment: daemon_assessment::Assessment,
}

fn resolved_socket_path_for_profile(profile_name: &str) -> PathBuf {
    chanvoy_core::runtime::RuntimeBinding::resolve_profile(profile_name)
        .ok()
        .flatten()
        .map(|binding| binding.socket_path().to_path_buf())
        .unwrap_or_else(|| socket_path_for_profile(profile_name))
}

fn print_start_assessment(
    json: bool,
    profile: &Profile,
    assessment: &daemon_assessment::Assessment,
    action: &str,
) -> Result<(), CliError> {
    let mut receipt = serde_json::to_value(ProfileStatus {
        profile_name: profile.name.clone(),
        role: profile.role.clone(),
        scope: profile.scope.clone(),
        provider: profile.provider.clone(),
        bot_username: profile.bot_username.clone(),
        server_url: profile.server_url.clone(),
        socket_path: resolved_socket_path_for_profile(&profile.name),
    })?;
    receipt["daemon_disposition"] = serde_json::to_value(assessment.disposition)?;
    receipt["observation_ready"] = serde_json::to_value(assessment.observation_ready)?;
    if json {
        println!("{}", profile_diagnostics::pretty(&receipt)?);
    } else {
        println!(
            "daemon {action} for profile {}: {}; observation_ready={}",
            profile.name,
            assessment.disposition.label(),
            assessment
                .observation_ready
                .map(|r| r.to_string())
                .unwrap_or_else(|| "unknown".into())
        );
    }
    Ok(())
}

fn print_restart_assessment(
    json: bool,
    profile: &Profile,
    assessment: &daemon_assessment::Assessment,
    predecessor: Option<generation::Evidence>,
    cycled: bool,
) -> Result<(), CliError> {
    let mut generation = generation_from_assessment(assessment);
    if let Some(prior) = predecessor {
        let confirmed = cycled && generation.generation_match == Some(true);
        generation = generation.refreshed(prior, false, false, confirmed);
    }
    let mut receipt = serde_json::to_value(ProfileStatus {
        profile_name: profile.name.clone(),
        role: profile.role.clone(),
        scope: profile.scope.clone(),
        provider: profile.provider.clone(),
        bot_username: profile.bot_username.clone(),
        server_url: profile.server_url.clone(),
        socket_path: resolved_socket_path_for_profile(&profile.name),
    })?;
    receipt["daemon_disposition"] = serde_json::to_value(assessment.disposition)?;
    receipt["observation_ready"] = serde_json::to_value(assessment.observation_ready)?;
    receipt["restarted"] = serde_json::Value::Bool(cycled);
    receipt["cycled"] = serde_json::Value::Bool(cycled);
    receipt["completion_only"] = serde_json::Value::Bool(false);
    receipt["generation"] = serde_json::to_value(&generation)?;
    if json {
        println!("{}", profile_diagnostics::pretty(&receipt)?);
    } else {
        let action = if cycled { "restarted" } else { "started" };
        println!(
            "daemon {action} for profile {}: {}; observation_ready={}; cycled={cycled}",
            profile.name,
            assessment.disposition.label(),
            assessment
                .observation_ready
                .map(|r| r.to_string())
                .unwrap_or_else(|| "unknown".into())
        );
    }
    Ok(())
}

fn print_restart_completion_only(
    json: bool,
    profile: &Profile,
    predecessor: Option<generation::Evidence>,
) -> Result<(), CliError> {
    let mut generation = generation::Evidence::compare(resolve_host_build_info(), None, false);
    if let Some(prior) = predecessor {
        generation = generation.refreshed(prior, false, false, false);
    }
    let mut receipt = serde_json::to_value(ProfileStatus {
        profile_name: profile.name.clone(),
        role: profile.role.clone(),
        scope: profile.scope.clone(),
        provider: profile.provider.clone(),
        bot_username: profile.bot_username.clone(),
        server_url: profile.server_url.clone(),
        socket_path: socket_path_for_profile(&profile.name),
    })?;
    receipt["daemon_disposition"] = serde_json::to_value(DaemonDisposition::UnresponsiveLocal)?;
    receipt["observation_ready"] = serde_json::Value::Bool(false);
    receipt["restarted"] = serde_json::Value::Bool(false);
    receipt["cycled"] = serde_json::Value::Bool(false);
    receipt["completion_only"] = serde_json::Value::Bool(true);
    receipt["generation"] = serde_json::to_value(&generation)?;
    if json {
        println!("{}", profile_diagnostics::pretty(&receipt)?);
    } else {
        println!(
            "daemon retirement completed for profile {} without launching a successor (cycled=false)",
            profile.name
        );
    }
    Ok(())
}

fn print_start_failure(
    json: bool,
    profile: &Profile,
    disposition: DaemonDisposition,
    error: &CliError,
) -> Result<(), CliError> {
    if json {
        println!(
            "{}",
            profile_diagnostics::pretty(&serde_json::json!({
                "profile_name":profile.name,"daemon_disposition":disposition,"observation_ready":null,"error":match error { CliError::Core(core) => doctor_provider_error_summary(core).1, _ => error.to_string() }
            }))?
        );
    } else {
        eprintln!("daemon disposition: {}", disposition.label());
    }
    Ok(())
}

fn daemon_ws_degraded(status: &DaemonStatus) -> bool {
    current_ws_observation_degraded(
        status.ws_connection_state,
        status.ws_last_error.as_deref(),
        status.ws_reconnect_count,
        status.health,
        status.ws_suspected_gap,
        status.ws_catchup_in_flight,
        status.ws_observation_admission_closed,
    )
}

async fn ensure_daemon_running(
    profile: &Profile,
    identity: &Identity,
    deadline: tokio::time::Instant,
) -> Result<DaemonLaunch, CliError> {
    let assessment = daemon_assessment::assess_until(profile, deadline).await;
    ensure_daemon_running_assessed(profile, identity, assessment, deadline).await
}

async fn ensure_daemon_running_assessed(
    profile: &Profile,
    identity: &Identity,
    assessment: daemon_assessment::Assessment,
    deadline: tokio::time::Instant,
) -> Result<DaemonLaunch, CliError> {
    if let Some(status) = &assessment.status {
        if daemon_reuse_decision(status, &identity.username) == DaemonReuseDecision::RefuseForeign {
            return Err(CliError::DaemonAssessment {
                disposition: DaemonDisposition::IdentityRefused,
                detail: "daemon's observed identity belongs to another profile; state retained"
                    .into(),
            });
        }
    }
    if assessment.disposition.successful() {
        return Ok(DaemonLaunch {
            state: DaemonState::AlreadyRunning,
            assessment,
        });
    }
    // Only validated caller identity plus independent process/runtime proof
    // permits replacement. Remote uncertainty never reaches this transition.
    if !profile.bot_username.is_empty() && identity.username != profile.bot_username {
        return Err(CliError::DaemonAssessment {
            disposition: DaemonDisposition::IdentityRefused,
            detail: "parent identity does not match the persisted profile".into(),
        });
    }
    if let Err(error) = stop_daemon_if_present(&profile.name).await {
        return Err(CliError::DaemonAssessment {
            disposition: assessment.disposition,
            detail: error.to_string(),
        });
    }
    spawn_durable_daemon(profile, identity, &profile.name).await?;
    let assessment = daemon_assessment::assess_until(profile, deadline).await;
    if !assessment.disposition.successful() {
        return Err(CliError::DaemonAssessment {
            disposition: assessment.disposition,
            detail: "newly started daemon did not establish usable local identity; state retained"
                .into(),
        });
    }
    Ok(DaemonLaunch {
        state: DaemonState::Started,
        assessment,
    })
}

/// CHAN-TASK-001: the **single** durable background-start primitive.
///
/// Both background entry points — `auto-setup` (via
/// [`ensure_daemon_running`]) and `daemon start` (via [`handle_daemon`]) —
/// route through here. Before this converged, `daemon start` had its own
/// spawn implementation that wrote no bootstrap handoff and never called
/// `setsid()`; under Codex (and any sandbox whose tool-execution boundary
/// tears down the invocation's process group) that daemon could answer the
/// post-spawn ping inside the approved command and then be gone by the next
/// independent invocation, which saw `Daemon(NotRunning)`. Keeping exactly
/// one copy of the bootstrap + detach sequence is what makes that class of
/// divergence structurally impossible to reintroduce.
///
/// The caller owns everything *around* the spawn — health checks, stopping a
/// stale/unhealthy predecessor, and all profile-management semantics
/// (`auto-setup` creates/refreshes profiles and moves the active marker only
/// with `--activate`;
/// `daemon start` deliberately does none of that). This helper owns only:
///
/// 1. nonce generation;
/// 2. the PER-014 bootstrap-state handoff write;
/// 3. the detached (`setsid`) `daemon serve` spawn with null stdio;
/// 4. bounded UDS readiness polling;
/// 5. early-child-exit classification; and
/// 6. **terminal failure semantics** — a spawn reported as failed performs
///    terminal cleanup once termination is *confirmed*, and escalates loudly
///    with state preserved when it cannot be (see [`finalize_failed_spawn`]).
///
/// `profile` must be the profile **as persisted on disk**: the daemon child
/// reloads it and recomputes `profile_fingerprint` over it, so handing in a
/// locally-modified copy (e.g. one with `bot_username` filled in from a fresh
/// `whoami` that was never stored) makes the child reject the handoff.
///
/// Returns the readiness `ProfileStatus` from the ping that proved the new
/// daemon is listening, so callers can report it without a second RPC.
async fn spawn_durable_daemon(
    profile: &Profile,
    identity: &Identity,
    profile_name: &str,
) -> Result<ProfileStatus, CliError> {
    if let Some((authority, config_root, namespace)) =
        observe_v1_namespace(profile_name).map_err(DaemonError::from)?
    {
        if authority
            .read_record(&namespace)
            .map_err(DaemonError::from)?
            .is_some()
        {
            let operation = authority
                .try_operation(&namespace)
                .map_err(DaemonError::from)?;
            let deadline = std::time::Instant::now() + SPAWN_READY_DEADLINE;
            launch_v1_under_operation(
                authority,
                operation,
                config_root,
                namespace,
                profile,
                identity,
                deadline,
            )
            .await?;
            return ping(profile_name).await.map_err(CliError::from);
        }
    }
    spawn_durable_daemon_with(profile, identity, profile_name, |cmd| cmd.spawn()).await
}

async fn spawn_durable_daemon_with(
    profile: &Profile,
    identity: &Identity,
    profile_name: &str,
    spawn: impl FnOnce(&mut Command) -> std::io::Result<tokio::process::Child>,
) -> Result<ProfileStatus, CliError> {
    // PER-014: write the bootstrap-state file co-located with the spawn.
    // Site discipline by structural placement — only this helper emits a
    // bootstrap file, so non-daemon-spawn paths (`profile create`) cannot
    // produce one by construction. Daemon child reads, validates
    // (freshness + profile_fingerprint + nonce-env match + username match),
    // consumes-and-deletes, then binds without calling whoami for its own
    // identity. (A `[reduce]` profile's family whoami is a separate child-side
    // call this handoff does not yet cover — see the note in `handle_daemon`.)
    let nonce = chanvoy_core::generate_nonce();
    let bootstrap = chanvoy_core::build_bootstrap_state(
        profile,
        identity.id.as_str(),
        nonce.as_str(),
        std::process::id(),
    )
    .map_err(|err| CliError::Bootstrap(format!("build bootstrap state: {err}")))?;
    chanvoy_core::write_bootstrap_state(&bootstrap).map_err(|err| match err {
        chanvoy_core::BootstrapError::HandoffUnconfirmed { .. } => CliError::DaemonAssessment {
            disposition: DaemonDisposition::UnresponsiveLocal,
            detail: err.to_string(),
        },
        _ => CliError::Bootstrap("write bootstrap state failed; runtime state retained".into()),
    })?;

    let exe = std::env::current_exe()?;
    let mut cmd = Command::new(exe);
    cmd.arg("--profile")
        .arg(profile_name)
        .arg("daemon")
        .arg("serve")
        .env(chanvoy_core::BOOTSTRAP_NONCE_ENV, &nonce)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    detach_into_new_session(&mut cmd);
    // Keep the `Child` handle for the readiness loop. `setsid()` changes the
    // child's session, not its parentage: it stays our direct child until
    // this CLI exits, so `try_wait()` is a reliable "did startup fail?"
    // signal for the whole poll. Dropping the handle afterwards does not
    // signal the child (`kill_on_drop` is off by default).
    let mut child = spawn(&mut cmd)?;
    // Capture the pid *now*. Tokio's `Child::id()` returns `None` once the
    // child has been polled to completion, so reading it after `try_wait()`
    // observes an exit yields `None` in exactly the case where residue cleanup
    // matters most: the daemon binds its socket and writes its pid file before
    // several fallible startup steps (attention-state load, token/WS setup), so
    // an exit there leaves owned pid + socket files on disk. devrev P1 on rev 2.
    let child_pid = child.id();
    await_spawn_readiness(profile_name, &mut child, child_pid, &nonce).await
}

/// Kept separate so a harness-owned child can exercise genuine readiness expiry
/// independently of the daemon's earlier identity-phase deadline.
async fn await_spawn_readiness(
    profile_name: &str,
    child: &mut tokio::process::Child,
    child_pid: Option<u32>,
    nonce: &str,
) -> Result<ProfileStatus, CliError> {
    await_spawn_readiness_with(
        profile_name,
        child,
        child_pid,
        nonce,
        ReadinessBudget::normal(),
        || {},
    )
    .await
}

#[derive(Clone, Copy)]
struct ReadinessBudget {
    window: std::time::Duration,
    probe: std::time::Duration,
    interval: std::time::Duration,
    attempts: usize,
}

impl ReadinessBudget {
    fn normal() -> Self {
        Self {
            window: SPAWN_READY_DEADLINE,
            probe: POST_SPAWN_PING_TIMEOUT,
            interval: std::time::Duration::from_millis(250),
            attempts: 40,
        }
    }
}

async fn await_spawn_readiness_with(
    profile_name: &str,
    child: &mut tokio::process::Child,
    child_pid: Option<u32>,
    nonce: &str,
    budget: ReadinessBudget,
    mut observe_attempt: impl FnMut(),
) -> Result<ProfileStatus, CliError> {
    // Each per-iteration `ping()` is bounded the same way as the
    // pre-spawn health check, for the same reason: a freshly spawned
    // daemon could wedge during startup (deadlocked WebSocket init,
    // stuck dependency probe) and leave us polling a ping that never
    // returns. The nominal window and attempt count are independent bounds; the
    // last iteration and final probe retain their documented margins.
    let spawn_ready_deadline = std::time::Instant::now() + budget.window;
    let mut diagnostic =
        startup::Diagnostic::begin(StartupPhase::ChildReadiness, profile_name, budget.window);
    for _ in 0..budget.attempts {
        if std::time::Instant::now() >= spawn_ready_deadline {
            break;
        }
        observe_attempt();
        let ping_outcome = tokio::time::timeout(budget.probe, ping(profile_name)).await;
        if let Ok(Ok(health)) = ping_outcome {
            diagnostic.finish(StartupOutcome::Success);
            return Ok(health);
        }
        // Ping order matters: a child that became ready and then exited
        // still counts as "started" above. Only an exit observed while the
        // socket is unreachable is a startup failure.
        if let Some(exit) = child.try_wait()? {
            diagnostic.finish(StartupOutcome::OtherError);
            return Err(
                finalize_failed_spawn(profile_name, child, child_pid, Some(exit), nonce).await,
            );
        }
        tokio::time::sleep(budget.interval).await;
    }
    // Deadline expired. One last probe closes the race where the daemon became
    // ready between the final poll and the deadline check; anything else is a
    // failed spawn, and a failed spawn must be terminal.
    diagnostic.finish(StartupOutcome::Timeout);
    observe_attempt();
    if let Ok(health) = startup::bounded(
        StartupPhase::FinalReadinessProbe,
        profile_name,
        budget.probe,
        ping(profile_name),
        |_| StartupOutcome::LocalUnconfirmed,
    )
    .await
    {
        return Ok(health);
    }
    Err(finalize_failed_spawn(profile_name, child, child_pid, None, nonce).await)
}

/// Make a failed spawn terminal, then classify it.
///
/// devrev P1 on the CHAN-TASK-001 reviewset: the readiness-timeout path
/// returned an error while the owned child was still alive. Because that child
/// may not have written its pid or socket yet, the next `daemon start` sees no
/// socket, `stop_daemon_if_present` short-circuits, and a second child is
/// spawned — recreating exactly the two-daemons-one-profile condition the
/// lifecycle code exists to prevent. Leaving the bootstrap handoff in place
/// does not make it safe either: the retry overwrites the handoff and nonce
/// while the first child is still live. And a daemon that becomes ready
/// *after* the caller was told the start failed is its own hazard — the
/// operator's next action is based on a receipt that has since gone stale.
///
/// `already_exited` carries the status when the poll loop observed the child
/// die on its own; `None` means it is still running and must be killed.
///
/// **The guarantee, stated precisely**: when termination is *confirmed* —
/// either the child exited on its own or `kill()` reaped it — this function
/// the owned child is no longer alive. Cleanup additionally requires matching
/// handoff/runtime identity and positive socket absence; an unconfirmed cleanup
/// is reported separately with remaining state retained. When
/// termination cannot be confirmed, it does **not** silently pretend
/// otherwise: it returns `TerminationUnconfirmed`, preserves the runtime state
/// for the operator, and says so in the diagnostic. A child may still be alive
/// on that path; that is the honest outcome, not a leak the caller can ignore.
///
/// Residue cleanup is scoped to *this* child: the pid file (and its socket)
/// are removed only when the pid file names the pid we own. Anything else on
/// that path belongs to a different process and is not ours to delete — both
/// callers ran `stop_daemon_if_present` first, so a foreign pid here means
/// concurrent activity, not stale residue.
enum SpawnFailure {
    /// The child died on its own during startup.
    ChildExited(std::process::ExitStatus),
    /// The child was still running at the readiness deadline and we terminated
    /// it, confirmed. Distinct from `ChildExited` because the operator-facing
    /// meaning differs: "it crashed" points at the daemon's own startup, "it
    /// hung and we killed it" points at a blocked dependency — and reporting
    /// our own SIGKILL as the child's exit status would be actively misleading.
    WedgedAndTerminated,
    /// We tried to terminate a wedged child and could not confirm it died.
    /// Reported separately because the operator's next action differs and
    /// because claiming "terminated and reaped" here would be a lie — the
    /// invariant this code exists to establish is precisely the thing that
    /// failed. Residue is deliberately left in place: a process that may still
    /// be running owns its socket and pid file.
    TerminationUnconfirmed {
        pid: Option<u32>,
        detail: String,
    },
    CleanupUnconfirmed {
        pid: Option<u32>,
    },
}

async fn finalize_failed_spawn(
    profile_name: &str,
    child: &mut tokio::process::Child,
    child_pid: Option<u32>,
    already_exited: Option<std::process::ExitStatus>,
    nonce: &str,
) -> CliError {
    finalize_failed_spawn_with(
        profile_name,
        child_pid,
        nonce,
        startup::FINALIZATION_BUDGET,
        async {
            if let Some(status) = already_exited {
                return match child.try_wait() {
                    Ok(Some(_)) => Ok(SpawnFailure::ChildExited(status)),
                    _ => Err(()),
                };
            }
            match child.kill().await {
                Ok(()) => Ok(SpawnFailure::WedgedAndTerminated),
                Err(_) => match child.try_wait() {
                    Ok(Some(_)) => Ok(SpawnFailure::WedgedAndTerminated),
                    _ => Err(()),
                },
            }
        },
    )
    .await
}

async fn finalize_failed_spawn_with(
    profile_name: &str,
    child_pid: Option<u32>,
    nonce: &str,
    budget: std::time::Duration,
    finalize: impl std::future::Future<Output = Result<SpawnFailure, ()>>,
) -> CliError {
    let handoff_observation = observe_bootstrap_handoff(profile_name);
    let runtime = child_pid
        .ok_or_else(|| "child pid unavailable".to_string())
        .and_then(|pid| lifecycle::FailedChildRuntime::capture(profile_name, pid));
    // The owned handle, not an external PID probe, establishes termination.
    // A deadline may expire after a signal was sent: no second signal, no sweep.
    let finalized = startup::bounded(
        StartupPhase::ChildFinalization,
        profile_name,
        budget,
        finalize,
        |_| StartupOutcome::LocalUnconfirmed,
    )
    .await;
    let mut failure = match finalized {
        Ok(failure) => failure,
        Err(error) => SpawnFailure::TerminationUnconfirmed {
            pid: child_pid,
            detail: error.to_string(),
        },
    };
    if !matches!(failure, SpawnFailure::TerminationUnconfirmed { .. }) {
        // Each consumer proves its own nonce. Another parent's replacement
        // handoff is retained, even though our child is independently dead.
        let handoff =
            chanvoy_core::bootstrap::consume_bootstrap_state_if_owned(profile_name, nonce);
        let cleanup = if handoff == chanvoy_core::bootstrap::BootstrapCleanup::Unconfirmed {
            Err("handoff cleanup unconfirmed".to_string())
        } else {
            match runtime {
                Ok(runtime) => runtime.cleanup_after_exit().await,
                Err(error) => Err(error),
            }
        };
        if cleanup.is_err() {
            failure = SpawnFailure::CleanupUnconfirmed { pid: child_pid };
        }
    }
    daemon_child_startup_error(profile_name, failure, handoff_observation)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum HandoffObservation {
    Present,
    Absent,
    Unconfirmed,
}

fn observe_bootstrap_handoff(profile: &str) -> HandoffObservation {
    observe_handoff_path(&chanvoy_core::bootstrap_path_for_profile(profile))
}

fn observe_handoff_path(path: &Path) -> HandoffObservation {
    match std::fs::symlink_metadata(path) {
        Ok(_) => HandoffObservation::Present,
        Err(error) if error.kind() == ErrorKind::NotFound => HandoffObservation::Absent,
        Err(_) => HandoffObservation::Unconfirmed,
    }
}

/// Classify a background daemon that never reached readiness.
///
/// Pre-CHAN-TASK-001 both spawn paths collapsed every early exit into a bare
/// `Daemon(NotRunning(<socket>))`, which reads as "no daemon was ever
/// started" and sent operators hunting stale runtime files. The child's stdio
/// is null (a pipe would deadlock a long-lived daemon once its buffer filled,
/// and closing our end would SIGPIPE it), so the classification is built from
/// what the parent can observe without one: whether the child exited, with
/// what status, and the observed bootstrap path state. Path state cannot
/// establish successful consumption or identity validation.
///
/// Pure: `finalize_failed_spawn` owns the killing and sweeping, and passes
/// the handoff observation in because cleanup changes that evidence.
fn daemon_child_startup_error(
    profile_name: &str,
    failure: SpawnFailure,
    handoff: HandoffObservation,
) -> CliError {
    let observation = match handoff {
        HandoffObservation::Present => "bootstrap handoff path was present at finalization",
        HandoffObservation::Absent => "bootstrap handoff path was absent at finalization",
        HandoffObservation::Unconfirmed => {
            "bootstrap handoff path state was unconfirmed at finalization"
        }
    };
    let cleared = matches!(
        &failure,
        SpawnFailure::ChildExited(_) | SpawnFailure::WedgedAndTerminated
    );
    let detail = match failure {
        SpawnFailure::ChildExited(status) => format!(
            "background daemon exited on its own ({status}) before its socket answered, \
             it has been reaped and its startup residue cleared"
        ),
        SpawnFailure::WedgedAndTerminated => {
            ("background daemon was still not answering its socket at the end of the startup \
             budget; it was wedged during mandatory local startup, \
             so it has been terminated and reaped rather than left running unowned")
                .to_string()
        }
        SpawnFailure::CleanupUnconfirmed { pid } => format!(
            "background child death confirmed ({pid:?}); cleanup local-unconfirmed; \
             remaining runtime state retained, with no successor started"
        ),
        SpawnFailure::TerminationUnconfirmed { pid, detail } => {
            let which = match pid {
                Some(pid) => format!("pid {pid}"),
                None => "the child process".to_string(),
            };
            format!(
                "background daemon was wedged during startup and could not be confirmed \
                 terminated ({detail}); {which} may still be running, so its socket and pid \
                 file were left in place rather than deleted under a live process"
            )
        }
    };
    let guidance = if cleared {
        format!(
            "Run `RUST_LOG=info chanvoy --profile {profile_name} daemon serve` in a \
             foreground shell to see startup stages; use `RUST_LOG=debug` for more detail, \
             unset `RUST_LOG` to restore normal logging, and stop the foreground daemon with Ctrl-C"
        )
    } else {
        format!(
            "Observe retained state with `chanvoy --profile {profile_name} daemon status` \
             or `chanvoy --profile {profile_name} doctor`. Resolve possible predecessor \
             ownership/liveness and runtime uncertainty first; this receipt does not authorize \
             another startup"
        )
    };
    CliError::DaemonStartup {
        profile: profile_name.to_string(),
        detail: format!(
            "{detail}. {observation}; child identity resolution cannot be inferred from path state. {guidance}"
        ),
    }
}

/// Detach the spawned daemon into a new session so it survives the
/// termination of the spawning shell. Without this, the daemon stays in
/// the spawning shell's process group and session: when the shell exits
/// (or its controlling terminal closes), the daemon receives `SIGHUP`
/// and dies. Operators returning to a machine then find no running
/// daemon despite an earlier successful `auto-setup` — the
/// motivating failure mode for the detachment design.
///
/// `setsid(2)` makes the new process the leader of a new session and
/// process group with no controlling terminal. `SIGHUP` from the
/// parent's terminal close cannot reach it.
///
/// Mirrors the `pre_exec(|| { libc::setsid()... })` pattern used by
/// `sysprims-cli`'s own guard daemon. If sysprims later exposes a
/// public `detached_command()` primitive (tracked in the lanytehq /
/// sysprims memo at `.plans/memos/lanytehq/`), migrate to that.
#[cfg(unix)]
fn detach_into_new_session(cmd: &mut Command) {
    // tokio::process::Command exposes pre_exec directly on Unix — no
    // separate trait import needed.
    //
    // SAFETY: pre_exec runs in the post-fork child between fork() and
    // execve(). Only async-signal-safe operations are permitted here
    // (POSIX async-signal-safe list). `libc::setsid` is on that list.
    // The closure performs no allocation, no logging, no locking, no
    // Rust runtime operations — only the syscall and an io::Error
    // construction on failure (Error::last_os_error reads errno, also
    // async-signal-safe).
    unsafe {
        cmd.pre_exec(|| {
            if libc::setsid() == -1 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }
}

#[cfg(not(unix))]
fn detach_into_new_session(_cmd: &mut Command) {
    // chanvoy is Unix-only for v1; this stub exists so the call site
    // compiles cleanly under hypothetical non-Unix builds. PER-008D's
    // detachment story is Unix-shaped (setsid / process groups).
}

/// Stop only a revalidated predecessor and retain state unless death is confirmed.
async fn stop_daemon_if_present(profile: &str) -> Result<(), CliError> {
    if let Some((authority, _config_root, namespace)) =
        observe_v1_namespace(profile).map_err(DaemonError::from)?
    {
        if authority
            .read_record(&namespace)
            .map_err(DaemonError::from)?
            .is_some()
        {
            let operation = authority
                .try_operation(&namespace)
                .map_err(DaemonError::from)?;
            let Some(snapshot) = authority
                .read_record(&namespace)
                .map_err(DaemonError::from)?
            else {
                return Err(CliError::Bootstrap(
                    "runtime record disappeared under operation lock; state retained".into(),
                ));
            };
            let deadline = std::time::Instant::now() + daemon_assessment::OPERATION_BUDGET;
            match snapshot.record.phase {
                chanvoy_core::runtime::RuntimePhase::Exited => {
                    ensure_no_conflicting_v1_candidates(
                        &authority, &operation, &namespace, deadline,
                    )?;
                    return Ok(());
                }
                chanvoy_core::runtime::RuntimePhase::Running
                | chanvoy_core::runtime::RuntimePhase::Retiring => {
                    let _ = retire_and_reap_v1_under_operation(
                        authority, operation, snapshot, deadline,
                    )
                    .await?;
                    return Ok(());
                }
                chanvoy_core::runtime::RuntimePhase::Starting => {
                    return Err(CliError::Bootstrap(
                        "starting runtime record requires bootstrap reconciliation; state retained"
                            .into(),
                    ));
                }
            }
        }
    }
    lifecycle::stop(profile).await.map_err(CliError::Bootstrap)
}

fn observe_v1_namespace(
    profile: &str,
) -> Result<
    Option<(
        chanvoy_core::runtime::RuntimeAuthority,
        chanvoy_core::runtime::PathBytes,
        chanvoy_core::runtime::Namespace,
    )>,
    chanvoy_core::runtime::RuntimeError,
> {
    use chanvoy_core::runtime::{Namespace, PathBytes, RuntimeAuthority};
    let Some(authority) = RuntimeAuthority::observe()? else {
        return Ok(None);
    };
    let config_dir = chanvoy_core::default_chanvoy_config_dir();
    let canonical = match std::fs::canonicalize(&config_dir) {
        Ok(path) => PathBytes::from_path(&path)?,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    let namespace = Namespace::derive(authority.uid(), &canonical, profile)?;
    Ok(Some((authority, canonical, namespace)))
}

fn ensure_no_conflicting_v1_candidates(
    authority: &chanvoy_core::runtime::RuntimeAuthority,
    operation: &chanvoy_core::runtime::OperationLock,
    namespace: &chanvoy_core::runtime::Namespace,
    deadline: std::time::Instant,
) -> Result<(), CliError> {
    use chanvoy_core::runtime::{NativeCandidateKind, NativeInventory};
    let inventory = NativeInventory::scan_unreferenced(authority, operation, deadline)
        .map_err(DaemonError::from)?;
    for candidate in &inventory.candidates {
        match &candidate.kind {
            NativeCandidateKind::Legacy { .. } => {
                return Err(CliError::Bootstrap(
                    "legacy daemon candidate requires manual reconciliation; state retained".into(),
                ));
            }
            NativeCandidateKind::Managed(marker) if &marker.namespace == namespace => {
                return Err(CliError::Bootstrap(
                    "managed daemon candidate for namespace still present; state retained".into(),
                ));
            }
            NativeCandidateKind::Managed(_) => {}
        }
    }
    Ok(())
}

async fn retire_and_reap_v1_under_operation(
    authority: chanvoy_core::runtime::RuntimeAuthority,
    operation: chanvoy_core::runtime::OperationLock,
    snapshot: chanvoy_core::runtime::RecordSnapshot,
    deadline: std::time::Instant,
) -> Result<
    (
        chanvoy_core::runtime::RuntimeAuthority,
        chanvoy_core::runtime::OperationLock,
        chanvoy_core::runtime::RecordSnapshot,
        bool,
    ),
    CliError,
> {
    use chanvoy_core::runtime::{NativeInventory, RuntimePhase, SocketRoot};
    let completion_only = snapshot.record.phase == RuntimePhase::Retiring;
    let process = snapshot
        .record
        .process
        .as_ref()
        .ok_or_else(|| CliError::Bootstrap("runtime record missing process identity".into()))?
        .clone();
    if process.revalidate().is_err() {
        let inventory = NativeInventory::scan_unreferenced(&authority, &operation, deadline)
            .map_err(DaemonError::from)?;
        let exit = lifecycle::WholeProcessExit::confirm_already_exited(
            &process,
            &inventory,
            operation.namespace(),
        )
        .map_err(DaemonError::from)?;
        let _ = exit.process();
        let socket_root = SocketRoot::initialize().map_err(DaemonError::from)?;
        let exited = authority
            .reap_exited(&operation, &snapshot, &socket_root)
            .map_err(DaemonError::from)?;
        return Ok((authority, operation, exited, completion_only));
    }
    let mut retirement =
        managed_retire::ManagedRetirement::prepare(authority, operation, snapshot, deadline)
            .map_err(DaemonError::from)?;
    match retirement.request().await.map_err(DaemonError::from)? {
        managed_retire::RetirementReply::Accepted
        | managed_retire::RetirementReply::NoAcknowledgement => {
            let observed = retirement.observe_exit().await.map_err(DaemonError::from)?;
            let socket_root = SocketRoot::initialize().map_err(DaemonError::from)?;
            let (authority, operation, exited) = retirement
                .reap_exited(&observed, &socket_root)
                .map_err(DaemonError::from)?;
            Ok((authority, operation, exited, completion_only))
        }
        managed_retire::RetirementReply::Refused => {
            let detail = match retirement.last_refusal() {
                Some(refusal) => format!(
                    "daemon retirement refused ({}: {}; requests={}, slots={}, streams={}); state retained",
                    refusal.outcome, refusal.reason, refusal.requests, refusal.slots, refusal.streams
                ),
                None => "daemon retirement refused; state retained".into(),
            };
            Err(CliError::Bootstrap(detail))
        }
    }
}

async fn launch_v1_under_operation(
    authority: chanvoy_core::runtime::RuntimeAuthority,
    operation: chanvoy_core::runtime::OperationLock,
    config_root: chanvoy_core::runtime::PathBytes,
    namespace: chanvoy_core::runtime::Namespace,
    profile: &Profile,
    identity: &Identity,
    deadline: std::time::Instant,
) -> Result<chanvoy_core::runtime::RuntimeReadiness, CliError> {
    use chanvoy_core::runtime::{
        InstanceId, RuntimeBuildPin, RuntimePhase, RuntimeRecord, SocketRoot,
    };
    ensure_no_conflicting_v1_candidates(&authority, &operation, &namespace, deadline)?;
    let lease = authority
        .try_lifetime(&operation)
        .map_err(DaemonError::from)?;
    let starting = authority
        .create_starting(
            &operation,
            &lease,
            &RuntimeRecord {
                schema_version: 1,
                namespace,
                instance_uuid: InstanceId::new(),
                revision: 0,
                phase: RuntimePhase::Starting,
                uid: authority.uid(),
                config_root,
                profile: profile.name.clone(),
                process: None,
                socket: None,
                build: None,
                ready: false,
            },
        )
        .map_err(DaemonError::from)?;
    let socket_root = SocketRoot::initialize().map_err(DaemonError::from)?;
    let mut launch = managed_launch::ManagedLaunch::new(
        authority,
        operation,
        lease,
        starting,
        socket_root,
        deadline,
    )
    .map_err(DaemonError::from)?;
    launch.spawn(profile, identity).map_err(DaemonError::from)?;
    let host = resolve_host_build_info();
    let generation = RuntimeBuildPin {
        version: host.version,
        commit: host.commit,
        dirty: host.dirty,
    };
    let ready = launch
        .accept(&generation)
        .await
        .map_err(DaemonError::from)?;
    drop(launch);
    Ok(ready)
}

async fn handle_daemon_restart(profile: &str, json: bool) -> Result<(), CliError> {
    let deadline = daemon_assessment::deadline();
    let std_deadline = deadline.into_std();
    let profile_config = load_profile(profile)?;
    let predecessor_candidate = lifecycle::ReuseCandidate::capture(&profile_config.name).await;
    let existing = daemon_assessment::assess_until(&profile_config, deadline).await;
    if !profile_config.bot_username.is_empty() {
        if let Some(status) = &existing.status {
            if daemon_reuse_decision(status, &profile_config.bot_username)
                == DaemonReuseDecision::RefuseForeign
            {
                let error = CliError::DaemonAssessment {
                    disposition: DaemonDisposition::IdentityRefused,
                    detail: "daemon's observed identity belongs to another profile; state retained"
                        .into(),
                };
                print_start_failure(
                    json,
                    &profile_config,
                    DaemonDisposition::IdentityRefused,
                    &error,
                )?;
                return Err(error);
            }
        }
    }
    let had_predecessor = predecessor_candidate.is_some() || existing.status.is_some();
    let predecessor_generation = if had_predecessor {
        let mut observed = generation_from_assessment(&existing);
        if observed.generation_match.is_some()
            && !candidate_unchanged(predecessor_candidate.as_ref(), &profile_config.name).await
        {
            observed = observed.unconfirmed();
        }
        Some(observed)
    } else {
        None
    };
    let identity = match validate_profile_for_launch(&profile_config, Some(deadline)).await {
        Ok(identity) => identity,
        Err(error) => {
            print_start_failure(
                json,
                &profile_config,
                failure_disposition(&error, existing.disposition),
                &error,
            )?;
            return Err(error);
        }
    };
    if let Some(status) = &existing.status {
        if daemon_reuse_decision(status, &identity.username) == DaemonReuseDecision::RefuseForeign {
            let error = CliError::DaemonAssessment {
                disposition: DaemonDisposition::IdentityRefused,
                detail: "daemon's observed identity belongs to another profile; state retained"
                    .into(),
            };
            print_start_failure(
                json,
                &profile_config,
                DaemonDisposition::IdentityRefused,
                &error,
            )?;
            return Err(error);
        }
    }
    if let Some((authority, config_root, namespace)) =
        observe_v1_namespace(&profile_config.name).map_err(DaemonError::from)?
    {
        if authority
            .read_record(&namespace)
            .map_err(DaemonError::from)?
            .is_some()
        {
            let operation = authority
                .try_operation(&namespace)
                .map_err(DaemonError::from)?;
            let snapshot = authority
                .read_record(&namespace)
                .map_err(DaemonError::from)?
                .ok_or_else(|| {
                    CliError::Bootstrap(
                        "runtime record disappeared under operation lock; state retained".into(),
                    )
                })?;
            match snapshot.record.phase {
                chanvoy_core::runtime::RuntimePhase::Retiring => {
                    let (_authority, _operation, _exited, _) = retire_and_reap_v1_under_operation(
                        authority,
                        operation,
                        snapshot,
                        std_deadline,
                    )
                    .await?;
                    return print_restart_completion_only(
                        json,
                        &profile_config,
                        predecessor_generation,
                    );
                }
                chanvoy_core::runtime::RuntimePhase::Running => {
                    let (authority, operation, _exited, _) = retire_and_reap_v1_under_operation(
                        authority,
                        operation,
                        snapshot,
                        std_deadline,
                    )
                    .await?;
                    launch_v1_under_operation(
                        authority,
                        operation,
                        config_root,
                        namespace,
                        &profile_config,
                        &identity,
                        std_deadline,
                    )
                    .await?;
                    let assessment =
                        daemon_assessment::assess_until(&profile_config, deadline).await;
                    if !assessment.disposition.successful() {
                        let error = CliError::DaemonAssessment {
                            disposition: assessment.disposition,
                            detail: "newly restarted daemon did not establish usable local identity; state retained".into(),
                        };
                        print_start_failure(json, &profile_config, assessment.disposition, &error)?;
                        return Err(error);
                    }
                    return print_restart_assessment(
                        json,
                        &profile_config,
                        &assessment,
                        predecessor_generation,
                        true,
                    );
                }
                chanvoy_core::runtime::RuntimePhase::Exited => {
                    launch_v1_under_operation(
                        authority,
                        operation,
                        config_root,
                        namespace,
                        &profile_config,
                        &identity,
                        std_deadline,
                    )
                    .await?;
                    let assessment =
                        daemon_assessment::assess_until(&profile_config, deadline).await;
                    if !assessment.disposition.successful() {
                        let error = CliError::DaemonAssessment {
                            disposition: assessment.disposition,
                            detail: "newly started daemon did not establish usable local identity; state retained".into(),
                        };
                        print_start_failure(json, &profile_config, assessment.disposition, &error)?;
                        return Err(error);
                    }
                    return print_restart_assessment(
                        json,
                        &profile_config,
                        &assessment,
                        None,
                        false,
                    );
                }
                chanvoy_core::runtime::RuntimePhase::Starting => {
                    return Err(CliError::Bootstrap(
                        "starting runtime record requires bootstrap reconciliation; state retained"
                            .into(),
                    ));
                }
            }
        }
    }
    if let Err(error) = stop_daemon_if_present(&profile_config.name).await {
        let err = CliError::DaemonAssessment {
            disposition: existing.disposition,
            detail: error.to_string(),
        };
        print_start_failure(json, &profile_config, existing.disposition, &err)?;
        return Err(err);
    }
    if let Err(error) = spawn_durable_daemon(&profile_config, &identity, &profile_config.name).await
    {
        print_start_failure(
            json,
            &profile_config,
            failure_disposition(&error, DaemonDisposition::UnresponsiveLocal),
            &error,
        )?;
        return Err(error);
    }
    let assessment = daemon_assessment::assess_until(&profile_config, deadline).await;
    if !assessment.disposition.successful() {
        let error = CliError::DaemonAssessment {
            disposition: assessment.disposition,
            detail: "newly started daemon did not establish usable local identity; state retained"
                .into(),
        };
        print_start_failure(json, &profile_config, assessment.disposition, &error)?;
        return Err(error);
    }
    let cycled = predecessor_candidate
        .as_ref()
        .is_some_and(|candidate| candidate.terminated());
    print_restart_assessment(
        json,
        &profile_config,
        &assessment,
        predecessor_generation,
        cycled,
    )
}

/// Read the daemon's pid from the runtime-dir pid file. Returns None on any
/// read/parse error — the caller falls through to a bootstrap error in that
/// case, which surfaces EXIT_DAEMON_FAILED with a clear message.
fn read_daemon_pid_for_force_kill(profile: &str) -> Option<u32> {
    let pid_path = pid_path_for_profile(profile);
    // PER-036A / ADR-0016 classification: tool-owned numeric
    // process-management state (a pid in the chanvoy-created 0700 runtime
    // dir), NOT agent-critical context — exempt from the full safe-read
    // helper. But since this is only a force-kill fallback, cheaply guard
    // against a non-regular path: a planted FIFO here would otherwise block
    // the read. Anything non-regular is ignored, same as an absent file.
    if !std::fs::metadata(&pid_path)
        .map(|meta| meta.is_file())
        .unwrap_or(false)
    {
        return None;
    }
    std::fs::read_to_string(pid_path).ok()?.trim().parse().ok()
}

/// Check whether a pid is live without sending a signal (POSIX `kill(pid, 0)`).
/// EPERM means a live process under another account, which is not ours, so
/// only success counts. Pids outside the positive range are never live.
fn is_pid_alive(pid: u32) -> bool {
    let Ok(pid) = libc::pid_t::try_from(pid) else {
        return false;
    };
    // SAFETY: signal 0 performs only the existence and permission check.
    pid > 0 && unsafe { libc::kill(pid, 0) } == 0
}

/// Per-iteration ping budget on the post-spawn readiness poll. Shorter than
/// remote status budget because a healthy fresh daemon should answer quickly; a
/// slow ping during spawn polling signals "not ready yet, keep waiting"
/// rather than a wedged-daemon classification (that's what the outer
/// deadline handles).
const POST_SPAWN_PING_TIMEOUT: std::time::Duration = std::time::Duration::from_millis(750);
/// Total time budget for the post-spawn readiness loop. Bounds the worst-
/// case wait across all iterations independent of per-ping timing.
const SPAWN_READY_DEADLINE: std::time::Duration = std::time::Duration::from_secs(10);

#[derive(Debug, PartialEq, Eq)]
enum ProfileAction {
    Create,
    Refresh(Vec<ProfileFieldDiff>),
    Reuse,
    IdentityDrift(Vec<ProfileFieldDiff>),
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
struct ProfileFieldDiff {
    field: String,
    from: String,
    to: String,
}

fn decide_profile_action(desired: &Profile, existing: Option<&Profile>) -> ProfileAction {
    let Some(existing) = existing else {
        return ProfileAction::Create;
    };
    let identity_diff = identity_surface_diff(existing, desired);
    if !identity_diff.is_empty() {
        return ProfileAction::IdentityDrift(identity_diff);
    }
    let refreshable_diff = refreshable_profile_diff(existing, desired);
    if refreshable_diff.is_empty() {
        ProfileAction::Reuse
    } else {
        ProfileAction::Refresh(refreshable_diff)
    }
}

/// Fields that define WHO this profile is talking as and WHERE. Any change here must
/// hard-error (exit 5) — silent refresh would let one persisted attention state slide
/// across identities.
fn identity_surface_diff(from: &Profile, to: &Profile) -> Vec<ProfileFieldDiff> {
    let mut diff = Vec::new();
    push_if_diff(&mut diff, "role", &from.role, &to.role);
    push_if_diff(&mut diff, "scope", &from.scope, &to.scope);
    push_if_diff(&mut diff, "server_url", &from.server_url, &to.server_url);
    push_if_diff(&mut diff, "team_name", &from.team_name, &to.team_name);
    diff
}

/// Fields that are safely refreshable on env change.
fn refreshable_profile_diff(from: &Profile, to: &Profile) -> Vec<ProfileFieldDiff> {
    let mut diff = Vec::new();
    push_if_diff(&mut diff, "env_name", &from.env_name, &to.env_name);
    push_if_diff(
        &mut diff,
        "credential_mode",
        &format!("{:?}", from.credential_mode),
        &format!("{:?}", to.credential_mode),
    );
    push_if_diff(
        &mut diff,
        "capability_class",
        &format!("{:?}", from.capability_class),
        &format!("{:?}", to.capability_class),
    );
    // PER-035: a *changed* reduction policy is a visible refresh, never
    // an identity-drift hard-error (it does not change WHO the profile
    // authenticates as or WHERE its primary team is — only which family
    // identity outside-team writes defer to). Only diff when `to` (the
    // env/flag-derived desired) actually carries a policy: omitting the
    // flag leaves `to.reduce == None`, which merge-forward then restores
    // from `from`, so a no-flag refresh must not register a spurious
    // diff here.
    if to.reduce.is_some() && from.reduce != to.reduce {
        push_if_diff(
            &mut diff,
            "reduce.use_profile",
            from.reduce
                .as_ref()
                .map(|r| r.use_profile.as_str())
                .unwrap_or("(none)"),
            to.reduce
                .as_ref()
                .map(|r| r.use_profile.as_str())
                .unwrap_or("(none)"),
        );
    }
    // Excluded from all diffs: `name` (key), `bot_username` (derived from token),
    // `monitored_channels`, `ipc`, `env_file`, `provider` (pass through via merge-forward).
    diff
}

fn push_if_diff(diff: &mut Vec<ProfileFieldDiff>, field: &str, from: &str, to: &str) {
    if from != to {
        diff.push(ProfileFieldDiff {
            field: field.to_string(),
            from: from.to_string(),
            to: to.to_string(),
        });
    }
}

#[derive(Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
enum ProfileState {
    Created,
    Refreshed,
    Reused,
}

#[derive(Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
enum DaemonState {
    AlreadyRunning,
    Started,
}

#[derive(Debug, Clone, serde::Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum SeedOutcome {
    /// Cursor seeded to HEAD for a channel that had no stored anchor.
    Seeded { channel: String, post_id: String },
    /// Joined channel has no posts yet — explicitly left unseeded. Not a failure.
    UnseededEmptyChannel { channel: String },
    /// Seed attempt failed (membership enumeration error or per-channel HEAD fetch error).
    /// Flips overall report to degraded.
    Failed { channel: String, reason: String },
}

impl From<SeededChannelOutcome> for SeedOutcome {
    fn from(outcome: SeededChannelOutcome) -> Self {
        match outcome {
            SeededChannelOutcome::Seeded { channel, post_id } => {
                SeedOutcome::Seeded { channel, post_id }
            }
            SeededChannelOutcome::UnseededEmptyChannel { channel } => {
                SeedOutcome::UnseededEmptyChannel { channel }
            }
            SeededChannelOutcome::Failed { channel, reason } => {
                SeedOutcome::Failed { channel, reason }
            }
        }
    }
}

#[derive(Debug, serde::Serialize)]
struct AutoSetupReport {
    profile_name: String,
    bot_username: String,
    profile_state: ProfileState,
    daemon_state: DaemonState,
    daemon_disposition: DaemonDisposition,
    observation_ready: Option<bool>,
    is_active: bool,
    degraded: bool,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    refresh_diff: Vec<ProfileFieldDiff>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    seed_outcomes: Vec<SeedOutcome>,
    #[serde(flatten)]
    generation: generation::Evidence,
}

fn print_preserved_setup(
    json: bool,
    profile: &Profile,
    assessment: daemon_assessment::Assessment,
    activate: bool,
    generation: generation::Evidence,
) -> Result<(), CliError> {
    let is_active = if activate {
        store_active_profile(&profile.name)?;
        true
    } else {
        load_active_profile()?.as_deref() == Some(profile.name.as_str())
    };
    print_auto_setup_report(
        json,
        &AutoSetupReport {
            profile_name: profile.name.clone(),
            bot_username: profile.bot_username.clone(),
            profile_state: ProfileState::Reused,
            daemon_state: DaemonState::AlreadyRunning,
            daemon_disposition: assessment.disposition,
            observation_ready: assessment.observation_ready,
            is_active,
            degraded: true,
            refresh_diff: Vec::new(),
            seed_outcomes: Vec::new(),
            generation,
        },
    )
}

fn print_auto_setup_report(json: bool, report: &AutoSetupReport) -> Result<(), CliError> {
    if json {
        println!("{}", profile_diagnostics::pretty(report)?);
        return Ok(());
    }
    // Short status lines first (narrow-terminal friendly per A5 / entarch #7).
    let profile_line = match report.profile_state {
        ProfileState::Created => format!("profile {} created", report.profile_name),
        ProfileState::Refreshed => format!("profile {} refreshed", report.profile_name),
        ProfileState::Reused => format!("profile {} reused", report.profile_name),
    };
    let daemon_line = match report.daemon_state {
        DaemonState::AlreadyRunning => "daemon already running".to_string(),
        DaemonState::Started => "daemon started".to_string(),
    };
    println!("{profile_line}");
    println!(
        "{daemon_line}: {}; observation_ready={}",
        report.daemon_disposition.label(),
        report
            .observation_ready
            .map(|r| r.to_string())
            .unwrap_or_else(|| "unknown".into())
    );
    println!("bot_username: {}", report.bot_username);
    println!(
        "generation: {}; generation_reason={}; cycled={}",
        report
            .generation
            .generation_match
            .map(|matched| if matched { "match" } else { "mismatch" })
            .unwrap_or("unknown"),
        report.generation.generation_reason.label(),
        report.generation.cycled
    );
    if report.is_active {
        println!("active: {}", report.profile_name);
    }
    if report.degraded {
        println!("status: degraded; responsive daemon retained; see disposition and observation readiness");
    }
    // Detail sections follow.
    for field in &report.refresh_diff {
        println!("  refresh {}: {} -> {}", field.field, field.from, field.to);
    }
    for outcome in &report.seed_outcomes {
        match outcome {
            SeedOutcome::Seeded { channel, post_id } => {
                println!("  seeded: {channel} -> {post_id}")
            }
            SeedOutcome::UnseededEmptyChannel { channel } => {
                println!("  unseeded: {channel} (empty channel)")
            }
            SeedOutcome::Failed { channel, reason } => {
                println!("  seed_failed: {channel} ({reason})")
            }
        }
    }
    Ok(())
}

/// Text-format renderers for the attention-state inspection commands.
/// JSON shape is owned by the core result structs; these helpers only
/// build a narrow-terminal-friendly human view. Both commands are
/// strictly read-only — no daemon-state mutation, no Mattermost API
/// calls.
fn render_attention_list_text(result: &AttentionListResult) -> String {
    let mut out = String::new();
    out.push_str(&format!("profile: {}\n", result.profile));
    if result.channels.is_empty() {
        out.push_str("(no tracked channels)\n");
    } else {
        // CHECKED column (freshness of the staleness verdict) is load-
        // bearing for D1 — operators need to distinguish "freshly
        // verified" from "never checked since establishment" (cxotech's
        // refinement, entarch's 2026-04-22 review finding). Columns
        // tightened slightly from the brief's example to keep the line
        // within ~100 chars on narrow terminals.
        out.push_str(&format!(
            "{:<24} {:<20} {:<20} {:<18} CHECKED\n",
            "CHANNEL", "SOURCE", "NEWEST_SEEN", "UPDATED"
        ));
        for entry in &result.channels {
            out.push_str(&format!(
                "{:<24} {:<20} {:<20} {:<18} {}\n",
                truncate(&entry.channel, 24),
                attention_source_label(&entry.source),
                entry
                    .newest_seen
                    .as_deref()
                    .map(|s| truncate(s, 20).to_string())
                    .unwrap_or_else(|| "—".to_string()),
                format_ts(entry.updated_at),
                format_ts(entry.last_checked_at),
            ));
        }
    }
    out.push_str(&format!(
        "\nmentions: source={} newest_seen={} updated={}\n",
        attention_source_label(&result.mentions.source),
        result.mentions.newest_seen.as_deref().unwrap_or("—"),
        format_ts(result.mentions.updated_at),
    ));
    // PER-019 (devrev PR #17 follow-up, 2026-04-30): surface
    // quarantined legacy cursor records in the default human output.
    // The JSON-side fix at 3156a0a added the field to
    // `AttentionListResult` but the renderer ignored it; quarantined
    // records stayed invisible to operators using the default text
    // output. Render a small section listing the original bare
    // channel name + the ambiguous teams the migration found, so
    // operators know which cursors need manual disambiguation via
    // `--team` or `<team>/<channel>` on next access.
    if !result.quarantined.is_empty() {
        out.push_str(&format!(
            "\nquarantined ({} record{}):\n",
            result.quarantined.len(),
            if result.quarantined.len() == 1 {
                ""
            } else {
                "s"
            },
        ));
        out.push_str(&format!(
            "  {:<24} {:<40} {}\n",
            "LEGACY_NAME", "AMBIGUOUS_TEAMS", "QUARANTINED_AT"
        ));
        for q in &result.quarantined {
            out.push_str(&format!(
                "  {:<24} {:<40} {}\n",
                truncate(&q.legacy_channel_name, 24),
                truncate(&q.ambiguous_teams.join(", "), 40),
                format_ts(Some(q.quarantined_at)),
            ));
        }
        out.push_str(
            "  (re-establish per-team cursors via `--team <slug>` or `<team>/<channel>` syntax)\n",
        );
    }
    out
}

fn render_attention_show_text(result: &AttentionShowResult) -> String {
    let entry = &result.channel;
    let mut out = String::new();
    out.push_str(&format!("profile: {}\n", result.profile));
    out.push_str(&format!("channel: {}\n", entry.channel));
    out.push_str(&format!(
        "source:  {}\n",
        attention_source_label(&entry.source)
    ));
    out.push_str(&format!(
        "newest_seen:     {}\n",
        entry.newest_seen.as_deref().unwrap_or("—")
    ));
    out.push_str(&format!(
        "updated_at:      {}\n",
        format_ts(entry.updated_at)
    ));
    out.push_str(&format!(
        "last_checked_at: {}\n",
        format_ts(entry.last_checked_at)
    ));
    out.push_str(&format!(
        "\nmentions: source={} newest_seen={} updated={}\n",
        attention_source_label(&result.mentions.source),
        result.mentions.newest_seen.as_deref().unwrap_or("—"),
        format_ts(result.mentions.updated_at),
    ));
    out
}

fn attention_source_label(source: &AttentionSource) -> &'static str {
    match source {
        AttentionSource::NoAnchor => "no_anchor",
        AttentionSource::PostCursor => "post_cursor",
        AttentionSource::NotificationsCursor => "notifications_cursor",
        AttentionSource::StaleCursor => "stale_cursor",
    }
}

fn format_ts(millis: Option<i64>) -> String {
    let Some(ms) = millis else {
        return "—".to_string();
    };
    match offset_datetime_from_millis(ms) {
        Some(dt) => dt
            .format(format_description!("[year]-[month]-[day] [hour]:[minute]Z"))
            .unwrap_or_else(|_| ms.to_string()),
        None => ms.to_string(),
    }
}

fn offset_datetime_from_millis(millis: i64) -> Option<OffsetDateTime> {
    OffsetDateTime::from_unix_timestamp_nanos(i128::from(millis) * 1_000_000).ok()
}

fn truncate(s: &str, max: usize) -> &str {
    if s.len() <= max {
        s
    } else {
        &s[..max]
    }
}

/// Thin wrapper that gathers I/O snapshots (profiles list, running
/// daemons, active_profile, env) and delegates to the pure resolver in
/// chanvoy-core. The pure function carries the policy logic; this
/// wrapper only handles the side-effecting bits.
fn resolve_profile_name(
    profile_flag: Option<&str>,
    policy: chanvoy_core::FallbackPolicy,
    inventory: &ProfileInventory,
) -> Result<String, CliError> {
    // Invalid files still occupy their names, including for daemon ambiguity.
    let mut profile_names: Vec<_> = inventory
        .profiles
        .iter()
        .map(|p| p.name.clone())
        .chain(inventory.invalid.iter().map(|(name, _)| name.clone()))
        .collect();
    profile_names.sort();
    let env_role = env_var_nonempty("LANYTE_AGENT_ROLE");
    let env_scope = env_var_nonempty("LANYTE_AGENT_SCOPE");
    let env_chanvoy_profile = env_var_nonempty("CHANVOY_PROFILE");

    // Explicit sources must not depend on fallback marker or PID reads.
    let allow_fallbacks = profile_flag.is_none()
        && env_chanvoy_profile.is_none()
        && (env_role.is_none() || env_scope.is_none())
        && matches!(policy, chanvoy_core::FallbackPolicy::AllowReadFallbacks);
    let running = if allow_fallbacks {
        list_running_daemon_profiles(&profile_names)
    } else {
        Vec::new()
    };
    let active = if allow_fallbacks && running.is_empty() {
        load_active_profile()?
    } else {
        None
    };
    let inputs = chanvoy_core::ResolverInputs {
        profiles: &profile_names,
        running_daemon_profiles: &running,
        active_profile: active.as_deref(),
        env_role: env_role.as_deref(),
        env_scope: env_scope.as_deref(),
        env_chanvoy_profile: env_chanvoy_profile.as_deref(),
    };

    if let Some(name) = profile_flag.or(env_chanvoy_profile.as_deref()) {
        check_target(inventory, name, true)?;
    }
    let name = chanvoy_core::resolve_profile_name(profile_flag, policy, &inputs)?;
    check_target(inventory, &name, false)?;
    Ok(name)
}

/// Enumerate profiles whose daemons appear to be running on this
/// machine. A daemon is considered running if its socket exists, its
/// pid file exists, and the recorded pid is alive. This is a best-
/// effort observation for the resolver's single-tenant fallback —
/// stale state surfaces as a downstream RPC error, not silent
/// mis-attribution.
fn list_running_daemon_profiles(profiles: &[String]) -> Vec<String> {
    profiles
        .iter()
        .filter(|p| {
            chanvoy_core::validate_profile_name(p).is_ok()
                && socket_path_for_profile(p).exists()
                && pid_path_for_profile(p).exists()
                && read_daemon_pid_for_force_kill(p)
                    .map(is_pid_alive)
                    .unwrap_or(false)
        })
        .cloned()
        .collect()
}

fn validate_profile_create_args(profile: &Profile) -> Result<(), CliError> {
    if matches!(profile.credential_mode, CredentialMode::EnvFile) && profile.env_file.is_none() {
        return Err(chanvoy_core::CoreError::MissingEnvFile.into());
    }
    Ok(())
}

fn profile_from_create_args(args: &ProfileCreateArgs) -> Profile {
    // PER-012 AC #6: when --team-name is absent, derive `org-${scope}`
    // from the positional scope arg rather than falling back to the
    // historical hardcoded `org-lanytehq`. Explicit flag still wins
    // for non-conventional team names.
    let team_name = args
        .team_name
        .clone()
        .unwrap_or_else(|| format!("org-{}", args.scope));
    Profile {
        name: args.name.clone(),
        role: args.role.clone(),
        scope: args.scope.clone(),
        provider: Provider::Mattermost,
        bot_username: args.bot_username.clone(),
        team_name,
        server_url: args.server_url.clone(),
        env_name: args.env_name.clone(),
        env_file: args.env_file.clone(),
        credential_mode: match args.credential_mode {
            CliCredentialMode::EnvName => CredentialMode::EnvName,
            CliCredentialMode::EnvFile => CredentialMode::EnvFile,
            CliCredentialMode::SeclusorRun => CredentialMode::SeclusorRun,
        },
        capability_class: match args.capability_class {
            CliCapabilityClass::Standard => CapabilityClass::Standard,
            CliCapabilityClass::Elevated => CapabilityClass::Elevated,
        },
        monitored_channels: Vec::new(),
        ipc: None,
        // PER-035: `profile create` does not expose a reduction flag;
        // reduction policy is set via `auto-setup --reduce-profile`.
        reduce: None,
    }
}

async fn profile_from_env_args(args: &ProfileCreateFromEnvArgs) -> Result<Profile, CliError> {
    let role = required_env("LANYTE_AGENT_ROLE")?;
    let scope = required_env("LANYTE_AGENT_SCOPE")?;
    let server_url = required_env("LANYTE_MM_URL")?;

    // PER-012: default to canonical `<role>-<scope>` matching the
    // identity-script stem, not bare `<role>`. Explicit --name still
    // overrides for non-canonical cases.
    let default_name = format!("{role}-{scope}");
    let mut profile = Profile {
        name: args.name.clone().unwrap_or(default_name),
        role,
        scope: scope.clone(),
        provider: Provider::Mattermost,
        bot_username: String::new(),
        team_name: args
            .team_name
            .clone()
            .unwrap_or_else(|| derive_team_name(&scope)),
        server_url,
        env_name: args.env_name.clone(),
        env_file: args.env_file.clone(),
        credential_mode: match args.credential_mode {
            CliCredentialMode::EnvName => CredentialMode::EnvName,
            CliCredentialMode::EnvFile => CredentialMode::EnvFile,
            CliCredentialMode::SeclusorRun => CredentialMode::SeclusorRun,
        },
        capability_class: match args.capability_class {
            CliCapabilityClass::Standard => CapabilityClass::Standard,
            CliCapabilityClass::Elevated => CapabilityClass::Elevated,
        },
        monitored_channels: Vec::new(),
        ipc: None,
        // PER-035: reduction policy is auto-setup-owned, not a
        // `profile create-from-env` surface.
        reduce: None,
    };

    validate_profile_create_args(&profile)?;

    let token = load_token(&profile)?;
    let client = MattermostClient::new(&profile, token)?;
    let identity = client.whoami().await?;
    client.validate_team_access().await?;
    profile.bot_username = identity.username;
    Ok(profile)
}

fn derive_team_name(scope: &str) -> String {
    // PER-012: removed the silent fallback to `org-lanytehq` for empty
    // scope — that hardcoded default produced wrong-org profiles when
    // called under a non-lanytehq identity. The two callers
    // (`build_desired_profile_from_env`, `profile_from_env_args`) both
    // require `LANYTE_AGENT_SCOPE` upstream via `required_env`, so the
    // empty-scope path is unreachable; debug_assert pins the invariant.
    if let Some(team) = env_var_nonempty("LANYTE_MM_TEAM") {
        return team;
    }
    debug_assert!(
        !scope.is_empty(),
        "derive_team_name called with empty scope; callers must enforce LANYTE_AGENT_SCOPE"
    );
    format!("org-{scope}")
}

fn required_env(name: &str) -> Result<String, CliError> {
    env_var_nonempty(name)
        .ok_or_else(|| CliError::Bootstrap(format!("missing required environment variable {name}")))
}

fn env_var_nonempty(name: impl AsRef<OsStr>) -> Option<String> {
    env::var(name).ok().filter(|value| !value.trim().is_empty())
}

fn store_profile_and_maybe_activate(
    json: bool,
    profile: &Profile,
    activate_requested: bool,
) -> Result<(), CliError> {
    validate_profile_create_args(profile)?;
    let path = store_profile(profile)?;
    let should_activate = activate_requested || load_active_profile()?.is_none();
    if should_activate {
        store_active_profile(&profile.name)?;
    }
    if json {
        println!(
            "{}",
            profile_diagnostics::pretty(&serde_json::json!({
                "path": path,
                "active": should_activate,
                "profile": profile.name,
            }))?
        );
    } else {
        println!("created profile {}", profile.name);
        println!("path: {}", path.display());
        println!("bot_username: {}", profile.bot_username);
        if should_activate {
            println!("active profile set to {}", profile.name);
        }
    }
    Ok(())
}

/// CHAN-TASK-003: assemble and print a cursor-neutral read-visibility report.
///
/// Network half uses the profile token via core (works when the daemon is
/// degraded). Dual pin reuses PER-038A ownership/generation scoring. Never
/// mutates attention state.
async fn handle_doctor(
    profile_name: &str,
    json: bool,
    args: DoctorArgs,
    inventory: &ProfileInventory,
) -> Result<(), CliError> {
    let profile = load_profile(profile_name)?;
    let deadline = daemon_assessment::deadline();
    let mut checks: Vec<CheckVerdict> = Vec::new();
    let mut hard_failure = false;

    // --- daemon reachability + status (best-effort) ---
    let mut assessment = daemon_assessment::assess_until(&profile, deadline).await;
    let mut parent_assessment = ParentIdentityAssessment::default();
    let cli_info = resolve_host_build_info();
    let mut ownership = RestartOwnership {
        ownable: false,
        profile: profile_name.into(),
        cli_username: None,
        daemon_username: None,
        reason: "generation not scored without bounded verified identity evidence".into(),
    };
    if assessment.disposition == DaemonDisposition::Healthy
        && deadline.saturating_duration_since(tokio::time::Instant::now())
            >= daemon_assessment::REMOTE_BUDGET
    {
        let (probed_ownership, later, parent_evidence) =
            probe_restart_ownership_with_status(&profile, deadline).await;
        parent_assessment.absorb(parent_evidence);
        ownership = probed_ownership;
        let next = if let Some(status) = later {
            daemon_assessment::Assessment::from_status(status, &profile.bot_username)
        } else if let Ok(Ok(local)) = tokio::time::timeout(
            daemon_assessment::LOCAL_BUDGET,
            daemon_client(profile_name).daemon_observation(),
        )
        .await
        {
            daemon_assessment::Assessment::from_status(local, &profile.bot_username)
        } else {
            daemon_assessment::Assessment {
                disposition: DaemonDisposition::DegradedRemote,
                status: None,
                observation_ready: None,
                pin_invalid: false,
            }
        };
        assessment.absorb(next, &profile.bot_username);
    }

    let mut daemon_disposition = assessment.disposition;
    let observation_ready = assessment.observation_ready;
    let (_initial_daemon_check, mut daemon_block, daemon_binary) = match assessment.status {
        Some(st) => {
            let drifted = st.mattermost_identity_drift.unwrap_or(false);
            let ws_degraded = daemon_ws_degraded(&st);
            let (check, daemon_hard_failure) = doctor_disposition_assessment(daemon_disposition);
            hard_failure |= daemon_hard_failure;
            if check != CheckVerdict::Warn {
                checks.push(check);
            }
            let binary = st.binary.clone();
            (
                check,
                DoctorDaemonBlock {
                    reachable: true,
                    mattermost_ok: st.mattermost_ok,
                    identity_drift: drifted,
                    mattermost_username: Some(st.mattermost_username.clone()),
                    health: if ws_degraded {
                        Some("degraded".into())
                    } else {
                        st.health.map(|h| health_label(h).to_string())
                    },
                    ws_connection_state: st.ws_connection_state,
                    ws_last_error: st.ws_last_error.as_deref().map(doctor_ws_error_summary),
                    ws_reconnect_count: st.ws_reconnect_count,
                    ws_catchup_in_flight: st.ws_catchup_in_flight,
                    ws_observation_admission_closed: st.ws_observation_admission_closed,
                    reason: if daemon_disposition == DaemonDisposition::IdentityRefused {
                        Some("daemon reports authoritative identity refusal; network RPCs are refused".into())
                    } else if drifted {
                        Some(
                            "daemon reports identity drift; network RPCs through the daemon are refused"
                                .into(),
                        )
                    } else if ws_degraded {
                        Some(
                            "observation admission is closed; responsive daemon retained; lifecycle success does not make waits ready"
                                .into(),
                        )
                    } else if !st.mattermost_ok {
                        Some("daemon is up but its last Mattermost probe was not ok".into())
                    } else {
                        None
                    },
                },
                binary,
            )
        }
        None => {
            let check = if daemon_disposition.successful() {
                CheckVerdict::Warn
            } else {
                CheckVerdict::Fail
            };
            hard_failure = !daemon_disposition.successful();
            if check != CheckVerdict::Warn {
                checks.push(check);
            }
            (
                check,
                DoctorDaemonBlock {
                    reachable: daemon_disposition.successful(),
                    mattermost_ok: false,
                    identity_drift: false,
                    mattermost_username: None,
                    health: None,
                    ws_connection_state: None,
                    ws_last_error: None,
                    ws_reconnect_count: None,
                    ws_catchup_in_flight: None,
                    ws_observation_admission_closed: None,
                    reason: Some(if daemon_disposition.successful() {
                        "local daemon responsive; identity and observation status unknown".into()
                    } else {
                        "local daemon did not respond within its local budget".into()
                    }),
                },
                None,
            )
        }
    };

    let daemon_info = daemon_binary;
    let (generation_scored, generation_match) =
        score_generation(Some(&ownership), &cli_info, daemon_info.as_ref());
    let mut generation_check = if !generation_scored {
        CheckVerdict::Unavailable
    } else if generation_match == Some(true) {
        CheckVerdict::Pass
    } else {
        CheckVerdict::Warn
    };
    let mut generation_block = DoctorGenerationBlock {
        check: generation_check,
        generation_scored,
        generation_match,
        ownership: ownership.clone(),
        cli_commit: cli_info.commit_short.clone(),
        daemon_commit: daemon_info.as_ref().map(|d| d.commit_short.clone()),
        reason: if !generation_scored {
            Some(format!("generation not scored: {}", ownership.reason))
        } else if generation_match != Some(true) {
            Some("CLI and daemon binary pins differ; cycle the ownable daemon after install".into())
        } else {
            None
        },
    };

    // --- identity + clock (single GET /users/me with Date) ---
    // Token load failures must stay inside the doctor document (FIX-1):
    // missing credential is itself the identity/read-visibility finding.
    // An early `load_token?` would bypass JSON checks and greenwash the
    // diagnostic contract.
    fn doctor_clock_unavailable(reason: &str) -> ClockCheck {
        ClockCheck {
            verdict: chanvoy_core::ClockVerdict::Unavailable,
            check: CheckVerdict::Unavailable,
            delta_ms: None,
            local_mid_ms: chanvoy_core::now_unix_millis(),
            server_ms: None,
            rtt_ms: 0,
            source: chanvoy_core::ServerTimeSource::HttpDate,
            reason: Some(reason.to_string()),
            guidance: None,
        }
    }

    let (mut identity_check, mut identity_block, clock_block, client) = match load_token(&profile) {
        Err(e) => {
            hard_failure = true;
            let (status_class, reason) = doctor_provider_error_summary(&e);
            let id_check = CheckVerdict::Fail;
            checks.push(id_check);
            let clock = doctor_clock_unavailable(
                "server-time observation unavailable because no credential was available",
            );
            checks.push(clock.check);
            (
                id_check,
                DoctorIdentityBlock {
                    ok: false,
                    username: None,
                    user_id: None,
                    status_class,
                    reason: Some(reason),
                },
                clock,
                None,
            )
        }
        Ok(token) => {
            match MattermostClient::new(&profile, token) {
                Err(e) => {
                    hard_failure = true;
                    let (status_class, reason) = doctor_provider_error_summary(&e);
                    let id_check = CheckVerdict::Fail;
                    checks.push(id_check);
                    let clock = doctor_clock_unavailable(
                        "server-time observation unavailable because the client could not be built",
                    );
                    checks.push(clock.check);
                    (
                        id_check,
                        DoctorIdentityBlock {
                            ok: false,
                            username: None,
                            user_id: None,
                            status_class,
                            reason: Some(reason),
                        },
                        clock,
                        None,
                    )
                }
                Ok(client) => {
                    match tokio::time::timeout(
                        std::time::Duration::from_millis(chanvoy_core::STATUS_PROBE_TIMEOUT_MS)
                            .min(deadline.saturating_duration_since(tokio::time::Instant::now())),
                        client.whoami_with_server_time(),
                    )
                    .await
                    {
                        Ok(Ok((identity, observation))) => {
                            // Token whoami alone is not enough: a drifted credential can
                            // authenticate as a different bot while still returning 200.
                            // Match profile.bot_username so identity.ok never greenwashes a
                            // mismatch that ownership already surfaces elsewhere.
                            let profile_bot = profile.bot_username.trim();
                            let username_ok =
                                profile_bot.is_empty() || identity.username.as_str() == profile_bot;
                            let (id_check, id_block) = if username_ok {
                                parent_assessment.absorb(ParentIdentityEvidence::VerifiedExpected);
                                (
                                    CheckVerdict::Pass,
                                    DoctorIdentityBlock {
                                        ok: true,
                                        username: Some(identity.username.clone()),
                                        user_id: Some(identity.id.clone()),
                                        status_class: None,
                                        reason: None,
                                    },
                                )
                            } else {
                                parent_assessment.absorb(ParentIdentityEvidence::WrongUsername);
                                hard_failure = true;
                                daemon_disposition = DaemonDisposition::IdentityRefused;
                                (
                                    CheckVerdict::Fail,
                                    DoctorIdentityBlock {
                                        ok: false,
                                        username: Some(identity.username.clone()),
                                        user_id: Some(identity.id.clone()),
                                        status_class: Some("identity_mismatch".into()),
                                        reason: Some(format!(
                                            "token authenticates as {}, profile expects {}",
                                            identity.username, profile.bot_username
                                        )),
                                    },
                                )
                            };
                            checks.push(id_check);
                            let clock = clock_check_from_observation(&observation);
                            checks.push(clock.check);
                            (id_check, id_block, clock, Some(client))
                        }
                        Ok(Err(e)) => {
                            let authoritative = chanvoy_core::recovery::identity_probe_error(&e)
                                == chanvoy_core::recovery::RemoteProbeOutcome::RejectedCredential;
                            hard_failure |= authoritative;
                            if authoritative {
                                if let chanvoy_core::CoreError::Api { status, .. } = &e {
                                    parent_assessment.absorb(
                                        ParentIdentityEvidence::RejectedCredential(status.as_u16()),
                                    );
                                }
                                daemon_disposition = DaemonDisposition::IdentityRefused;
                            } else if daemon_disposition == DaemonDisposition::Healthy {
                                daemon_disposition = DaemonDisposition::DegradedRemote;
                            }
                            let (status_class, reason) = doctor_provider_error_summary(&e);
                            let id_check = if authoritative {
                                CheckVerdict::Fail
                            } else {
                                CheckVerdict::Warn
                            };
                            if authoritative {
                                checks.push(id_check);
                            }
                            let clock = doctor_clock_unavailable(
                        "server-time observation unavailable because the identity probe failed",
                    );
                            if authoritative {
                                checks.push(clock.check);
                            }
                            (
                                id_check,
                                DoctorIdentityBlock {
                                    ok: false,
                                    username: None,
                                    user_id: None,
                                    status_class,
                                    reason: Some(reason),
                                },
                                clock,
                                Some(client),
                            )
                        }
                        Err(_) => {
                            if daemon_disposition == DaemonDisposition::Healthy {
                                daemon_disposition = DaemonDisposition::DegradedRemote;
                            }
                            (CheckVerdict::Warn,DoctorIdentityBlock {ok:false,username:None,user_id:None,status_class:None,
                        reason:Some("identity probe timed out; credential refusal unproven".into())},
                        doctor_clock_unavailable("server-time observation unavailable after bounded identity probe"),Some(client))
                        }
                    }
                }
            }
        }
    };

    // --- optional channel resolve (pure; no post read, no cursor) ---
    let channel_block = if let Some(channel) = args.channel.as_deref() {
        match &client {
            None => {
                hard_failure = true;
                let check = CheckVerdict::Fail;
                checks.push(check);
                Some(DoctorChannelBlock {
                    check,
                    requested: channel.to_string(),
                    team: args.team.clone(),
                    resolved_name: None,
                    resolved_team: None,
                    status_class: Some("missing_credential".into()),
                    reason: Some(
                        "channel probe skipped: no credential available for provider access".into(),
                    ),
                })
            }
            Some(client) => match tokio::time::timeout(
                std::time::Duration::from_secs(2)
                    .min(deadline.saturating_duration_since(tokio::time::Instant::now())),
                client.resolve_channel(channel, args.team.as_deref()),
            )
            .await
            {
                Ok(Ok(resolved)) => {
                    let check = CheckVerdict::Pass;
                    checks.push(check);
                    Some(DoctorChannelBlock {
                        check,
                        requested: channel.to_string(),
                        team: args.team.clone(),
                        resolved_name: Some(resolved.channel_name),
                        resolved_team: Some(resolved.team_name),
                        status_class: None,
                        reason: None,
                    })
                }
                Ok(Err(e)) => {
                    let (status_class, reason, check) = doctor_channel_error_summary(&e);
                    if check == CheckVerdict::Fail {
                        hard_failure = true;
                    }
                    checks.push(check);
                    Some(DoctorChannelBlock {
                        check,
                        requested: channel.to_string(),
                        team: args.team.clone(),
                        resolved_name: None,
                        resolved_team: None,
                        status_class,
                        reason: Some(reason),
                    })
                }
                Err(_) => {
                    checks.push(CheckVerdict::Warn);
                    Some(DoctorChannelBlock {
                        check: CheckVerdict::Warn,
                        requested: channel.to_string(),
                        team: args.team.clone(),
                        resolved_name: None,
                        resolved_team: None,
                        status_class: None,
                        reason: Some("channel probe timed out within the operation budget".into()),
                    })
                }
            },
        }
    } else {
        None
    };

    // Parent refusal is operation-local and independent of the daemon latch.
    // A later 5xx/timeout/local snapshot cannot clear it; only a successful
    // expected parent identity can. Never let parent success clear daemon refusal.
    if let Some(refusal) = parent_assessment.refusal {
        daemon_disposition = DaemonDisposition::IdentityRefused;
        // Preserve the current authoritative failure's actionable detail.
        // Replace only a later inconclusive receipt that hid the earlier refusal.
        if identity_check != CheckVerdict::Fail {
            identity_block.status_class = Some(match refusal {
                ParentIdentityEvidence::RejectedCredential(status) => {
                    provider_status_class(status).into()
                }
                ParentIdentityEvidence::WrongUsername => "identity_mismatch".into(),
                _ => unreachable!("parent assessment only retains refusals"),
            });
            identity_block.reason = Some(
                "authoritative parent identity refusal remains unresolved during this diagnostic"
                    .into(),
            );
        }
        identity_check = CheckVerdict::Fail;
        identity_block.ok = false;
    }

    // Keep the final receipt aligned with all identity evidence discovered by
    // this operation, including the independent parent probe. A parent success
    // cannot clear an authoritative daemon refusal observed above.
    let (daemon_check, _) = doctor_disposition_assessment(daemon_disposition);
    if daemon_disposition == DaemonDisposition::IdentityRefused {
        hard_failure = true;
        daemon_block.reason =
            Some("authoritative identity refusal observed during this diagnostic".into());
        generation_block.generation_scored = false;
        generation_block.generation_match = None;
        generation_block.ownership.ownable = false;
        generation_block.ownership.reason =
            "authoritative identity refusal prevents ownership scoring".into();
        generation_block.reason =
            Some("generation not scored after authoritative identity refusal".into());
        generation_check = CheckVerdict::Unavailable;
        generation_block.check = generation_check;
    }
    // Independent clock/channel findings still score. Unobserved metadata
    // caused solely by an inconclusive identity probe is diagnostic only.
    if generation_check != CheckVerdict::Unavailable
        || daemon_disposition != DaemonDisposition::DegradedRemote
    {
        checks.push(generation_check);
    }
    if !inventory.invalid.is_empty() {
        hard_failure = true;
        checks.push(CheckVerdict::Fail);
    }
    let exit = doctor_exit_code(&checks, hard_failure);
    let native_runtime = observe_native_runtime_diagnostics(
        profile_name,
        daemon_block.reachable,
        std::time::Instant::now() + daemon_assessment::LOCAL_BUDGET,
    );
    if !daemon_block.reachable
        && daemon_disposition != DaemonDisposition::IdentityRefused
        && native_runtime.socket_access.status == SocketAccessStatus::Denied
    {
        daemon_block.reason = native_runtime.socket_access.reason.clone();
    }
    let mut notes = vec![
        "doctor is cursor-neutral: it does not post, ack, advance, or call check".into(),
        "daemon reachability is not a substitute for provider read visibility".into(),
        "a post at/after an emitted --since boundary that is still missing is a request/provider question, not clock".into(),
        "native_runtime capabilities are read-only observations (qualification=false) and never authorize daemon retirement, artifact reaping, or restart".into(),
    ];
    let handoff_path = chanvoy_core::bootstrap_path_for_profile(profile_name);
    if !matches!(std::fs::symlink_metadata(&handoff_path), Err(error) if error.kind() == ErrorKind::NotFound)
    {
        notes.push(format!(
            "bootstrap handoff local-unconfirmed at {}; startup retains this path. Resolve possible in-flight predecessor ownership/liveness before manual removal; missing PID/socket, parent death or age alone is insufficient. Doctor only observes this state",
            handoff_path.display()
        ));
    }
    notes.extend(inventory.invalid.iter().map(|(_, w)| format!("FAIL {w}")));
    let report = DoctorReport {
        profile: profile_name.to_string(),
        daemon_disposition,
        observation_ready,
        exit_code: exit,
        daemon: DoctorCheckWrap {
            check: daemon_check,
            detail: daemon_block,
        },
        generation: generation_block,
        identity: DoctorCheckWrap {
            check: identity_check,
            detail: identity_block,
        },
        clock: clock_block,
        native_runtime,
        channel: channel_block,
        notes,
    };

    if json {
        println!("{}", profile_diagnostics::pretty(&report)?);
    } else {
        println!("{}", render_doctor_human(&report));
    }
    if exit != 0 {
        process::exit(exit);
    }
    Ok(())
}

#[cfg(test)]
fn doctor_daemon_assessment(status: &DaemonStatus, expected: &str) -> (CheckVerdict, bool) {
    doctor_disposition_assessment(daemon_assessment::status_disposition(status, expected))
}

fn doctor_disposition_assessment(disposition: DaemonDisposition) -> (CheckVerdict, bool) {
    match disposition {
        DaemonDisposition::Healthy => (CheckVerdict::Pass, false),
        DaemonDisposition::DegradedRemote => (CheckVerdict::Warn, false),
        _ => (CheckVerdict::Fail, true),
    }
}

#[derive(Debug, serde::Serialize)]
struct DoctorReport {
    profile: String,
    daemon_disposition: DaemonDisposition,
    observation_ready: Option<bool>,
    exit_code: i32,
    daemon: DoctorCheckWrap<DoctorDaemonBlock>,
    generation: DoctorGenerationBlock,
    identity: DoctorCheckWrap<DoctorIdentityBlock>,
    clock: ClockCheck,
    native_runtime: NativeRuntimeDiagnostics,
    #[serde(skip_serializing_if = "Option::is_none")]
    channel: Option<DoctorChannelBlock>,
    notes: Vec<String>,
}

#[derive(Debug, serde::Serialize)]
struct DoctorCheckWrap<T: serde::Serialize> {
    check: CheckVerdict,
    #[serde(flatten)]
    detail: T,
}

#[derive(Debug, serde::Serialize)]
struct DoctorDaemonBlock {
    reachable: bool,
    mattermost_ok: bool,
    identity_drift: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    mattermost_username: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    health: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    ws_connection_state: Option<WsConnectionState>,
    #[serde(skip_serializing_if = "Option::is_none")]
    ws_last_error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    ws_reconnect_count: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    ws_catchup_in_flight: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    ws_observation_admission_closed: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    reason: Option<String>,
}

#[derive(Debug, serde::Serialize)]
struct DoctorGenerationBlock {
    check: CheckVerdict,
    generation_scored: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    generation_match: Option<bool>,
    ownership: RestartOwnership,
    cli_commit: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    daemon_commit: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    reason: Option<String>,
}

#[derive(Debug, serde::Serialize)]
struct DoctorIdentityBlock {
    ok: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    username: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    user_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    status_class: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    reason: Option<String>,
}

#[derive(Debug, serde::Serialize)]
struct DoctorChannelBlock {
    check: CheckVerdict,
    requested: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    team: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    resolved_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    resolved_team: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    status_class: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    reason: Option<String>,
}

fn doctor_provider_error_summary(err: &chanvoy_core::CoreError) -> (Option<String>, String) {
    match err {
        chanvoy_core::CoreError::Api { status, .. } => {
            let code = status.as_u16();
            let class = provider_status_class(code).to_string();
            let reason = match code {
                401 | 403 => format!("server rejected this credential (HTTP {code})"),
                429 => format!("server throttled the identity check (HTTP {code})"),
                _ => format!("identity check failed at the server (HTTP {code})"),
            };
            (Some(class), reason)
        }
        chanvoy_core::CoreError::Http(_) => (
            Some("unreachable".into()),
            "could not reach the server for the identity check".into(),
        ),
        chanvoy_core::CoreError::MissingCredential(source) => (
            Some("missing_credential".into()),
            format!("no credential available from {source}"),
        ),
        chanvoy_core::CoreError::ProfileIdentityMismatch { expected, actual } => (
            Some("identity_mismatch".into()),
            format!("token authenticates as {actual}, profile expects {expected}"),
        ),
        _ => (None, "identity check failed in this environment".into()),
    }
}

/// Stable, credential-free websocket failure summary for doctor output.
///
/// Transport errors can contain provider URLs or response fragments. Doctor
/// needs to surface the failure class, not echo those raw internals.
fn doctor_ws_error_summary(raw: &str) -> String {
    let lower = raw.to_ascii_lowercase();
    if lower.contains("timed out") || lower.contains("timeout") {
        "websocket observation timed out".into()
    } else if lower.contains("auth")
        || lower.contains("unauthorized")
        || lower.contains("forbidden")
    {
        "websocket authentication failed".into()
    } else if lower.contains("connection refused") {
        "websocket connection was refused".into()
    } else if lower.contains("dns") || lower.contains("name resolution") {
        "websocket name resolution failed".into()
    } else {
        "websocket observation failed".into()
    }
}

fn doctor_channel_error_summary(
    err: &chanvoy_core::CoreError,
) -> (Option<String>, String, CheckVerdict) {
    match err {
        chanvoy_core::CoreError::ChannelNotFoundInAnyTeam { channel, teams } => (
            Some("channel_not_found".into()),
            format!(
                "channel {channel:?} not found on any team this bot is a member of (searched {})",
                teams.join(", ")
            ),
            CheckVerdict::Fail,
        ),
        chanvoy_core::CoreError::NotAMemberOfTeam { team, teams } => (
            Some("not_a_member_of_team".into()),
            format!(
                "not a member of team {team:?}; membership covers: {}",
                teams.join(", ")
            ),
            CheckVerdict::Fail,
        ),
        chanvoy_core::CoreError::AmbiguousChannel { channel, teams } => (
            Some("ambiguous_channel".into()),
            format!(
                "channel {channel:?} is ambiguous across teams {}; use --team or <team>/<channel>",
                teams.join(", ")
            ),
            CheckVerdict::Fail,
        ),
        chanvoy_core::CoreError::Api { status, .. } => {
            let code = status.as_u16();
            let class = provider_status_class(code).to_string();
            let reason = format!("channel probe failed at the server (HTTP {code})");
            let check = match code {
                401 | 403 => CheckVerdict::Fail,
                404 => CheckVerdict::Fail,
                429 => CheckVerdict::Warn,
                _ => CheckVerdict::Fail,
            };
            (Some(class), reason, check)
        }
        _ => (
            None,
            "channel probe failed (see status_class when present)".into(),
            CheckVerdict::Fail,
        ),
    }
}

fn render_doctor_human(report: &DoctorReport) -> String {
    let mut lines = Vec::new();
    lines.push(format!("chanvoy doctor — profile {}", report.profile));
    lines.push(format!("exit_code: {}", report.exit_code));
    lines.push(format!(
        "daemon_disposition: {}; observation_ready={}",
        report.daemon_disposition.label(),
        report
            .observation_ready
            .map(|r| r.to_string())
            .unwrap_or_else(|| "unknown".into())
    ));
    lines.push(String::new());

    let d = &report.daemon.detail;
    lines.push(format!(
        "daemon: {} (reachable={} mattermost_ok={} identity_drift={})",
        check_verdict_label(report.daemon.check),
        d.reachable,
        d.mattermost_ok,
        d.identity_drift
    ));
    if let Some(u) = &d.mattermost_username {
        lines.push(format!("  username: {u}"));
    }
    if let Some(state) = d.ws_connection_state {
        lines.push(format!("  ws_connection_state: {}", ws_state_label(state)));
    }
    if let Some(count) = d.ws_reconnect_count {
        lines.push(format!("  ws_reconnect_count: {count}"));
    }
    if let Some(in_flight) = d.ws_catchup_in_flight {
        lines.push(format!("  ws_catchup_in_flight: {in_flight}"));
    }
    if let Some(closed) = d.ws_observation_admission_closed {
        lines.push(format!("  ws_observation_admission_closed: {closed}"));
    }
    if let Some(err) = &d.ws_last_error {
        lines.push(format!("  ws_last_error: {err}"));
    }
    if let Some(r) = &d.reason {
        lines.push(format!("  reason: {r}"));
    }

    let g = &report.generation;
    lines.push(format!(
        "generation: {} (scored={} match={:?} cli={} daemon={})",
        check_verdict_label(g.check),
        g.generation_scored,
        g.generation_match,
        g.cli_commit,
        g.daemon_commit.as_deref().unwrap_or("n/a")
    ));
    if let Some(r) = &g.reason {
        lines.push(format!("  reason: {r}"));
    }

    let i = &report.identity.detail;
    lines.push(format!(
        "identity: {} (ok={})",
        check_verdict_label(report.identity.check),
        i.ok
    ));
    if let Some(u) = &i.username {
        lines.push(format!("  username: {u}"));
    }
    if let Some(c) = &i.status_class {
        lines.push(format!("  status_class: {c}"));
    }
    if let Some(r) = &i.reason {
        lines.push(format!("  reason: {r}"));
    }

    let c = &report.clock;
    lines.push(format!(
        "clock: {} (verdict={} delta_ms={:?} rtt_ms={})",
        check_verdict_label(c.check),
        clock_verdict_label(c.verdict),
        c.delta_ms,
        c.rtt_ms
    ));
    if let Some(r) = &c.reason {
        lines.push(format!("  reason: {r}"));
    }
    if let Some(g) = &c.guidance {
        lines.push(format!("  guidance: {g}"));
    }

    let nr = &report.native_runtime;
    lines.push(format!(
        "native_runtime: qualification={} (socket_access={} process_inventory={} listener_table={})",
        nr.qualification,
        nr.socket_access.status.label(),
        nr.process_inventory.status.label(),
        nr.listener_table.status.label(),
    ));
    if let Some(r) = &nr.socket_access.reason {
        lines.push(format!("  socket_access_reason: {r}"));
    }
    if let Some(r) = &nr.process_inventory.reason {
        lines.push(format!("  process_inventory_reason: {r}"));
    }
    if let Some(r) = &nr.listener_table.reason {
        lines.push(format!("  listener_table_reason: {r}"));
    }
    if let Some(g) = &nr.guidance {
        lines.push(format!("  guidance: {g}"));
    }

    if let Some(ch) = &report.channel {
        lines.push(format!(
            "channel: {} (requested={})",
            check_verdict_label(ch.check),
            ch.requested
        ));
        if let (Some(n), Some(t)) = (&ch.resolved_name, &ch.resolved_team) {
            lines.push(format!("  resolved: {t}/{n}"));
        }
        if let Some(c) = &ch.status_class {
            lines.push(format!("  status_class: {c}"));
        }
        if let Some(r) = &ch.reason {
            lines.push(format!("  reason: {r}"));
        }
    }

    lines.push(String::new());
    lines.push("notes:".into());
    for n in &report.notes {
        lines.push(format!("  - {n}"));
    }
    lines.join("\n")
}

fn check_verdict_label(v: CheckVerdict) -> &'static str {
    match v {
        CheckVerdict::Pass => "pass",
        CheckVerdict::Warn => "warn",
        CheckVerdict::Fail => "fail",
        CheckVerdict::Unavailable => "unavailable",
    }
}

fn clock_verdict_label(v: chanvoy_core::ClockVerdict) -> &'static str {
    match v {
        chanvoy_core::ClockVerdict::Healthy => "healthy",
        chanvoy_core::ClockVerdict::ElevatedAhead => "elevated_ahead",
        chanvoy_core::ClockVerdict::ElevatedBehind => "elevated_behind",
        chanvoy_core::ClockVerdict::SuspectedAhead => "suspected_ahead",
        chanvoy_core::ClockVerdict::SuspectedBehind => "suspected_behind",
        chanvoy_core::ClockVerdict::Unavailable => "unavailable",
    }
}

fn print_value<T>(json: bool, value: &T) -> Result<(), CliError>
where
    T: serde::Serialize + HumanReadable,
{
    if json {
        println!("{}", profile_diagnostics::pretty(value)?);
    } else {
        println!("{}", value.to_human_string());
    }
    Ok(())
}

fn print_identity(json: bool, identity: &Identity) -> Result<(), CliError> {
    if json {
        println!("{}", profile_diagnostics::pretty(identity)?);
    } else {
        let printable = printable_identity(identity);
        println!("{}", profile_diagnostics::pretty(&printable)?);
    }
    Ok(())
}

fn printable_identity(identity: &Identity) -> serde_json::Value {
    serde_json::json!({
        "username": identity.username,
        "id": identity.id,
        "is_bot": identity.is_bot,
        "email": identity.email.clone().unwrap_or_default(),
    })
}

fn print_receipt(json: bool, label: &str, receipt: &PostReceipt) -> Result<(), CliError> {
    if json {
        println!("{}", profile_diagnostics::pretty(receipt)?);
    } else {
        println!("{label}: {}", receipt.id);
    }
    Ok(())
}

fn print_dm_receipt(json: bool, username: &str, receipt: &PostReceipt) -> Result<(), CliError> {
    if json {
        println!("{}", profile_diagnostics::pretty(receipt)?);
    } else {
        println!("dm sent: {} (to @{})", receipt.id, username);
    }
    Ok(())
}

fn print_notify_receipt(json: bool, username: &str, receipt: &PostReceipt) -> Result<(), CliError> {
    if json {
        println!("{}", profile_diagnostics::pretty(receipt)?);
    } else {
        println!("notified @{}: {}", username, receipt.id);
    }
    Ok(())
}

fn print_bool_action(json: bool, value: serde_json::Value, human: &str) -> Result<(), CliError> {
    if json {
        println!("{}", profile_diagnostics::pretty(&value)?);
    } else {
        println!("{human}");
    }
    Ok(())
}

fn print_json_or_text<T: serde::Serialize>(
    json: bool,
    value: &T,
    human: &str,
) -> Result<(), CliError> {
    if json {
        println!("{}", profile_diagnostics::pretty(value)?);
    } else {
        println!("{human}");
    }
    Ok(())
}

trait HumanReadable {
    fn to_human_string(&self) -> String;
}

impl HumanReadable for Vec<Channel> {
    fn to_human_string(&self) -> String {
        let name_width = self
            .iter()
            .map(|channel| channel.name.len())
            .max()
            .unwrap_or(0);
        let display_width = self
            .iter()
            .map(|channel| channel.display_name.len())
            .max()
            .unwrap_or(0);

        self.iter()
            .map(|channel| {
                format!(
                    "{:<name_width$}  {:<display_width$}  {}",
                    channel.name,
                    channel.display_name,
                    channel.channel_type,
                    name_width = name_width,
                    display_width = display_width,
                )
            })
            .collect::<Vec<_>>()
            .join("\n")
    }
}

/// Format a `last_post_at` (Unix epoch ms) as a relative-time
/// string for the human-mode `last_active` column. Missing or zero
/// activity renders as `—`. Buckets: seconds / minutes / hours /
/// days / weeks / years. Caches "now" at the call site so all rows
/// in one render pass have a consistent reference (caller passes
/// `now_millis`).
fn format_last_active(last_post_at: Option<i64>, now_millis: i64) -> String {
    let Some(ts) = last_post_at else {
        return "—".to_string();
    };
    if ts <= 0 {
        return "—".to_string();
    }
    let delta_ms = now_millis.saturating_sub(ts);
    if delta_ms < 0 {
        // Future timestamp (clock skew or test harness). Render as
        // "just now" rather than a negative duration.
        return "just now".to_string();
    }
    let delta_s = delta_ms / 1000;
    if delta_s < 60 {
        format!("{delta_s}s ago")
    } else if delta_s < 3600 {
        format!("{}m ago", delta_s / 60)
    } else if delta_s < 86400 {
        format!("{}h ago", delta_s / 3600)
    } else if delta_s < 7 * 86400 {
        format!("{}d ago", delta_s / 86400)
    } else if delta_s < 365 * 86400 {
        format!("{}w ago", delta_s / (7 * 86400))
    } else {
        format!("{}y ago", delta_s / (365 * 86400))
    }
}

/// Render the cross-team channel listing as a grouped human view.
/// Each team gets a `=== <team-slug> ===` header followed by
/// `<team-slug>/<channel-name>` lines so operators can copy any
/// line directly into `chanvoy read` / `post` / `check` if they
/// need the explicit-team form.
///
/// Each row also includes a trailing `last_active` column (relative
/// time, `—` for missing activity). When `--sort active` is in
/// effect, the channel order within each group is most-recent-first
/// (the caller pre-sorts before calling this function); the column
/// renders the same way regardless.
fn render_team_channels_human(groups: &[chanvoy_core::TeamChannels]) -> String {
    let now_millis = chanvoy_core::now_unix_millis();
    let mut out = String::new();
    let mut first = true;
    for group in groups {
        if !first {
            out.push('\n');
        }
        first = false;
        out.push_str(&format!("=== {} ===\n", group.team_name));
        if group.channels.is_empty() {
            out.push_str("  (no channels)\n");
            continue;
        }
        let name_width = group
            .channels
            .iter()
            .map(|c| c.name.len() + group.team_name.len() + 1)
            .max()
            .unwrap_or(0);
        let display_width = group
            .channels
            .iter()
            .map(|c| c.display_name.len())
            .max()
            .unwrap_or(0);
        for channel in &group.channels {
            let qualified = format!("{}/{}", group.team_name, channel.name);
            let last_active = format_last_active(channel.last_post_at, now_millis);
            out.push_str(&format!(
                "  {:<name_width$}  {:<display_width$}  {}  {}\n",
                qualified,
                channel.display_name,
                channel.channel_type,
                last_active,
                name_width = name_width,
                display_width = display_width,
            ));
        }
    }
    out
}

/// Sort channels within each team group by `last_post_at`
/// descending. Missing / zero-activity channels sort last within
/// their group. The group order itself is NOT modified — the
/// primary-first / fallback-alphabetical team ordering is preserved.
/// A flattened global view is intentionally not provided.
fn sort_groups_by_active(groups: &mut [chanvoy_core::TeamChannels]) {
    for group in groups {
        group.channels.sort_by(|a, b| {
            // None sorts last within group: map None → i64::MIN so
            // it loses the descending compare against any real
            // timestamp.
            let a_key = a.last_post_at.unwrap_or(i64::MIN);
            let b_key = b.last_post_at.unwrap_or(i64::MIN);
            b_key.cmp(&a_key)
        });
    }
}

async fn handle_channels_command(
    profile: &str,
    json: bool,
    args: ChannelsArgs,
) -> Result<(), CliError> {
    if args.primary_team {
        let channels = daemon_client(profile).list_channels().await?;
        if json {
            // PER-025 AC #6a: legacy `--primary-team --json` path
            // preserves the pre-PER-025 JSON field set exactly — no
            // `last_post_at` field. Project full `Channel` to
            // `LegacyChannel` so the activity-bearing default shape
            // doesn't leak into the legacy contract. Serialize
            // directly (bypass `print_value`'s HumanReadable bound —
            // the legacy human path stays on the existing
            // `Vec<Channel>` rendering, which already omits the
            // `last_active` column).
            let legacy: Vec<LegacyChannel> = channels.iter().map(Channel::to_legacy).collect();
            println!("{}", profile_diagnostics::pretty(&legacy)?);
            return Ok(());
        }
        return print_value(false, &channels);
    }
    let mut groups = daemon_client(profile).list_channels_across_teams().await?;
    if let Some(team_filter) = args.team {
        groups.retain(|g| g.team_name == team_filter);
    }
    if matches!(args.sort.as_deref(), Some("active")) {
        sort_groups_by_active(&mut groups);
    }
    if json {
        // PER-025 AC #6: default `channels --json` adds `last_post_at`
        // to the grouped multi-team shape via Channel's serde
        // (`Option<i64>` → `null` on None, deterministic shape). This
        // path serializes the grouped TeamChannels structure as-is.
        println!(
            "{}",
            profile_diagnostics::pretty(&serde_json::json!({ "teams": groups }))?
        );
    } else {
        print!("{}", render_team_channels_human(&groups));
    }
    Ok(())
}

impl HumanReadable for Vec<DmConversation> {
    fn to_human_string(&self) -> String {
        let mut lines = self
            .iter()
            .map(|conversation| {
                format!(
                    "{} {} {}",
                    format_dm_timestamp(conversation.last_post_at),
                    conversation.id,
                    conversation.name,
                )
            })
            .collect::<Vec<_>>();

        lines.push(String::new());
        lines.push("Use 'chanvoy dm read <username>' to read a conversation.".to_string());
        lines.join("\n")
    }
}

impl HumanReadable for Message {
    fn to_human_string(&self) -> String {
        format_message(self)
    }
}

impl HumanReadable for Vec<Message> {
    fn to_human_string(&self) -> String {
        self.iter()
            .map(format_message)
            .collect::<Vec<_>>()
            .join("\n")
    }
}

impl HumanReadable for Vec<Notification> {
    fn to_human_string(&self) -> String {
        if self.is_empty() {
            return "(no notifications)".to_string();
        }
        self.iter()
            .map(|notification| format_message(&notification.message))
            .collect::<Vec<_>>()
            .join("\n")
    }
}

impl HumanReadable for CheckResult {
    fn to_human_string(&self) -> String {
        if self.has_new_messages {
            format!(
                "new: {} newest={} anchor={} source={}",
                self.count,
                self.newest_post_id.clone().unwrap_or_default(),
                self.anchor.clone().unwrap_or_else(|| "none".to_string()),
                self.anchor_source,
            )
        } else {
            format!(
                "new: 0 anchor={} source={}",
                self.anchor.clone().unwrap_or_else(|| "none".to_string()),
                self.anchor_source,
            )
        }
    }
}

impl HumanReadable for UnreadNotifications {
    fn to_human_string(&self) -> String {
        format!("unread: {}", self.count)
    }
}

impl HumanReadable for WaitResult {
    fn to_human_string(&self) -> String {
        self.messages
            .iter()
            .map(format_message)
            .collect::<Vec<_>>()
            .join("\n")
    }
}

impl HumanReadable for WaitDmV1Result {
    fn to_human_string(&self) -> String {
        let header = format!("dm @{} ({})", self.peer_username, self.dm_name);
        let body = self
            .messages
            .iter()
            .map(format_message)
            .collect::<Vec<_>>()
            .join("\n");
        format!("{header}\n{body}")
    }
}

impl HumanReadable for WaitInboxV1Result {
    fn to_human_string(&self) -> String {
        let header = format!(
            "inbox @{} ({}) post={} cursor={}",
            self.peer_username, self.dm_name, self.matched_post_id, self.next_inbox_cursor
        );
        let body = self
            .messages
            .iter()
            .map(format_message)
            .collect::<Vec<_>>()
            .join("\n");
        format!("{header}\n{body}")
    }
}

impl HumanReadable for WaitChannelsResult {
    fn to_human_string(&self) -> String {
        let header = format!("matched {}", self.matched_channel.qualified());
        let body = self
            .messages
            .iter()
            .map(format_message)
            .collect::<Vec<_>>()
            .join("\n");
        format!("{header}\n{body}")
    }
}

impl HumanReadable for AckResult {
    fn to_human_string(&self) -> String {
        match &self.cursor_post_id {
            Some(post_id) => format!(
                "ack: {}/{} cursor advanced to {}",
                self.team, self.channel, post_id
            ),
            None => format!(
                "ack: {}/{} channel has no posts; cursor unchanged",
                self.team, self.channel
            ),
        }
    }
}

impl HumanReadable for ReactionResult {
    fn to_human_string(&self) -> String {
        // PER-024 verb-shape note: the same human format works for
        // both `react` and `unreact` because the result struct
        // doesn't carry a verb discriminator — `ok: true` is the
        // operator-facing contract on either path.
        format!(
            "ok: {}/{} {} on post {}",
            self.team, self.channel, self.emoji, self.post_id
        )
    }
}

impl HumanReadable for PinResult {
    fn to_human_string(&self) -> String {
        // PER-034 §Output formats: human-readable form is
        // `pinned: <post-id-short> in <team>/<channel>`.
        let short = short_post_id(&self.post_id);
        format!("pinned: {} in {}/{}", short, self.team, self.channel)
    }
}

impl HumanReadable for UnpinResult {
    fn to_human_string(&self) -> String {
        let short = short_post_id(&self.post_id);
        format!("unpinned: {} in {}/{}", short, self.team, self.channel)
    }
}

/// PER-034: shorten an MM post-id for the human-readable output.
/// First 8 hex chars are sufficient for operator-visible
/// disambiguation; full IDs land in `--json` output.
fn short_post_id(id: &str) -> &str {
    id.get(..8).unwrap_or(id)
}

impl HumanReadable for SearchResult {
    fn to_human_string(&self) -> String {
        if self.posts.is_empty() {
            return format!("no matches in {}/{}", self.team, self.channel);
        }
        let header = format!(
            "{} match(es) in {}/{}:",
            self.posts.len(),
            self.team,
            self.channel
        );
        let lines: Vec<String> = std::iter::once(header)
            .chain(self.posts.iter().map(format_message))
            .collect();
        lines.join("\n")
    }
}

impl HumanReadable for Vec<Profile> {
    fn to_human_string(&self) -> String {
        self.iter()
            .map(|profile| format!("{} ({}/{})", profile.name, profile.scope, profile.role))
            .collect::<Vec<_>>()
            .join("\n")
    }
}

impl HumanReadable for Channel {
    fn to_human_string(&self) -> String {
        format!("created: #{} ({})", self.name, self.id)
    }
}

impl HumanReadable for ProfileStatus {
    fn to_human_string(&self) -> String {
        format!(
            "profile: {}\nrole: {}\nscope: {}\nbot: {}\nserver: {}\nsocket: {}",
            self.profile_name,
            self.role,
            self.scope,
            self.bot_username,
            self.server_url,
            self.socket_path.display()
        )
    }
}

impl HumanReadable for DaemonStatus {
    fn to_human_string(&self) -> String {
        let mut out = format!(
            "profile: {}\nsocket: {}\nmattermost_username: {}\nmattermost_ok: {}",
            self.profile_name,
            self.socket_path.display(),
            self.mattermost_username,
            self.mattermost_ok
        );
        out.push_str(&format!(
            "\ndaemon_version: {}",
            self.binary
                .as_ref()
                .map(|binary| binary.version.as_str())
                .unwrap_or("unknown")
        ));
        if let Some(bin) = &self.binary {
            out.push_str(&format!("\nbinary_commit: {}", bin.commit_short));
            if let Some(dirty) = bin.dirty {
                out.push_str(&format!("\nbinary_dirty: {dirty}"));
            }
        }
        if let Some(h) = self.health {
            out.push_str(&format!("\nhealth: {}", health_label(h)));
        }
        if let Some(state) = self.ws_connection_state {
            out.push_str(&format!("\nws_state: {}", ws_state_label(state)));
        }
        if let Some(rc) = self.ws_reconnect_count {
            out.push_str(&format!("\nreconnect_count: {}", rc));
        }
        if let Some(last_event) = self.ws_last_event_at {
            out.push_str(&format!(
                "\nws_last_event_at: {}",
                format_timestamp(last_event)
            ));
        }
        if let Some(last_disc) = self.ws_last_disconnect_at {
            out.push_str(&format!(
                "\nws_last_disconnect_at: {}",
                format_timestamp(last_disc)
            ));
        }
        if let Some(last_rec) = self.ws_last_recovered_at {
            out.push_str(&format!(
                "\nws_last_recovered_at: {}",
                format_timestamp(last_rec)
            ));
        }
        if self.ws_suspected_gap == Some(true) {
            out.push_str("\nsuspected_gap: yes");
        }
        if self.ws_catchup_in_flight == Some(true) {
            out.push_str("\nws_catchup_in_flight: yes");
        }
        if let Some(closed) = self.ws_observation_admission_closed {
            out.push_str(&format!("\nws_observation_admission_closed: {closed}"));
        }
        if let Some(err) = &self.mattermost_last_error {
            out.push_str(&format!("\nmattermost_last_error: {}", err));
        }
        out
    }
}

fn health_label(h: DaemonHealthState) -> &'static str {
    match h {
        DaemonHealthState::Healthy => "healthy",
        DaemonHealthState::Connecting => "connecting",
        DaemonHealthState::Degraded => "degraded",
        DaemonHealthState::Disconnected => "disconnected",
        DaemonHealthState::Recovering => "recovering",
    }
}

fn ws_state_label(s: WsConnectionState) -> &'static str {
    match s {
        WsConnectionState::Disconnected => "disconnected",
        WsConnectionState::Connecting => "connecting",
        WsConnectionState::Healthy => "healthy",
        WsConnectionState::Degraded => "degraded",
    }
}

/// The post id is on every row so an operator reading without `--json`
/// can hand a citation straight to `show`, `thread`, or `post
/// --reply-to`. It is the full id, not a shortened one, because it has
/// to be copy-pasteable.
///
/// `root=` is on every row too, including top-level posts, where it
/// repeats the post's own id. The repetition is the point: `--reply-to`
/// takes a thread root, and a row with no `root=` leaves the operator
/// to infer that the id doubles as the root. Reading a row must not
/// require knowing that rule — the row states which thread it belongs
/// to, and a top-level post belongs to its own. This matches the
/// `--json` shape, where `root_id` is populated on every message.
///
/// The one omission is a root that is genuinely unknown, which arrives
/// as an empty string from a daemon older than the field. `root=` with
/// nothing after it would read as a citable value; leaving it off says
/// what is true, which is that this row cannot tell you.
fn format_message(message: &Message) -> String {
    let mut crumb = format!("id={}", message.id);
    if !message.root_id.is_empty() {
        crumb.push_str(&format!(" root={}", message.root_id));
    }
    format!(
        "{} [{}] {}\n{}\n---",
        format_timestamp(message.create_at),
        message.username,
        crumb,
        message.message
    )
}

fn format_timestamp(millis: i64) -> String {
    match offset_datetime_from_millis(millis) {
        Some(timestamp) => timestamp
            .format(format_description!(
                "[year]-[month]-[day] [hour]:[minute]:[second]"
            ))
            .unwrap_or_else(|_| millis.to_string()),
        None => millis.to_string(),
    }
}

fn format_dm_timestamp(millis: i64) -> String {
    match offset_datetime_from_millis(millis) {
        Some(timestamp) => timestamp
            .format(format_description!("[year]-[month]-[day] [hour]:[minute]"))
            .unwrap_or_else(|_| millis.to_string()),
        None => millis.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::CommandFactory;
    use std::ffi::OsStr;
    use std::sync::Mutex;

    /// Serialize env-mutating tests in this module. Cargo runs tests on
    /// multiple threads by default, and bare `env::set_var` /
    /// `env::remove_var` calls would otherwise race with each other and
    /// with any test that reads the same vars.
    static CONFIG_ENV_LOCK: Mutex<()> = Mutex::new(());

    #[test]
    fn wait_help_mentions_fan_in_channel_flag() {
        let mut cli = Cli::command();
        let wait = cli
            .find_subcommand_mut("wait")
            .expect("wait subcommand is present");
        let help = wait.render_long_help().to_string();
        assert!(
            help.contains("--channel") && help.contains("team/channel"),
            "wait help must document fan-in --channel: {help}"
        );
        assert!(
            help.contains("--after-channel"),
            "wait help must document --after-channel: {help}"
        );
        assert!(
            help.contains(WAIT_DM_HELP),
            "wait help must document --dm: {help}"
        );
        assert!(
            help.contains(WAIT_INBOX_HELP),
            "wait help must document --inbox: {help}"
        );
        assert!(
            help.contains("this bot is mentioned"),
            "wait help must document --mention: {help}"
        );
        assert!(
            help.contains("docs/guides/wait-follow.md"),
            "wait help must point at wait-follow.md: {help}"
        );
    }

    #[test]
    fn wait_help_names_follow_stream_contract() {
        let mut cli = Cli::command();
        let wait = cli
            .find_subcommand_mut("wait")
            .expect("wait subcommand is present");
        let help = wait.render_long_help().to_string();
        assert!(
            help.contains("stream") && help.contains("doorbell"),
            "wait help must say follow is a stream, not a doorbell: {help}"
        );
        assert!(
            help.contains("JSONL-only"),
            "wait help must say --follow-stdout is JSONL-only: {help}"
        );
        assert!(
            help.contains("exactly one sink"),
            "wait help must require exactly one sink: {help}"
        );
        assert!(
            help.contains("--profile"),
            "wait help must document --profile on a shared host: {help}"
        );
        assert!(
            help.contains("last live tip"),
            "wait help must say to resume from the last live tip: {help}"
        );
        assert!(
            !help.contains("JSONL bursts"),
            "wait help must not call one-message records bursts: {help}"
        );
    }

    #[test]
    fn wait_help_mentions_coalesce_default_off() {
        let mut cli = Cli::command();
        let wait = cli
            .find_subcommand_mut("wait")
            .expect("wait subcommand is present");
        let help = wait.render_long_help().to_string();
        assert!(
            help.contains("--coalesce") && help.contains("Default off"),
            "wait help must document --coalesce as default off: {help}"
        );
        assert!(
            help.contains("10s") && help.contains("32"),
            "wait help must state the 10s / 32-message cap: {help}"
        );
        assert!(
            help.contains("recommended 5s") || help.contains("Recommended 5s"),
            "wait help must recommend 5s: {help}"
        );
        assert!(
            !help.contains("coalesce is on by default"),
            "wait help must not claim coalesce is on by default: {help}"
        );
    }

    #[test]
    fn parse_coalesce_ms_accepts_ten_seconds_and_refuses_eleven() {
        assert_eq!(parse_coalesce_ms("5").unwrap(), 5000);
        assert_eq!(parse_coalesce_ms("5s").unwrap(), 5000);
        assert_eq!(parse_coalesce_ms("8s").unwrap(), 8000);
        assert_eq!(parse_coalesce_ms("10s").unwrap(), 10_000);
        assert!(parse_coalesce_ms("0").is_err());
        assert!(parse_coalesce_ms("0s").is_err());
        assert!(parse_coalesce_ms("11s").is_err());
        assert!(parse_coalesce_ms("10001").is_err());
    }

    #[test]
    fn wait_coalesce_requires_follow() {
        let err =
            Cli::try_parse_from(["chanvoy", "wait", "brief", "--coalesce", "5s"]).unwrap_err();
        let text = err.to_string();
        assert!(
            text.contains("follow") || text.contains("--follow"),
            "bare --coalesce must require --follow: {text}"
        );
        let inbox =
            Cli::try_parse_from(["chanvoy", "wait", "--inbox", "--coalesce", "5s"]).unwrap_err();
        let inbox_text = inbox.to_string();
        assert!(
            inbox_text.contains("follow") || inbox_text.contains("--follow"),
            "--inbox --coalesce must require --follow: {inbox_text}"
        );
    }

    #[test]
    fn fan_in_cli_shape_refuses_mix_bare_and_counts() {
        let timeout = "10s".to_string();
        let mix = WaitArgs {
            channel: Some("brief".into()),
            channels: vec!["org/a".into(), "org/b".into()],
            after_channels: vec![],
            timeout: timeout.clone(),
            contains: None,
            pattern: None,
            mention: false,
            after: None,
            team: None,
            replace_wait: None,
            follow: false,
            out: None,
            follow_stdout: false,
            coalesce: None,
            dm: None,
            inbox: false,
        };
        assert!(build_fan_in_params(&mix, 10).is_err());

        let bare = WaitArgs {
            channel: None,
            channels: vec!["brief".into(), "org/b".into()],
            after_channels: vec![],
            timeout: timeout.clone(),
            contains: None,
            pattern: None,
            mention: false,
            after: None,
            team: None,
            replace_wait: None,
            follow: false,
            out: None,
            follow_stdout: false,
            coalesce: None,
            dm: None,
            inbox: false,
        };
        assert!(build_fan_in_params(&bare, 10).is_err());

        let one = WaitArgs {
            channel: None,
            channels: vec!["org/a".into()],
            after_channels: vec![],
            timeout: timeout.clone(),
            contains: None,
            pattern: None,
            mention: false,
            after: None,
            team: None,
            replace_wait: None,
            follow: false,
            out: None,
            follow_stdout: false,
            coalesce: None,
            dm: None,
            inbox: false,
        };
        assert!(build_fan_in_params(&one, 10).is_err());

        let mut nine = Vec::new();
        for i in 0..9 {
            nine.push(format!("org/c{i}"));
        }
        let too_many = WaitArgs {
            channel: None,
            channels: nine,
            after_channels: vec![],
            timeout: timeout.clone(),
            contains: None,
            pattern: None,
            mention: false,
            after: None,
            team: None,
            replace_wait: None,
            follow: false,
            out: None,
            follow_stdout: false,
            coalesce: None,
            dm: None,
            inbox: false,
        };
        assert!(build_fan_in_params(&too_many, 10).is_err());

        let after_single = WaitArgs {
            channel: None,
            channels: vec!["org/a".into(), "org/b".into()],
            after_channels: vec![],
            timeout: timeout.clone(),
            contains: None,
            pattern: None,
            mention: false,
            after: Some("post".into()),
            team: None,
            replace_wait: None,
            follow: false,
            out: None,
            follow_stdout: false,
            coalesce: None,
            dm: None,
            inbox: false,
        };
        assert!(build_fan_in_params(&after_single, 10).is_err());

        let unmatched = WaitArgs {
            channel: None,
            channels: vec!["org/a".into(), "org/b".into()],
            after_channels: vec!["org/z=post".into()],
            timeout: timeout.clone(),
            contains: None,
            pattern: None,
            mention: false,
            after: None,
            team: None,
            replace_wait: None,
            follow: false,
            out: None,
            follow_stdout: false,
            coalesce: None,
            dm: None,
            inbox: false,
        };
        assert!(build_fan_in_params(&unmatched, 10).is_err());

        let ok = WaitArgs {
            channel: None,
            channels: vec!["org/a".into(), "org/b".into()],
            after_channels: vec!["org/a=post1".into()],
            timeout,
            contains: Some("ASSENT".into()),
            pattern: None,
            mention: false,
            after: None,
            team: None,
            replace_wait: None,
            follow: false,
            out: None,
            follow_stdout: false,
            coalesce: None,
            dm: None,
            inbox: false,
        };
        let params = build_fan_in_params(&ok, 30).expect("valid fan-in");
        assert_eq!(params.arms.len(), 2);
        assert_eq!(params.arms[0].after.as_deref(), Some("post1"));
        assert_eq!(params.contains.as_deref(), Some("ASSENT"));
    }

    #[test]
    fn wait_help_states_filter_source_and_compiled_regex_bounds() {
        let mut cli = Cli::command();
        let wait = cli
            .find_subcommand_mut("wait")
            .expect("wait subcommand is present");
        let help = wait.render_long_help().to_string();

        assert!(
            help.contains("256 UTF-8 bytes"),
            "wait help must state the source-size bound: {help}"
        );
        assert!(
            help.contains("64 KiB"),
            "wait help must state the compiled-regex bound: {help}"
        );
        assert!(
            help.contains("this profile daemon") || help.contains("profile daemon"),
            "wait help must stay profile-local: {help}"
        );
        assert!(
            help.contains("not a host-wide") || help.contains("not a host-global"),
            "wait help must deny a host-global lock rather than claim one: {help}"
        );
    }

    /// A CLI that knows `show` / `thread` talking to a daemon that does
    /// not gets an actionable instruction, not a JSON-RPC code.
    ///
    /// This is a normal state after `make install`: the new binary is
    /// on PATH while the daemon still runs the old one. The message has
    /// to name the operator's verb and the exact commands that fix it,
    /// and it must not still be quoting the wire error underneath.
    #[test]
    fn an_unknown_method_from_an_old_daemon_names_the_daemon_restart() {
        for verb in ["show", "thread"] {
            let wire = DaemonError::Rpc {
                code: -32601,
                message: "unknown method get_post".to_string(),
                data: None,
            };
            let rendered = map_daemon_predates_verb(wire, verb).to_string();

            assert!(
                rendered.contains(&format!("`{verb}`")),
                "the message names the verb the operator typed: {rendered}"
            );
            assert!(
                rendered.contains("chanvoy daemon stop") && rendered.contains("chanvoy auto-setup"),
                "the message names both commands that resolve it: {rendered}"
            );
            assert!(
                !rendered.contains("-32601") && !rendered.contains("unknown method"),
                "the raw wire error must not survive the mapping: {rendered}"
            );
        }
    }

    /// The mapping is narrow. Any other daemon failure keeps its own
    /// diagnostic — a refused post, a missing channel, or a dead socket
    /// must never be reported as "restart the daemon".
    #[test]
    fn other_daemon_failures_are_not_reported_as_a_stale_daemon() {
        for error in [
            DaemonError::Rpc {
                code: -32000,
                message: "anchor post p-1 is not in channel bravo-team".to_string(),
                data: None,
            },
            DaemonError::NotRunning("/run/chanvoy/profile.sock".to_string()),
        ] {
            let original = error.to_string();
            let rendered = map_daemon_predates_verb(error, "show").to_string();

            assert_eq!(
                rendered, original,
                "an unrelated failure must pass through unchanged"
            );
            assert!(
                !rendered.contains("chanvoy auto-setup"),
                "restarting the daemon is not the advice here: {rendered}"
            );
        }
    }

    #[test]
    fn format_last_active_buckets() {
        let now = 1_700_000_000_000i64;
        // Missing / zero — `—` per AC #5.
        assert_eq!(format_last_active(None, now), "—");
        assert_eq!(format_last_active(Some(0), now), "—");
        // Sub-minute, minute, hour, day, week, year buckets.
        assert_eq!(format_last_active(Some(now - 30_000), now), "30s ago");
        assert_eq!(format_last_active(Some(now - 5 * 60_000), now), "5m ago");
        assert_eq!(format_last_active(Some(now - 4 * 3_600_000), now), "4h ago");
        assert_eq!(
            format_last_active(Some(now - 2 * 86_400_000), now),
            "2d ago"
        );
        assert_eq!(
            format_last_active(Some(now - 14 * 86_400_000), now),
            "2w ago"
        );
        assert_eq!(
            format_last_active(Some(now - 730 * 86_400_000), now),
            "2y ago"
        );
    }

    #[test]
    fn format_last_active_clock_skew_renders_just_now() {
        // Future timestamp (clock skew) should not render as a
        // negative duration.
        let now = 1_700_000_000_000i64;
        assert_eq!(format_last_active(Some(now + 5_000), now), "just now");
    }

    #[test]
    fn sort_groups_by_active_within_group_only() {
        use chanvoy_core::TeamChannels;
        let mut groups = vec![
            TeamChannels {
                team_id: "t1".to_string(),
                team_name: "team-a".to_string(),
                team_display_name: "Team A".to_string(),
                channels: vec![
                    Channel {
                        id: "c1".to_string(),
                        name: "old".to_string(),
                        display_name: "old".to_string(),
                        channel_type: "O".to_string(),
                        last_post_at: Some(100),
                    },
                    Channel {
                        id: "c2".to_string(),
                        name: "newer".to_string(),
                        display_name: "newer".to_string(),
                        channel_type: "O".to_string(),
                        last_post_at: Some(500),
                    },
                    Channel {
                        id: "c3".to_string(),
                        name: "never".to_string(),
                        display_name: "never".to_string(),
                        channel_type: "O".to_string(),
                        last_post_at: None,
                    },
                ],
            },
            TeamChannels {
                team_id: "t2".to_string(),
                team_name: "team-b".to_string(),
                team_display_name: "Team B".to_string(),
                channels: vec![Channel {
                    id: "c4".to_string(),
                    name: "only".to_string(),
                    display_name: "only".to_string(),
                    channel_type: "O".to_string(),
                    last_post_at: Some(300),
                }],
            },
        ];

        sort_groups_by_active(&mut groups);

        // Group order itself preserved (NOT flattened) per AC #5.
        assert_eq!(groups[0].team_name, "team-a");
        assert_eq!(groups[1].team_name, "team-b");
        // Within team-a: most-recent first, never-active last.
        let names: Vec<&str> = groups[0].channels.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(names, vec!["newer", "old", "never"]);
    }

    // Regression test: the human `chanvoy attention list` output
    // must surface `AttentionListResult.quarantined` so operators
    // using the default text mode see legacy cursors that the
    // cross-team migration couldn't bind cleanly. Pre-fix, the JSON
    // output exposed the field but `render_attention_list_text`
    // ignored it.
    #[test]
    fn devrev_pr17_attention_list_renderer_surfaces_quarantined() {
        use chanvoy_core::{
            AttentionListResult, AttentionMentionEntry, AttentionSource, QuarantinedCursor,
        };

        let result = AttentionListResult {
            profile: "bravo-devlead-lanytehq".to_string(),
            channels: Vec::new(),
            mentions: AttentionMentionEntry {
                source: AttentionSource::NoAnchor,
                newest_seen: None,
                updated_at: None,
            },
            quarantined: vec![QuarantinedCursor {
                legacy_channel_name: "general".to_string(),
                ambiguous_teams: vec!["org-lanytehq".to_string(), "3-leaps-operations".to_string()],
                state: chanvoy_core::ChannelCursorState::default(),
                quarantined_at: 1_777_500_000_000,
            }],
        };

        let rendered = render_attention_list_text(&result);

        assert!(
            rendered.contains("quarantined (1 record):"),
            "renderer must surface quarantined section header. got:\n{rendered}"
        );
        assert!(
            rendered.contains("LEGACY_NAME"),
            "renderer must include the column header. got:\n{rendered}"
        );
        assert!(
            rendered.contains("general"),
            "renderer must include the legacy channel name. got:\n{rendered}"
        );
        assert!(
            rendered.contains("org-lanytehq") && rendered.contains("3-leaps-operations"),
            "renderer must list both ambiguous teams. got:\n{rendered}"
        );
        assert!(
            rendered.contains("--team") || rendered.contains("<team>/<channel>"),
            "renderer must point operators at the disambiguation syntax. got:\n{rendered}"
        );
    }

    #[test]
    fn devrev_pr17_attention_list_renderer_omits_quarantined_when_empty() {
        // Symmetric: if there are no quarantined entries, the section
        // is omitted entirely (no spurious empty header).
        use chanvoy_core::{AttentionListResult, AttentionMentionEntry, AttentionSource};

        let result = AttentionListResult {
            profile: "bravo-devlead-lanytehq".to_string(),
            channels: Vec::new(),
            mentions: AttentionMentionEntry {
                source: AttentionSource::NoAnchor,
                newest_seen: None,
                updated_at: None,
            },
            quarantined: Vec::new(),
        };
        let rendered = render_attention_list_text(&result);
        assert!(
            !rendered.contains("quarantined"),
            "no quarantined section when the vec is empty. got:\n{rendered}"
        );
    }

    #[test]
    fn identity_uses_lanyte_chat_shape() {
        let identity = Identity {
            id: "user-id".to_string(),
            username: "agent-bravo-devlead".to_string(),
            is_bot: true,
            nickname: None,
            email: Some("agent-bravo-devlead@localhost".to_string()),
        };

        let printable = printable_identity(&identity);
        assert_eq!(printable["username"], "agent-bravo-devlead");
        assert_eq!(printable["id"], "user-id");
        assert_eq!(printable["is_bot"], true);
        assert_eq!(printable["email"], "agent-bravo-devlead@localhost");
    }

    #[test]
    fn identity_json_preserves_full_structured_fields() {
        let identity = Identity {
            id: "user-id".to_string(),
            username: "agent-bravo-devlead".to_string(),
            is_bot: true,
            nickname: Some("Bravo devlead".to_string()),
            email: None,
        };

        let rendered = serde_json::to_value(&identity).unwrap();
        assert_eq!(rendered["nickname"], "Bravo devlead");
        assert!(rendered["email"].is_null());
        assert_eq!(rendered["is_bot"], true);
    }

    #[test]
    fn channels_render_as_legacy_table() {
        let channels = vec![
            Channel {
                id: "dm-id".to_string(),
                name: "dm-channel".to_string(),
                display_name: String::new(),
                channel_type: "D".to_string(),
                last_post_at: None,
            },
            Channel {
                id: "chan-id".to_string(),
                name: "per-007".to_string(),
                display_name: "PER-007".to_string(),
                channel_type: "O".to_string(),
                last_post_at: None,
            },
        ];

        let rendered = channels.to_human_string();
        assert!(rendered.contains("dm-channel"));
        assert!(rendered.contains("per-007"));
        assert!(rendered.contains("PER-007"));
        assert!(rendered.contains("D"));
        assert!(rendered.contains("O"));
    }

    #[test]
    fn dms_render_with_helper_line() {
        let conversations = vec![DmConversation {
            id: "dm-id".to_string(),
            name: "user_a__user_b".to_string(),
            last_post_at: 1_744_327_700_000,
        }];

        let rendered = conversations.to_human_string();
        assert!(rendered.contains("dm-id"));
        assert!(rendered.contains("user_a__user_b"));
        assert!(rendered.contains("Use 'chanvoy dm read <username>' to read a conversation."));
    }

    #[test]
    fn dms_render_shows_twenty_rows() {
        let conversations = (0..20)
            .map(|idx| DmConversation {
                id: format!("dm-{idx}"),
                name: format!("user-{idx}"),
                last_post_at: 1_744_327_700_000 + idx,
            })
            .collect::<Vec<_>>();

        let rendered = conversations.to_human_string();
        assert!(rendered.contains("dm-19"));
        assert_eq!(
            rendered
                .lines()
                .filter(|line| line.starts_with("2025-"))
                .count(),
            20
        );
    }

    // The previous `env_profile_resolution_prefers_scope_match_over_name_match`
    // test exercised the legacy `derive_env_profile_name` function whose
    // role+scope-filter-then-fall-through logic was replaced in PER-012. The
    // equivalent contract — env-derived `${role}-${scope}` exact-name match
    // wins, including over sibling profiles sharing role+scope — is now
    // pinned by `chanvoy_core::tests::resolver::*` (see
    // `env_exact_name_wins_over_sibling_profiles_sharing_role_scope`).

    #[test]
    fn team_name_uses_mattermost_env_when_present() {
        let _lock = CONFIG_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        unsafe { env::set_var(OsStr::new("LANYTE_MM_TEAM"), OsStr::new("custom-team")) };
        assert_eq!(derive_team_name("lanytehq"), "custom-team");
        unsafe { env::remove_var(OsStr::new("LANYTE_MM_TEAM")) };
    }

    #[test]
    fn team_name_derives_org_scope_for_non_lanytehq_scope() {
        // PER-012: removed the silent fallback to `org-lanytehq`.
        // For scopes other than lanytehq the derived team must follow
        // the scope, not bias to the historical default.
        let _lock = CONFIG_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        unsafe { env::remove_var(OsStr::new("LANYTE_MM_TEAM")) };
        assert_eq!(derive_team_name("enacthq"), "org-enacthq");
        assert_eq!(derive_team_name("fulmenhq"), "org-fulmenhq");
        assert_eq!(derive_team_name("lanytehq"), "org-lanytehq");
    }

    #[test]
    fn profile_create_team_name_derives_from_scope_when_flag_absent() {
        // PER-012 AC #6 / devrev follow-up blocker: `profile create`
        // no longer hardcodes `org-lanytehq` as the team-name default
        // at the clap level. When --team-name is absent, derive from
        // the (required positional) scope arg.
        let args = ProfileCreateArgs {
            name: "delta-devlead-enacthq".into(),
            role: "delta-devlead".into(),
            scope: "enacthq".into(),
            bot_username: "agent-delta-devlead".into(),
            server_url: "https://mm.example.com".into(),
            env_name: "LANYTE_MM_TOKEN".into(),
            team_name: None,
            env_file: None,
            credential_mode: CliCredentialMode::EnvName,
            capability_class: CliCapabilityClass::Standard,
            activate: false,
        };
        let profile = profile_from_create_args(&args);
        assert_eq!(profile.team_name, "org-enacthq");
    }

    /// RAII guard for clean-bootstrap tests. `save_and_clear` snapshots
    /// the four env vars that participate in the resolver, clears them,
    /// and returns a guard whose `Drop` impl restores the prior values
    /// — including on panic-unwind paths. Combined with
    /// `CONFIG_ENV_LOCK` this prevents test-state leak across runs and
    /// keeps later tests from seeing the wrong failure if a current
    /// test panics mid-execution.
    struct EnvSnapshot {
        config_dir: Option<std::ffi::OsString>,
        role: Option<std::ffi::OsString>,
        scope: Option<std::ffi::OsString>,
        chanvoy_profile: Option<std::ffi::OsString>,
    }

    impl EnvSnapshot {
        fn save_and_clear(temp_config_dir: &std::path::Path) -> Self {
            let snap = Self {
                config_dir: env::var_os("CHANVOY_CONFIG_DIR"),
                role: env::var_os("LANYTE_AGENT_ROLE"),
                scope: env::var_os("LANYTE_AGENT_SCOPE"),
                chanvoy_profile: env::var_os("CHANVOY_PROFILE"),
            };
            unsafe {
                env::set_var(OsStr::new("CHANVOY_CONFIG_DIR"), temp_config_dir);
                env::remove_var(OsStr::new("LANYTE_AGENT_ROLE"));
                env::remove_var(OsStr::new("LANYTE_AGENT_SCOPE"));
                env::remove_var(OsStr::new("CHANVOY_PROFILE"));
            }
            snap
        }
    }

    impl Drop for EnvSnapshot {
        fn drop(&mut self) {
            // `take()` is the canonical way to move `Option<T>` out of
            // a `&mut self` borrow that `Drop::drop` provides.
            unsafe {
                restore_env("CHANVOY_CONFIG_DIR", self.config_dir.take());
                restore_env("LANYTE_AGENT_ROLE", self.role.take());
                restore_env("LANYTE_AGENT_SCOPE", self.scope.take());
                restore_env("CHANVOY_PROFILE", self.chanvoy_profile.take());
            }
        }
    }

    unsafe fn restore_env(name: &str, prior: Option<std::ffi::OsString>) {
        match prior {
            Some(v) => unsafe { env::set_var(OsStr::new(name), v) },
            None => unsafe { env::remove_var(OsStr::new(name)) },
        }
    }

    // Hold the env lock across `execute(cli).await` deliberately. The
    // lock serializes test functions that mutate process-global env;
    // dropping it before the await would let a parallel test mutate
    // env while our `execute` runs, breaking the bootstrap precondition.
    // Every grabber of this lock is a test function — no tokio task
    // competes for it — so the cross-await hold cannot deadlock here.
    #[allow(clippy::await_holding_lock)]
    #[tokio::test]
    async fn profile_list_succeeds_on_clean_bootstrap_with_no_env_no_profiles() {
        // secrev follow-up blocker: the centralized resolver was running
        // before every command except `auto-setup`, which broke
        // profile-management verbs that operate on storage directly. A
        // fresh operator (or new-org adopter) installing chanvoy and
        // running `chanvoy profile list` with empty config dir, no env,
        // and no daemons would hit `CannotResolve { available: [] }`
        // before the management surface ran. Bootstrap was unreachable.
        //
        // Post-fix: profile management dispatches before the resolver,
        // mirroring auto-setup's path.
        let dir = tempfile::tempdir().unwrap();
        let _lock = CONFIG_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let _env_snap = EnvSnapshot::save_and_clear(dir.path());
        let cli = Cli {
            profile: None,
            json: true,
            command: CommandSet::Profile(ProfileCommand::List),
        };
        // `_env_snap`'s Drop restores env at scope exit, including on
        // panic-unwind paths from `execute()` or `expect()`.
        execute(cli)
            .await
            .expect("profile list must succeed on clean bootstrap");
    }

    #[allow(clippy::await_holding_lock)]
    #[tokio::test]
    async fn profile_create_succeeds_on_clean_bootstrap_with_valid_args() {
        // PER-012A: closes the create-half of PER-012 AC #7. The list-
        // half sibling test pins that the management-verb resolver
        // bypass fixes empty-config enumeration; this test pins that
        // the same bypass fixes empty-config creation. Together they
        // establish the full fresh-bootstrap regression envelope
        // (secrev's original PER-012 finding).
        //
        // Also re-pins AC #6 (no `org-lanytehq` hardcoded default for
        // `--team-name`): we omit `--team-name` and assert the derived
        // value is `org-<scope>` from the positional scope arg.
        //
        // Pure storage-only test by design: no daemon, no Mattermost,
        // no token material. Dummy `--env-name` value avoids implying
        // `profile create` validates token material — that path is
        // `create-from-env`'s job, not `create`'s.
        let dir = tempfile::tempdir().unwrap();
        let _lock = CONFIG_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let _env_snap = EnvSnapshot::save_and_clear(dir.path());

        let create_args = ProfileCreateArgs {
            name: "delta-devlead-enacthq".into(),
            role: "delta-devlead".into(),
            scope: "enacthq".into(),
            bot_username: "agent-delta-devlead".into(),
            server_url: "https://mm.example.com".into(),
            env_name: "DUMMY_TOKEN_VAR".into(),
            team_name: None, // omitted -> re-pins AC #6 derivation
            env_file: None,
            credential_mode: CliCredentialMode::EnvName,
            capability_class: CliCapabilityClass::Standard,
            activate: false,
        };
        let cli = Cli {
            profile: None,
            json: true,
            command: CommandSet::Profile(ProfileCommand::Create(create_args)),
        };

        // `_env_snap`'s Drop restores env at scope exit, including
        // panic-unwind paths from any of the assertions below. Capture
        // `list_profiles()` while CHANVOY_CONFIG_DIR still points at
        // the tempdir (the env snapshot is restored on scope exit, not
        // here).
        execute(cli)
            .await
            .expect("profile create must succeed on clean bootstrap (resolver-bypass contract)");
        let profiles = chanvoy_core::list_profiles()
            .expect("list_profiles must succeed against the fresh config dir");
        let created = profiles
            .iter()
            .find(|p| p.name == "delta-devlead-enacthq")
            .expect("created profile must be present in list_profiles output");
        assert_eq!(created.role, "delta-devlead");
        assert_eq!(created.scope, "enacthq");
        assert_eq!(created.bot_username, "agent-delta-devlead");
        assert_eq!(created.env_name, "DUMMY_TOKEN_VAR");
        // AC #6 re-pin: with no `--team-name` flag, team must be
        // derived from the positional scope arg, not the historical
        // hardcoded `org-lanytehq` default.
        assert_eq!(created.team_name, "org-enacthq");
    }

    #[test]
    fn profile_create_team_name_uses_explicit_flag_when_provided() {
        let args = ProfileCreateArgs {
            name: "n".into(),
            role: "r".into(),
            scope: "enacthq".into(),
            bot_username: "b".into(),
            server_url: "https://mm.example.com".into(),
            env_name: "LANYTE_MM_TOKEN".into(),
            team_name: Some("custom-team".into()),
            env_file: None,
            credential_mode: CliCredentialMode::EnvName,
            capability_class: CliCapabilityClass::Standard,
            activate: false,
        };
        let profile = profile_from_create_args(&args);
        assert_eq!(profile.team_name, "custom-team");
    }

    #[test]
    fn check_result_renders_compact_probe_output() {
        let result = CheckResult {
            channel: "per-008".to_string(),
            anchor: Some("anchor-1".to_string()),
            anchor_source: "daemon_cursor".to_string(),
            has_new_messages: true,
            count: 3,
            newest_post_id: Some("post-3".to_string()),
        };

        assert_eq!(
            result.to_human_string(),
            "new: 3 newest=post-3 anchor=anchor-1 source=daemon_cursor"
        );
    }

    #[test]
    fn unread_notifications_render_as_count_only() {
        let unread = UnreadNotifications { count: 4 };
        assert_eq!(unread.to_human_string(), "unread: 4");
    }

    fn sample_profile() -> Profile {
        Profile {
            name: "bravo-devlead".to_string(),
            role: "bravo-devlead".to_string(),
            scope: "lanytehq".to_string(),
            provider: Provider::Mattermost,
            bot_username: "agent-bravo-devlead".to_string(),
            team_name: "org-lanytehq".to_string(),
            server_url: "https://mm.example.com".to_string(),
            env_name: "LANYTE_MM_TOKEN".to_string(),
            env_file: None,
            credential_mode: CredentialMode::EnvName,
            capability_class: CapabilityClass::Standard,
            monitored_channels: Vec::new(),
            ipc: None,
            reduce: None,
        }
    }

    #[test]
    fn decide_profile_action_creates_when_absent() {
        let desired = sample_profile();
        assert_eq!(decide_profile_action(&desired, None), ProfileAction::Create);
    }

    #[test]
    fn decide_profile_action_reuses_when_all_compared_fields_match() {
        let desired = sample_profile();
        let mut existing = sample_profile();
        // Non-compared fields diverging must still Reuse.
        existing.bot_username = "stale-username".to_string();
        existing.monitored_channels = vec!["extra-channel".to_string()];
        assert_eq!(
            decide_profile_action(&desired, Some(&existing)),
            ProfileAction::Reuse
        );
    }

    #[test]
    fn decide_profile_action_refreshes_on_refreshable_diff_only() {
        let mut desired = sample_profile();
        desired.env_name = "NEW_TOKEN_ENV".to_string();
        let existing = sample_profile();
        match decide_profile_action(&desired, Some(&existing)) {
            ProfileAction::Refresh(diff) => {
                assert_eq!(diff.len(), 1);
                assert_eq!(diff[0].field, "env_name");
            }
            other => panic!("expected Refresh, got {other:?}"),
        }
    }

    #[test]
    fn decide_profile_action_hard_errors_on_identity_drift() {
        let desired = sample_profile();
        let mut existing = sample_profile();
        existing.server_url = "https://old.example.com".to_string();
        existing.team_name = "old-team".to_string();
        match decide_profile_action(&desired, Some(&existing)) {
            ProfileAction::IdentityDrift(diff) => {
                let fields: Vec<&str> = diff.iter().map(|d| d.field.as_str()).collect();
                assert!(fields.contains(&"server_url"));
                assert!(fields.contains(&"team_name"));
                assert_eq!(fields.len(), 2);
            }
            other => panic!("expected IdentityDrift, got {other:?}"),
        }
    }

    #[test]
    fn identity_drift_takes_precedence_over_refreshable_diff() {
        // When both identity and refreshable fields differ, IdentityDrift wins so the
        // operator sees the hard-error rather than a silent refresh.
        let mut desired = sample_profile();
        desired.env_name = "NEW_TOKEN_ENV".to_string();
        let mut existing = sample_profile();
        existing.scope = "other-scope".to_string();
        match decide_profile_action(&desired, Some(&existing)) {
            ProfileAction::IdentityDrift(diff) => {
                let fields: Vec<&str> = diff.iter().map(|d| d.field.as_str()).collect();
                assert_eq!(fields, vec!["scope"]);
            }
            other => panic!("expected IdentityDrift, got {other:?}"),
        }
    }

    #[test]
    fn refreshable_diff_excludes_identity_and_non_env_fields() {
        let mut a = sample_profile();
        let mut b = sample_profile();
        a.name = "a-name".to_string();
        b.name = "b-name".to_string();
        a.bot_username = "bot-a".to_string();
        b.bot_username = "bot-b".to_string();
        a.monitored_channels = vec!["chan-a".to_string()];
        b.monitored_channels = vec!["chan-b".to_string()];
        assert!(refreshable_profile_diff(&a, &b).is_empty());
        assert!(identity_surface_diff(&a, &b).is_empty());
    }

    // ---- PER-035: reduction policy in auto-setup decide/merge logic ----

    fn reduce_to(name: &str) -> Option<chanvoy_core::ReducePolicy> {
        Some(chanvoy_core::ReducePolicy {
            use_profile: name.to_string(),
        })
    }

    #[test]
    fn changing_reduce_policy_is_a_refresh_not_identity_drift() {
        // A new/changed reduction target is a visible refresh — it does
        // not change WHO the profile authenticates as or its primary
        // team, so it must never hard-error as identity drift.
        let mut desired = sample_profile();
        desired.reduce = reduce_to("dataeng-galaxy");
        let existing = sample_profile(); // reduce: None
        match decide_profile_action(&desired, Some(&existing)) {
            ProfileAction::Refresh(diff) => {
                assert_eq!(diff.len(), 1);
                assert_eq!(diff[0].field, "reduce.use_profile");
                assert_eq!(diff[0].to, "dataeng-galaxy");
            }
            other => panic!("expected Refresh, got {other:?}"),
        }
    }

    #[test]
    fn omitting_reduce_flag_on_refresh_preserves_existing_policy() {
        // desired.reduce == None models "flag not passed". decide must
        // NOT register a spurious diff (Reuse), and merge-forward must
        // restore the existing policy so it is not wiped.
        let desired = sample_profile(); // reduce: None (flag omitted)
        let mut existing = sample_profile();
        existing.reduce = reduce_to("dataeng-galaxy");
        assert_eq!(
            decide_profile_action(&desired, Some(&existing)),
            ProfileAction::Reuse
        );
        let merged = merge_forward_for_refresh(desired, &existing);
        assert_eq!(
            merged.reduce.as_ref().map(|r| r.use_profile.as_str()),
            Some("dataeng-galaxy"),
            "omitting --reduce-profile must preserve the existing policy"
        );
    }

    #[test]
    fn unchanged_reduce_policy_reuses() {
        let mut desired = sample_profile();
        desired.reduce = reduce_to("dataeng-galaxy");
        let mut existing = sample_profile();
        existing.reduce = reduce_to("dataeng-galaxy");
        assert_eq!(
            decide_profile_action(&desired, Some(&existing)),
            ProfileAction::Reuse
        );
    }

    #[test]
    fn repointing_reduce_target_is_a_refresh() {
        let mut desired = sample_profile();
        desired.reduce = reduce_to("dataeng-galaxy-new");
        let mut existing = sample_profile();
        existing.reduce = reduce_to("dataeng-galaxy-old");
        match decide_profile_action(&desired, Some(&existing)) {
            ProfileAction::Refresh(diff) => {
                assert_eq!(diff.len(), 1);
                assert_eq!(diff[0].field, "reduce.use_profile");
                assert_eq!(diff[0].from, "dataeng-galaxy-old");
                assert_eq!(diff[0].to, "dataeng-galaxy-new");
            }
            other => panic!("expected Refresh, got {other:?}"),
        }
    }

    #[test]
    fn check_token_available_maps_missing_env_to_bootstrap() {
        // devrev finding #2 (chanvoy#7): missing token env is an env-input failure
        // (exit 2), not a remote preflight failure (exit 3). Pin the mapping.
        let unique = "CHANVOY_UNSET_TOKEN_FOR_UNIT_TEST_98765_XYZ";
        unsafe { env::remove_var(unique) };
        let profile = Profile {
            name: "test".to_string(),
            role: "test".to_string(),
            scope: "test".to_string(),
            provider: Provider::Mattermost,
            bot_username: String::new(),
            team_name: "t".to_string(),
            server_url: "https://mm.example.com".to_string(),
            env_name: unique.to_string(),
            env_file: None,
            credential_mode: CredentialMode::EnvName,
            capability_class: CapabilityClass::Standard,
            monitored_channels: Vec::new(),
            ipc: None,
            reduce: None,
        };
        let err = check_token_available(&profile).expect_err("must fail when env unset");
        assert!(
            matches!(err, CliError::Bootstrap(_)),
            "expected Bootstrap (maps to EXIT_ENV_INPUT), got {err:?}"
        );
    }

    /// CHAN-TASK-001 / devrev round 3: the unconfirmed-termination diagnostic
    /// must never carry the reaped-and-cleared guarantee. The classifier is
    /// pure, so the wording contract is unit-testable even though the branch
    /// that reaches it needs a wedged child plus a failing `kill()`.
    #[test]
    fn unconfirmed_termination_never_claims_a_clean_sweep() {
        let err = daemon_child_startup_error(
            "unit-profile",
            SpawnFailure::TerminationUnconfirmed {
                pid: Some(4242),
                detail: "operation not permitted; child still running after the kill attempt"
                    .to_string(),
            },
            HandoffObservation::Absent,
        );
        let CliError::DaemonStartup { profile, detail } = err else {
            panic!("expected DaemonStartup");
        };
        assert_eq!(profile, "unit-profile");
        assert!(
            detail.contains("could not be confirmed terminated") && detail.contains("4242"),
            "operator must be told termination is unconfirmed, and which pid to check: {detail}"
        );
        assert!(
            detail.contains("left in place"),
            "diagnostic must say the runtime state was preserved: {detail}"
        );
        for lie in [
            "has been reaped",
            "residue cleared",
            "terminated and reaped",
            "daemon serve",
            "daemon start",
        ] {
            assert!(
                !detail.contains(lie),
                "unconfirmed termination must not claim {lie:?}: {detail}"
            );
        }
    }

    /// The confirmed paths keep their stronger wording — the point of the
    /// split is that each outcome says only what is true of it.
    #[test]
    fn confirmed_termination_paths_state_the_cleanup_they_performed() {
        let wedged = daemon_child_startup_error(
            "unit-profile",
            SpawnFailure::WedgedAndTerminated,
            HandoffObservation::Present,
        );
        let CliError::DaemonStartup { detail, .. } = wedged else {
            panic!("expected DaemonStartup");
        };
        assert!(
            detail.contains("terminated and reaped") && !detail.contains("exited on its own"),
            "wedged-and-killed must not read as a self-inflicted crash: {detail}"
        );
        assert!(
            detail.contains("bootstrap handoff path was present at finalization"),
            "only observed handoff state may be reported: {detail}"
        );
        assert!(
            detail.contains("RUST_LOG=info chanvoy --profile unit-profile daemon serve")
                && detail.contains("RUST_LOG=debug")
                && detail.contains("Ctrl-C"),
            "startup failure must provide an actionable foreground diagnostic recipe: {detail}"
        );
        assert!(
            !detail.contains("WebSocket"),
            "post-readiness websocket setup must not be named as a local startup blocker: {detail}"
        );
    }

    #[test]
    fn startup_uncertainty_has_no_retry_recipe_or_identity_inference() {
        for handoff in [
            HandoffObservation::Present,
            HandoffObservation::Absent,
            HandoffObservation::Unconfirmed,
        ] {
            let error = daemon_child_startup_error(
                "synthetic-profile",
                SpawnFailure::CleanupUnconfirmed { pid: Some(4242) },
                handoff,
            );
            let detail = error.to_string();
            assert!(
                detail.contains("child death confirmed")
                    && detail.contains("cleanup local-unconfirmed")
            );
            assert!(
                detail.contains("ownership/liveness")
                    && detail.contains("does not authorize another startup")
            );
            assert!(detail.contains("child identity resolution cannot be inferred"));
            for lie in [
                "daemon serve",
                "daemon start`",
                "failed past identity",
                "after consuming",
                "before consuming",
                "startup residue cleared",
            ] {
                assert!(
                    !detail.contains(lie),
                    "uncertain receipt must not claim {lie}: {detail}"
                );
            }
        }
        let detail = daemon_child_startup_error(
            "synthetic-profile",
            SpawnFailure::WedgedAndTerminated,
            HandoffObservation::Absent,
        )
        .to_string();
        assert!(detail.contains("path was absent") && detail.contains("cannot be inferred"));
        assert!(!detail.contains("past identity resolution"));
        assert!(!detail.contains("after consuming"));
    }

    #[test]
    fn handoff_observation_is_nonfollowing_and_unknown_is_not_absent() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("handoff.json");
        assert_eq!(observe_handoff_path(&path), HandoffObservation::Absent);
        std::os::unix::fs::symlink("synthetic-missing-target", &path).unwrap();
        let inode = std::fs::symlink_metadata(&path).unwrap().ino();
        assert_eq!(observe_handoff_path(&path), HandoffObservation::Present);
        assert_eq!(std::fs::symlink_metadata(&path).unwrap().ino(), inode);
        std::fs::remove_file(&path).unwrap();
        std::fs::write(&path, "synthetic-secret-body").unwrap();
        assert_eq!(observe_handoff_path(&path), HandoffObservation::Present);
        assert_eq!(
            observe_handoff_path(&path.join("child")),
            HandoffObservation::Unconfirmed
        );
        assert_eq!(
            std::fs::read_to_string(&path).unwrap(),
            "synthetic-secret-body"
        );
    }

    #[test]
    fn merge_forward_preserves_non_env_fields() {
        // devrev item #3: refresh path must not wipe monitored_channels / ipc.
        let mut existing = sample_profile();
        existing.monitored_channels = vec!["per-008".to_string(), "per-009".to_string()];
        existing.env_file = Some(PathBuf::from("/secrets/bravo.env"));
        let mut desired = sample_profile();
        desired.env_name = "REFRESHED_TOKEN_ENV".to_string();
        // Desired comes from env — env does not populate monitored_channels or env_file.
        assert!(desired.monitored_channels.is_empty());
        assert_eq!(desired.env_file, None);

        let merged = merge_forward_for_refresh(desired, &existing);
        assert_eq!(merged.monitored_channels, existing.monitored_channels);
        assert_eq!(merged.env_file, existing.env_file);
        // Env-owned field still took the desired value.
        assert_eq!(merged.env_name, "REFRESHED_TOKEN_ENV");
    }

    // ---- PER-036: message-body input resolution ----

    #[test]
    fn resolve_message_body_passes_literal_positional_through() {
        // Existing behavior: a literal positional message is returned
        // verbatim with no validation (AC #4, no breaking change).
        let body = resolve_message_body(Some("hello world"), None).unwrap();
        assert_eq!(body, "hello world");
    }

    #[test]
    fn resolve_message_body_rejects_no_source() {
        // AC #6: zero sources is a clear error.
        let err = resolve_message_body(None, None).expect_err("no source must error");
        assert!(matches!(err, CliError::Bootstrap(ref m) if m.contains("no message body")));
    }

    #[test]
    fn resolve_message_body_rejects_multiple_sources() {
        // AC #5: positional + --message-file is a mutex violation.
        let err = resolve_message_body(Some("hi"), Some(Path::new("/tmp/x.md")))
            .expect_err("positional + file must conflict");
        assert!(
            matches!(err, CliError::Bootstrap(ref m) if m.contains("more than one message source"))
        );
        // stdin (`-`) + --message-file is also a conflict.
        let err = resolve_message_body(Some("-"), Some(Path::new("/tmp/x.md")))
            .expect_err("stdin + file must conflict");
        assert!(matches!(err, CliError::Bootstrap(_)));
    }

    #[test]
    fn read_message_file_happy_preserves_bytes_verbatim() {
        // AC #1: multi-line markdown with newlines, backticks, and
        // shell-special characters survives byte-for-byte, including the
        // trailing newline (preserve-verbatim lean).
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("body.md");
        let content = "# Title\n\nLine with `backtick` and $VAR and ! and \"quotes\".\n";
        std::fs::write(&path, content).unwrap();
        let body = read_message_file(&path).unwrap();
        assert_eq!(body, content);
    }

    #[test]
    fn read_message_file_errors_name_the_path() {
        // AC #7: not-found, empty, whitespace-only each produce a clear
        // diagnostic naming the path.
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("nope.md");
        let err = read_message_file(&missing).expect_err("missing file must error");
        assert!(
            matches!(err, CliError::Bootstrap(ref m) if m.contains("not found") && m.contains("nope.md"))
        );

        let empty = dir.path().join("empty.md");
        std::fs::write(&empty, "").unwrap();
        let err = read_message_file(&empty).expect_err("empty file must error");
        assert!(matches!(err, CliError::Bootstrap(ref m) if m.contains("empty")));

        let ws = dir.path().join("ws.md");
        std::fs::write(&ws, "   \n\t\n").unwrap();
        let err = read_message_file(&ws).expect_err("whitespace-only file must error");
        assert!(
            matches!(err, CliError::Bootstrap(ref m) if m.contains("empty") || m.contains("whitespace"))
        );
    }

    #[test]
    fn read_message_file_rejects_non_utf8() {
        // AC #7: binary / non-UTF-8 content is rejected with a clear
        // diagnostic, not posted.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("binary.bin");
        std::fs::write(&path, [0xff, 0xfe, 0x00, 0x80]).unwrap();
        let err = read_message_file(&path).expect_err("non-UTF-8 must error");
        assert!(matches!(err, CliError::Bootstrap(ref m) if m.contains("UTF-8")));
    }

    #[test]
    fn read_message_from_reader_rejects_tty() {
        // AC #9: `-` on an interactive TTY (no pipe) errors clearly.
        let err = read_message_from_reader(true, &b"ignored"[..]).expect_err("TTY must error");
        assert!(matches!(err, CliError::Bootstrap(ref m) if m.contains("TTY")));
    }

    #[test]
    fn read_message_from_reader_reads_piped_stdin() {
        // AC #2: piped stdin body is read verbatim.
        let body = read_message_from_reader(false, &b"piped message\n"[..]).unwrap();
        assert_eq!(body, "piped message\n");
    }

    #[test]
    fn read_message_from_reader_rejects_empty_pipe() {
        let err = read_message_from_reader(false, &b""[..]).expect_err("empty stdin must error");
        assert!(matches!(err, CliError::Bootstrap(ref m) if m.contains("no message body")));
    }

    #[test]
    fn map_post_error_normalizes_length_rejections() {
        // AC #8: a length-related MM error is normalized to name the
        // char count + the Posts.MaxPostSize setting; other errors pass
        // through unchanged.
        let length_err = CliError::Bootstrap(
            "rpc error -32000: api error 400: Post message exceeds the maximum permitted length"
                .to_string(),
        );
        let mapped = map_post_error(length_err, 20000);
        let text = mapped.to_string();
        assert!(
            text.contains("20000"),
            "must name the char count; got: {text}"
        );
        assert!(
            text.contains("Posts.MaxPostSize"),
            "must point at the setting; got: {text}"
        );

        let other = CliError::Bootstrap("rpc error -32000: api error 403: forbidden".to_string());
        let mapped = map_post_error(other, 10);
        assert!(
            !mapped.to_string().contains("Posts.MaxPostSize"),
            "non-length errors must pass through unchanged"
        );
    }

    // ---- PER-036 hardening (devrev PR #38): bounded reads ----

    #[test]
    fn read_message_file_rejects_non_regular_file() {
        // A directory (or any non-regular file: FIFO, device, socket)
        // must be refused before any read, naming the cause.
        let dir = tempfile::tempdir().unwrap();
        let err = read_message_file(dir.path()).expect_err("directory must be refused");
        assert!(matches!(err, CliError::Bootstrap(ref m) if m.contains("not a regular file")));
    }

    #[cfg(unix)]
    #[test]
    fn read_message_file_refuses_symlink_to_regular_file() {
        // ADR-0016: a symlink whose target is a perfectly valid regular
        // file must STILL be refused — the named path is the trust
        // assertion, and following a planted redirect on shared /tmp is
        // the exfil vector. Fail closed, naming "symlink".
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("real-notes.md");
        std::fs::write(&target, "legitimate content\n").unwrap();
        let link = dir.path().join("notes.md");
        std::os::unix::fs::symlink(&target, &link).unwrap();

        let err = read_message_file(&link).expect_err("symlinked message file must be refused");
        assert!(
            matches!(err, CliError::Bootstrap(ref m) if m.contains("symlink")),
            "diagnostic must name the symlink cause; got: {err:?}"
        );
    }

    #[test]
    fn read_message_file_rejects_oversize_before_reading() {
        // The size check uses metadata, so an over-cap file is refused
        // without materializing it (tested here with a small cap).
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("big.md");
        std::fs::write(&path, "x".repeat(100)).unwrap();
        let err = read_message_file_capped(&path, 10).expect_err("over-cap file must be refused");
        assert!(
            matches!(err, CliError::Bootstrap(ref m) if m.contains("input cap") && m.contains("100 bytes"))
        );
    }

    #[test]
    fn read_capped_reader_rejects_oversize_stream() {
        // An over-cap stream (stand-in for an endless pipe) is bounded by
        // Take(max+1) and refused, never read without limit.
        let big = [b'x'; 100];
        let err = read_message_from_reader_capped(false, &big[..], 10)
            .expect_err("over-cap stdin must be refused");
        assert!(
            matches!(err, CliError::Bootstrap(ref m) if m.contains("input cap") && m.contains("stdin"))
        );
    }

    #[test]
    fn read_capped_reader_accepts_within_cap() {
        let body = read_message_from_reader_capped(false, &b"ok body\n"[..], 1024).unwrap();
        assert_eq!(body, "ok body\n");
    }

    /// A message whose thread root is unknown renders no `root=` crumb
    /// at all, rather than an empty one.
    ///
    /// An empty root arrives from a daemon started before the field
    /// existed, which is a normal state right after an install: the new
    /// binary is in place, the old daemon is still serving. `root=` with
    /// nothing after it reads as a value the operator can paste into
    /// `--reply-to`, and pasting it would post to the wrong place.
    /// Omitting the crumb says the true thing, which is that this row
    /// cannot answer the question.
    #[test]
    fn a_message_with_no_thread_root_renders_no_root_crumb() {
        let unknown_root = Message {
            id: "post-1".to_string(),
            user_id: "user-a".to_string(),
            username: "alice".to_string(),
            message: "sent by an older daemon".to_string(),
            create_at: 1_700_000_000_000,
            root_id: String::new(),
            mention_user_ids: None,
        };

        let rendered = format_message(&unknown_root);
        assert!(
            rendered.contains("id=post-1"),
            "the post id is still citable: {rendered}"
        );
        assert!(
            !rendered.contains("root="),
            "an unknown thread root must not render as an empty, paste-able \
             crumb: {rendered}"
        );

        // The contrast case, so this test cannot be satisfied by
        // deleting the crumb outright: a known root is still stated.
        let known_root = Message {
            root_id: "thread-root".to_string(),
            ..unknown_root
        };
        assert!(
            format_message(&known_root).contains("root=thread-root"),
            "a known thread root is named on the row"
        );
    }

    fn pin(commit: &str, dirty: Option<bool>) -> chanvoy_core::HostBuildInfo {
        chanvoy_core::HostBuildInfo {
            version: "0.3.0".to_string(),
            commit: commit.to_string(),
            commit_short: commit.chars().take(7).collect(),
            build_date: "2026-08-10T00:00:00Z".to_string(),
            dirty,
            rustc: "rustc 1.89.0".to_string(),
            platform: "macos/aarch64".to_string(),
        }
    }

    fn ownership(ownable: bool) -> RestartOwnership {
        RestartOwnership {
            ownable,
            profile: "seat-lanytehq".to_string(),
            cli_username: Some("agent-seat".to_string()),
            daemon_username: Some(if ownable { "agent-seat" } else { "agent-other" }.to_string()),
            reason: "test fixture".to_string(),
        }
    }

    fn daemon_status_with_ws(
        connection: WsConnectionState,
        last_error: Option<&str>,
    ) -> DaemonStatus {
        DaemonStatus {
            profile_name: "seat-lanytehq".into(),
            socket_path: PathBuf::from("/tmp/seat.sock"),
            mattermost_username: "agent-seat".into(),
            mattermost_ok: true,
            remote_probe: Some(chanvoy_core::recovery::RemoteProbeOutcome::Verified),
            identity_refused: Some(false),
            ws_connection_state: Some(connection),
            ws_last_event_at: None,
            ws_last_error: last_error.map(str::to_string),
            ws_reconnect_count: Some(if last_error.is_some() { 3 } else { 0 }),
            ipc_connected: None,
            ipc_peer_id: None,
            ipc_reconnect_count: None,
            health: Some(DaemonHealthState::Healthy),
            ws_last_disconnect_at: None,
            ws_last_recovered_at: None,
            ws_suspected_gap: Some(false),
            ws_catchup_in_flight: Some(false),
            ws_observation_admission_closed: None,
            mattermost_last_error: None,
            mattermost_identity_drift: Some(false),
            binary: Some(pin(COMMIT_A, Some(false))),
        }
    }

    const COMMIT_A: &str = "aaaaaaa1111111aaaaaaa1111111aaaaaaa11111";
    const COMMIT_B: &str = "bbbbbbb2222222bbbbbbb2222222bbbbbbb22222";

    #[test]
    fn parent_refusal_retains_unknown_and_only_expected_parent_success_clears_it() {
        for refusal in [
            ParentIdentityEvidence::RejectedCredential(401),
            ParentIdentityEvidence::RejectedCredential(403),
            ParentIdentityEvidence::WrongUsername,
        ] {
            let mut parent = ParentIdentityAssessment::default();
            parent.absorb(refusal);
            parent.absorb(ParentIdentityEvidence::Unknown);
            assert_eq!(parent.refusal, Some(refusal));
            parent.absorb(ParentIdentityEvidence::VerifiedExpected);
            assert_eq!(parent.refusal, None);
        }
        // Team endpoint status and provider text are not identity evidence.
        let team_error = CliError::Core(chanvoy_core::CoreError::Api {
            status: chanvoy_core::StatusCode::UNAUTHORIZED,
            message: "401 rejected".into(),
        });
        assert_eq!(
            ParentIdentityEvidence::from_preflight_error(&team_error),
            ParentIdentityEvidence::Unknown
        );
        assert_eq!(
            ParentIdentityEvidence::from_preflight_error(&CliError::Bootstrap(
                "401 rejected".into()
            )),
            ParentIdentityEvidence::Unknown
        );
    }

    #[test]
    fn generation_ownership_requires_observed_typed_identity() {
        let profile = sample_profile();
        let identity: Identity = serde_json::from_value(
            serde_json::json!({"id":"synthetic-bot","username":"agent-seat","is_bot":true}),
        )
        .unwrap();
        let mut status = daemon_status_with_ws(WsConnectionState::Healthy, None);
        assert!(ownership_from_status(&profile, &identity, &status).ownable);
        for outcome in [
            chanvoy_core::recovery::RemoteProbeOutcome::Unknown,
            chanvoy_core::recovery::RemoteProbeOutcome::Timeout,
            chanvoy_core::recovery::RemoteProbeOutcome::Unavailable,
            chanvoy_core::recovery::RemoteProbeOutcome::RejectedCredential,
        ] {
            status.remote_probe = Some(outcome);
            status.mattermost_ok = false;
            let ownership = ownership_from_status(&profile, &identity, &status);
            assert!(!ownership.ownable);
            assert!(ownership.daemon_username.is_none());
        }
        status.remote_probe = None;
        status.identity_refused = None;
        status.mattermost_ok = true;
        assert!(!ownership_from_status(&profile, &identity, &status).ownable);
        status.remote_probe = Some(chanvoy_core::recovery::RemoteProbeOutcome::Verified);
        status.identity_refused = Some(true);
        assert!(!ownership_from_status(&profile, &identity, &status).ownable);
    }

    #[test]
    fn version_and_doctor_shared_scoring_keeps_incomplete_dirty_unknown() {
        for (cli_dirty, daemon_dirty) in [(None, None), (None, Some(false)), (Some(false), None)] {
            let cli = pin(COMMIT_A, cli_dirty);
            let daemon = pin(COMMIT_A, daemon_dirty);
            assert_eq!(
                score_generation(Some(&ownership(true)), &cli, Some(&daemon)),
                (true, None)
            );
            assert_eq!(
                score_generation(Some(&ownership(false)), &cli, Some(&daemon)),
                (false, None)
            );
        }
        assert_eq!(
            score_generation(
                Some(&ownership(true)),
                &pin(COMMIT_A, Some(false)),
                Some(&pin(COMMIT_A, Some(true)))
            ),
            (true, Some(false))
        );
        assert_eq!(
            score_generation(
                Some(&ownership(true)),
                &pin(COMMIT_A, Some(false)),
                Some(&pin(COMMIT_B, Some(false)))
            ),
            (true, Some(false))
        );
    }

    #[test]
    fn assessment_retains_refusal_through_unknown_and_clears_on_expected_success() {
        let mut status = daemon_status_with_ws(WsConnectionState::Healthy, None);
        status.identity_refused = Some(true);
        let mut assessment =
            daemon_assessment::Assessment::from_status(status.clone(), "agent-seat");
        status.remote_probe = Some(chanvoy_core::recovery::RemoteProbeOutcome::Unknown);
        status.identity_refused = Some(false);
        status.mattermost_ok = false;
        assessment.absorb(
            daemon_assessment::Assessment::from_status(status.clone(), "agent-seat"),
            "agent-seat",
        );
        assert_eq!(assessment.disposition, DaemonDisposition::IdentityRefused);
        status.remote_probe = Some(chanvoy_core::recovery::RemoteProbeOutcome::Verified);
        status.mattermost_ok = true;
        assessment.absorb(
            daemon_assessment::Assessment::from_status(status, "agent-seat"),
            "agent-seat",
        );
        assert_eq!(assessment.disposition, DaemonDisposition::Healthy);
    }

    #[test]
    fn generation_matched_live_ws_error_preserves_a_degraded_daemon() {
        let status = daemon_status_with_ws(
            WsConnectionState::Healthy,
            Some("io error: operation timed out"),
        );
        assert_eq!(
            host_generation_match(&pin(COMMIT_A, Some(false)), status.binary.as_ref()),
            Some(true),
            "fixture pins the motivating generation-match case"
        );
        assert_eq!(
            daemon_reuse_decision(&status, "agent-seat"),
            DaemonReuseDecision::PreserveDegraded
        );
    }

    #[test]
    fn clean_ws_reuses_the_same_daemon() {
        let status = daemon_status_with_ws(WsConnectionState::Healthy, None);
        assert_eq!(
            daemon_reuse_decision(&status, "agent-seat"),
            DaemonReuseDecision::Reuse
        );
    }

    #[test]
    fn additive_status_wire_compatibility_remains_conservative() {
        let status = daemon_status_with_ws(WsConnectionState::Healthy, None);
        let mut json = serde_json::to_value(&status).unwrap();
        #[derive(serde::Deserialize)]
        struct OldReader {
            mattermost_ok: bool,
            mattermost_username: String,
        }
        let old: OldReader = serde_json::from_value(json.clone()).unwrap();
        assert!(old.mattermost_ok && old.mattermost_username == "agent-seat");
        for future in [
            serde_json::Value::Null,
            serde_json::json!("unsupported-future-result"),
        ] {
            json["remote_probe"] = future;
            let decoded: DaemonStatus = serde_json::from_value(json.clone()).unwrap();
            assert_eq!(
                daemon_reuse_decision(&decoded, "agent-seat"),
                DaemonReuseDecision::PreserveDegraded
            );
        }
        json.as_object_mut().unwrap().remove("remote_probe");
        json.as_object_mut().unwrap().remove("identity_refused");
        let mut old: DaemonStatus = serde_json::from_value(json).unwrap();
        assert_eq!(old.identity_refused, None);
        assert_eq!(
            daemon_reuse_decision(&old, "agent-seat"),
            DaemonReuseDecision::PreserveDegraded
        );
        old.mattermost_identity_drift = Some(true);
        assert_eq!(
            daemon_reuse_decision(&old, "agent-seat"),
            DaemonReuseDecision::RestartOwnable,
            "positive legacy drift remains affirmative refusal"
        );
    }

    #[test]
    fn positive_refusal_dominates_benign_probe_and_observation() {
        let mut status = daemon_status_with_ws(WsConnectionState::Healthy, None);
        status.ws_observation_admission_closed = Some(false);
        status.identity_refused = Some(true);
        assert_eq!(
            daemon_assessment::status_disposition(&status, "agent-seat"),
            DaemonDisposition::IdentityRefused
        );
        status.identity_refused = None;
        assert_eq!(
            daemon_assessment::status_disposition(&status, "agent-seat"),
            DaemonDisposition::DegradedRemote
        );
        status.identity_refused = Some(false);
        assert_eq!(
            daemon_assessment::status_disposition(&status, "agent-seat"),
            DaemonDisposition::Healthy
        );
    }

    #[test]
    fn authenticated_recovery_stays_degraded_until_catchup_completes() {
        let mut status = daemon_status_with_ws(WsConnectionState::Healthy, None);
        status.ws_reconnect_count = Some(3);
        status.health = Some(DaemonHealthState::Recovering);
        status.ws_catchup_in_flight = Some(true);
        assert_eq!(
            daemon_reuse_decision(&status, "agent-seat"),
            DaemonReuseDecision::PreserveDegraded
        );
        assert_eq!(
            doctor_daemon_assessment(&status, "agent-seat"),
            (CheckVerdict::Warn, false)
        );

        status.health = Some(DaemonHealthState::Healthy);
        status.ws_catchup_in_flight = Some(false);
        assert_eq!(
            daemon_reuse_decision(&status, "agent-seat"),
            DaemonReuseDecision::Reuse,
            "completed recovery must not preserve a sticky failure"
        );
    }

    #[test]
    fn clean_close_reconnect_does_not_reuse_or_pass_doctor_before_authentication() {
        let mut status = daemon_status_with_ws(WsConnectionState::Connecting, None);
        status.ws_reconnect_count = Some(1);
        status.health = Some(DaemonHealthState::Connecting);
        assert_eq!(
            daemon_reuse_decision(&status, "agent-seat"),
            DaemonReuseDecision::PreserveDegraded
        );
        assert_eq!(
            doctor_daemon_assessment(&status, "agent-seat"),
            (CheckVerdict::Warn, false)
        );
    }

    #[test]
    fn authoritative_gate_prevents_mixed_completion_fields_from_greenwashing() {
        let mut status = daemon_status_with_ws(WsConnectionState::Healthy, None);
        status.ws_reconnect_count = Some(3);
        status.health = Some(DaemonHealthState::Healthy);
        status.ws_suspected_gap = Some(false);
        status.ws_catchup_in_flight = Some(false);
        status.ws_observation_admission_closed = Some(true);
        assert_eq!(
            daemon_reuse_decision(&status, "agent-seat"),
            DaemonReuseDecision::PreserveDegraded
        );
        assert_eq!(
            doctor_daemon_assessment(&status, "agent-seat"),
            (CheckVerdict::Warn, false)
        );

        status.ws_observation_admission_closed = Some(false);
        assert_eq!(
            daemon_reuse_decision(&status, "agent-seat"),
            DaemonReuseDecision::Reuse
        );
        assert_eq!(
            doctor_daemon_assessment(&status, "agent-seat"),
            (CheckVerdict::Pass, false)
        );
    }

    #[test]
    fn degraded_foreign_daemon_is_refused_not_stopped() {
        let status = daemon_status_with_ws(WsConnectionState::Degraded, Some("connection refused"));
        assert_eq!(
            daemon_reuse_decision(&status, "agent-other"),
            DaemonReuseDecision::RefuseForeign
        );
    }

    #[test]
    fn doctor_ws_summary_is_redacted_and_actionable() {
        let summary = doctor_ws_error_summary(
            "io error contacting https://private.example/token/secret: operation timed out",
        );
        assert_eq!(summary, "websocket observation timed out");
        assert!(!summary.contains("private.example"));
        assert!(!summary.contains("secret"));
    }

    #[test]
    fn doctor_scores_live_ws_error_nonhealthy_and_nonzero() {
        let status = daemon_status_with_ws(
            WsConnectionState::Healthy,
            Some("io error: operation timed out"),
        );
        let (check, hard) = doctor_daemon_assessment(&status, "agent-seat");
        assert_eq!(check, CheckVerdict::Warn);
        assert!(!hard);
        assert_eq!(doctor_exit_code(&[check], hard), 1);

        let block = DoctorDaemonBlock {
            reachable: true,
            mattermost_ok: true,
            identity_drift: false,
            mattermost_username: Some("agent-seat".into()),
            health: Some("degraded".into()),
            ws_connection_state: status.ws_connection_state,
            ws_last_error: status.ws_last_error.as_deref().map(doctor_ws_error_summary),
            ws_reconnect_count: status.ws_reconnect_count,
            ws_catchup_in_flight: status.ws_catchup_in_flight,
            ws_observation_admission_closed: status.ws_observation_admission_closed,
            reason: Some("current websocket observation failure".into()),
        };
        let json = serde_json::to_string(&block).expect("doctor daemon JSON");
        assert!(json.contains("\"health\":\"degraded\""), "{json}");
        assert!(json.contains("\"ws_last_error\":"), "{json}");
        assert!(json.contains("\"ws_reconnect_count\":3"), "{json}");
        assert!(!json.contains("operation timed out"), "{json}");
    }

    #[test]
    fn owned_daemon_on_the_same_pin_scores_a_match() {
        let (scored, verdict) = score_generation(
            Some(&ownership(true)),
            &pin(COMMIT_A, Some(false)),
            Some(&pin(COMMIT_A, Some(false))),
        );
        assert!(scored, "ownership was established, so the gate is open");
        assert_eq!(verdict, Some(true));
    }

    /// An owned daemon on a different pin scores, and scores `MISMATCH` —
    /// the case the whole verb exists to catch.
    #[test]
    fn owned_daemon_on_a_different_pin_scores_a_mismatch() {
        let (scored, verdict) = score_generation(
            Some(&ownership(true)),
            &pin(COMMIT_A, Some(false)),
            Some(&pin(COMMIT_B, Some(false))),
        );
        assert!(scored);
        assert_eq!(verdict, Some(false));
    }

    /// Ownership opens the gate; it does not manufacture a verdict. An
    /// owned daemon that cannot state its own pin stays `unknown`.
    #[test]
    fn owned_daemon_with_an_unknown_pin_is_scored_but_undecided() {
        let (scored, verdict) = score_generation(
            Some(&ownership(true)),
            &pin(COMMIT_A, Some(false)),
            Some(&pin("unknown", None)),
        );
        assert!(scored);
        assert_eq!(verdict, None, "an unknown pin is not a mismatch");

        let (scored, verdict) =
            score_generation(Some(&ownership(true)), &pin(COMMIT_A, Some(false)), None);
        assert!(scored);
        assert_eq!(
            verdict, None,
            "a daemon that reported no pin is not a mismatch"
        );
    }

    /// FIX-1, the load-bearing case: a foreign daemon is never scored,
    /// **even when the pins agree**. Matching pins on a daemon this
    /// environment cannot restart are not evidence — the owning seat can
    /// cycle it at any moment — so no verdict is printed.
    #[test]
    fn a_foreign_daemon_is_not_scored_even_when_the_pins_agree() {
        let (scored, verdict) = score_generation(
            Some(&ownership(false)),
            &pin(COMMIT_A, Some(false)),
            Some(&pin(COMMIT_A, Some(false))),
        );
        assert!(!scored, "a daemon we do not own is never scored");
        assert_eq!(
            verdict, None,
            "withholding the verdict is the point: identical pins must not \
             surface as a confident `Generation: match` about someone else's daemon"
        );
    }

    /// No ownership probe at all (no profile resolved) is the same
    /// closed gate, not a default-open one.
    #[test]
    fn an_undetermined_ownership_is_not_scored() {
        let (scored, verdict) = score_generation(
            None,
            &pin(COMMIT_A, Some(false)),
            Some(&pin(COMMIT_A, Some(false))),
        );
        assert!(!scored);
        assert_eq!(verdict, None);
    }

    /// A dirty working tree on one side only is a different generation
    /// even at the same commit, and is scored as such when owned.
    #[test]
    fn owned_daemon_differing_only_in_dirtiness_is_a_mismatch() {
        let (scored, verdict) = score_generation(
            Some(&ownership(true)),
            &pin(COMMIT_A, Some(true)),
            Some(&pin(COMMIT_A, Some(false))),
        );
        assert!(scored);
        assert_eq!(verdict, Some(false));
    }

    /// The provider's error body never reaches the operator-facing
    /// reason. A foreign profile's 403 payload carries a correlation id
    /// and an internal error id; the operator needs the classification,
    /// not the payload.
    #[test]
    fn a_rejected_credential_summarizes_without_the_provider_body() {
        let body = r#"{"id":"api.context.permissions.app_error","message":"You do not have the appropriate permissions.","detailed_error":"","request_id":"kjy8x1t4tbrupcgm1ye3wm3rma","status_code":403}"#;
        let err = CliError::Core(chanvoy_core::CoreError::Api {
            status: chanvoy_core::StatusCode::FORBIDDEN,
            message: body.to_string(),
        });

        let summary = preflight_failure_summary(&err);
        assert!(
            summary.contains("403"),
            "the status is the actionable part and is kept: {summary}"
        );
        assert!(
            !summary.contains("request_id") && !summary.contains("kjy8x1t4tbrupcgm1ye3wm3rma"),
            "the correlation id must not reach the human line: {summary}"
        );
        assert!(
            !summary.contains("app_error") && !summary.contains("detailed_error"),
            "the provider's internal error shape must not reach the human line: {summary}"
        );
    }

    /// A provider that is down or throttling has not said anything about
    /// this environment's credential, and must not be reported as if it
    /// had — that sends an operator to re-source an identity that is fine.
    /// The body stays redacted either way; only the wording changes.
    #[test]
    fn a_server_side_failure_is_not_reported_as_a_rejected_credential() {
        let body = r#"{"id":"api.context.internal_error","message":"Internal server error","request_id":"zzq1t4tbrupcgm1ye3wm3rmaxx","status_code":500}"#;
        for status in [
            chanvoy_core::StatusCode::INTERNAL_SERVER_ERROR,
            chanvoy_core::StatusCode::BAD_GATEWAY,
            chanvoy_core::StatusCode::SERVICE_UNAVAILABLE,
        ] {
            let summary =
                preflight_failure_summary(&CliError::Core(chanvoy_core::CoreError::Api {
                    status,
                    message: body.to_string(),
                }));
            assert!(
                !summary.contains("credential"),
                "HTTP {status} is the server failing, not a verdict on this \
                 seat's credential: {summary}"
            );
            assert!(
                summary.contains(status.as_u16().to_string().as_str()),
                "the status is still named so the operator can tell the \
                 cases apart: {summary}"
            );
            assert!(
                !summary.contains("request_id") && !summary.contains("zzq1t4tbrupcgm1ye3wm3rmaxx"),
                "redaction holds on every status, not only 403: {summary}"
            );
        }
    }

    /// Throttling is its own case: the credential is fine and the action is
    /// to wait, not to re-source an identity.
    #[test]
    fn a_throttled_identity_check_says_so() {
        let summary = preflight_failure_summary(&CliError::Core(chanvoy_core::CoreError::Api {
            status: chanvoy_core::StatusCode::TOO_MANY_REQUESTS,
            message: r#"{"request_id":"throttle1234567890"}"#.to_string(),
        }));
        assert!(!summary.contains("credential"), "{summary}");
        assert!(summary.contains("429"), "{summary}");
        assert!(!summary.contains("throttle1234567890"), "{summary}");
    }

    /// 401 joins 403: both are the server speaking about this credential.
    #[test]
    fn an_unauthorized_status_still_names_the_credential() {
        let summary = preflight_failure_summary(&CliError::Core(chanvoy_core::CoreError::Api {
            status: chanvoy_core::StatusCode::UNAUTHORIZED,
            message: r#"{"request_id":"unauth1234567890"}"#.to_string(),
        }));
        assert!(summary.contains("credential"), "{summary}");
        assert!(summary.contains("401"), "{summary}");
        assert!(!summary.contains("unauth1234567890"), "{summary}");
    }

    /// Identity drift is our own diagnostic, not a provider body, so it
    /// keeps the two usernames — that pair is exactly what the operator
    /// acts on.
    #[test]
    fn an_identity_mismatch_keeps_both_usernames() {
        let err = CliError::Core(chanvoy_core::CoreError::ProfileIdentityMismatch {
            expected: "agent-seat".to_string(),
            actual: "agent-other".to_string(),
        });
        let summary = preflight_failure_summary(&err);
        assert!(summary.contains("agent-seat"), "{summary}");
        assert!(summary.contains("agent-other"), "{summary}");
    }
    /// Run the real parent readiness loop in a child test process with private
    /// roots. Its owned sleeper cannot bind; no identity-phase timer is involved.
    #[tokio::test]
    async fn real_parent_readiness_expiry_is_terminal() {
        const FLAG: &str = "CHANVOY_F5_READINESS_FIXTURE";
        if env::var_os(FLAG).is_none() {
            let runtime = tempfile::tempdir().unwrap();
            let config = tempfile::tempdir().unwrap();
            let child = Command::new(env::current_exe().unwrap())
                .args([
                    "--exact",
                    "tests::real_parent_readiness_expiry_is_terminal",
                    "--nocapture",
                ])
                .env(FLAG, "1")
                .env("CHANVOY_RUNTIME_DIR", runtime.path())
                .env("CHANVOY_CONFIG_DIR", config.path())
                .kill_on_drop(true)
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap();
            let output =
                tokio::time::timeout(std::time::Duration::from_secs(25), child.wait_with_output())
                    .await
                    .expect("readiness fixture bound")
                    .unwrap();
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
            return;
        }
        let profile = "synthetic-parent-readiness";
        let mut child = Command::new("/bin/sleep")
            .arg("30")
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let pid = child.id();
        let started = std::time::Instant::now();
        let mut attempts = 0usize;
        let error = await_spawn_readiness_with(
            profile,
            &mut child,
            pid,
            "synthetic-nonce",
            ReadinessBudget::normal(),
            || attempts += 1,
        )
        .await
        .expect_err("owned child cannot become ready");
        eprintln!(
            "readiness attempts={attempts}; elapsed_ms={}",
            started.elapsed().as_millis()
        );
        assert!(attempts <= 41);
        assert!(
            started.elapsed() >= SPAWN_READY_DEADLINE,
            "must reach actual readiness expiry"
        );
        assert!(started.elapsed() < std::time::Duration::from_secs(18));
        assert!(error.to_string().contains("startup budget"));
        assert!(error.to_string().contains("terminated and reaped"));
        assert!(
            child.try_wait().unwrap().is_some(),
            "failed readiness leaves no owned survivor"
        );
        assert!(!pid_path_for_profile(profile).exists());
        assert!(!socket_path_for_profile(profile).exists());
        assert!(!chanvoy_core::bootstrap_path_for_profile(profile).exists());
        // Count is an independent bound, even when the elapsed window is long
        // and the synthetic local failures return without consuming a budget.
        let mut retry = Command::new("/bin/sleep")
            .arg("30")
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let retry_pid = retry.id();
        let mut count = 0usize;
        let result = tokio::time::timeout(
            std::time::Duration::from_millis(500),
            await_spawn_readiness_with(
                "synthetic-attempt-bound",
                &mut retry,
                retry_pid,
                "synthetic-nonce",
                ReadinessBudget {
                    window: std::time::Duration::from_secs(3),
                    probe: std::time::Duration::from_millis(25),
                    interval: std::time::Duration::ZERO,
                    attempts: 3,
                },
                || count += 1,
            ),
        )
        .await
        .expect("count bound independent of time");
        assert!(result.is_err());
        assert_eq!(
            count, 4,
            "three iterations plus one final race-closing probe"
        );
        assert!(retry.try_wait().unwrap().is_some());
    }

    #[tokio::test]
    async fn owned_startup_effect_guards_preserve_unconfirmed_state() {
        const FLAG: &str = "CHANVOY_F5_EFFECT_FIXTURE";
        if env::var_os(FLAG).is_none() {
            let runtime = tempfile::tempdir().unwrap();
            let config = tempfile::tempdir().unwrap();
            let child = Command::new(env::current_exe().unwrap())
                .args([
                    "--exact",
                    "tests::owned_startup_effect_guards_preserve_unconfirmed_state",
                    "--nocapture",
                ])
                .env(FLAG, "1")
                .env("CHANVOY_RUNTIME_DIR", runtime.path())
                .env("CHANVOY_CONFIG_DIR", config.path())
                .kill_on_drop(true)
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap();
            let output =
                tokio::time::timeout(std::time::Duration::from_secs(8), child.wait_with_output())
                    .await
                    .unwrap()
                    .unwrap();
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
            return;
        }
        let mut profile = sample_profile();
        profile.name = "synthetic-owned-effects".into();
        let identity = Identity {
            id: "synthetic-id".into(),
            username: profile.bot_username.clone(),
            is_bot: true,
            nickname: None,
            email: None,
        };
        let path = chanvoy_core::bootstrap_path_for_profile(&profile.name);
        std::fs::write(&path, "synthetic-secret-foreign-handoff").unwrap();
        let inode = std::fs::symlink_metadata(&path).unwrap().ino();
        let mut spawns = 0usize;
        let error = spawn_durable_daemon_with(&profile, &identity, &profile.name, |_| {
            spawns += 1;
            Err(std::io::Error::other(
                "synthetic spawn must never be reached",
            ))
        })
        .await
        .unwrap_err();
        assert_eq!(spawns, 0, "retained handoff refuses before spawn");
        assert_eq!(
            failure_disposition(&error, DaemonDisposition::Healthy),
            DaemonDisposition::UnresponsiveLocal
        );
        assert!(error.to_string().contains("local-unconfirmed"));
        assert!(!error.to_string().contains("synthetic-secret"));
        assert_eq!(std::fs::symlink_metadata(&path).unwrap().ino(), inode);
        assert_eq!(
            std::fs::read_to_string(&path).unwrap(),
            "synthetic-secret-foreign-handoff"
        );
        std::fs::remove_file(&path).unwrap();
        let nonce = "synthetic-own-nonce";
        let state =
            chanvoy_core::build_bootstrap_state(&profile, &identity.id, nonce, std::process::id())
                .unwrap();
        chanvoy_core::write_bootstrap_state(&state).unwrap();
        let body = std::fs::read(&path).unwrap();
        let handoff_inode = std::fs::symlink_metadata(&path).unwrap().ino();
        let mut child = Command::new("/bin/sleep")
            .arg("30")
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let pid = child.id().unwrap();
        let pid_path = pid_path_for_profile(&profile.name);
        std::fs::write(&pid_path, pid.to_string()).unwrap();
        let socket_path = socket_path_for_profile(&profile.name);
        let listener = tokio::net::UnixListener::bind(&socket_path).unwrap();
        let pid_inode = std::fs::symlink_metadata(&pid_path).unwrap().ino();
        let socket_inode = std::fs::symlink_metadata(&socket_path).unwrap().ino();
        let mut signals = 0usize;
        let error = finalize_failed_spawn_with(
            &profile.name,
            Some(pid),
            nonce,
            std::time::Duration::from_millis(30),
            async {
                signals += 1;
                child.start_kill().unwrap();
                std::future::pending::<Result<SpawnFailure, ()>>().await
            },
        )
        .await;
        assert_eq!(signals, 1, "deadline must not issue a follow-up signal");
        assert!(error
            .to_string()
            .contains("could not be confirmed terminated"));
        assert!(!error.to_string().contains("terminated and reaped"));
        assert_eq!(std::fs::read(&path).unwrap(), body);
        assert_eq!(
            std::fs::symlink_metadata(&path).unwrap().ino(),
            handoff_inode
        );
        assert_eq!(
            std::fs::symlink_metadata(&pid_path).unwrap().ino(),
            pid_inode
        );
        assert_eq!(std::fs::read_to_string(&pid_path).unwrap(), pid.to_string());
        assert_eq!(
            std::fs::symlink_metadata(&socket_path).unwrap().ino(),
            socket_inode
        );
        // Any death/reap here is the harness's later observation, never the
        // expired operation's success evidence.
        tokio::time::timeout(std::time::Duration::from_secs(2), child.wait())
            .await
            .unwrap()
            .unwrap();
        let error = finalize_failed_spawn_with(
            &profile.name,
            Some(pid),
            "stale-parent-nonce",
            std::time::Duration::from_secs(1),
            async {
                assert!(child.try_wait().unwrap().is_some());
                Ok(SpawnFailure::WedgedAndTerminated)
            },
        )
        .await;
        assert!(error.to_string().contains("child death confirmed"));
        assert!(error.to_string().contains("cleanup local-unconfirmed"));
        assert_eq!(
            std::fs::read(&path).unwrap(),
            body,
            "stale parent cannot consume another handoff"
        );
        assert_eq!(
            std::fs::symlink_metadata(&path).unwrap().ino(),
            handoff_inode
        );
        assert_eq!(
            std::fs::symlink_metadata(&pid_path).unwrap().ino(),
            pid_inode
        );
        assert_eq!(
            std::fs::symlink_metadata(&socket_path).unwrap().ino(),
            socket_inode
        );
        drop(listener);
    }

    #[tokio::test(start_paused = true)]
    async fn restart_validation_refuses_expired_phase_without_polling() {
        let deadline = tokio::time::Instant::now();
        let error = restart_validation_phase::<()>(Some(deadline), "parent identity", async {
            panic!("expired identity request must not start")
        })
        .await
        .unwrap_err();
        assert!(error
            .to_string()
            .contains("parent identity budget exhausted; no stop attempted"));
    }

    #[tokio::test(start_paused = true)]
    async fn restart_retry_reserves_team_and_retirement_before_backoff() {
        use std::time::Duration;
        let now = tokio::time::Instant::now();
        assert!(!restart_retry_fits(now).await);
        assert!(!restart_retry_fits(now + Duration::from_millis(5099)).await);
        assert_eq!(now.elapsed(), Duration::ZERO);
        assert!(restart_retry_fits(now + Duration::from_millis(5100)).await);
        assert_eq!(now.elapsed(), Duration::from_millis(100));
    }

    #[tokio::test(start_paused = true)]
    async fn restart_retry_rechecks_budget_after_delayed_wake() {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_millis(5200);
        let retry = tokio::spawn(restart_retry_fits(deadline));
        tokio::task::yield_now().await;
        tokio::time::advance(std::time::Duration::from_millis(300)).await;
        assert!(!retry.await.unwrap());
    }

    #[test]
    fn daemon_restart_subcommand_parses_with_explicit_profile() {
        let cli = Cli::try_parse_from(["chanvoy", "--profile", "seat-a", "daemon", "restart"])
            .expect("daemon restart should parse");
        assert_eq!(cli.profile.as_deref(), Some("seat-a"));
        assert!(matches!(
            cli.command,
            CommandSet::Daemon(DaemonCommand::Restart)
        ));
    }
}
