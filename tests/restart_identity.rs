//! Explicit restart preflight against a private provider and runtime.
#![allow(dead_code)]
mod common;

use common::{run_chanvoy, spawn_daemon, TestEnv};
use std::os::unix::fs::MetadataExt;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, BufReader};
use wiremock::matchers::{header, method, path};
use wiremock::{Mock, ResponseTemplate};

async fn fixture(name: &str) -> TestEnv {
    let env = TestEnv::new(name).await;
    env.write_default_profile("test-bot", "test-team");
    env.mock_baseline_for_team("test-id", "test-bot", "team-id-456", "test-team")
        .await;
    env
}

fn slow() -> ResponseTemplate {
    ResponseTemplate::new(200).set_delay(Duration::from_secs(5))
}

// Separate fresh parent requests from the predecessor's remote status check.
async fn parent_responses(env: &mut TestEnv, replies: Vec<ResponseTemplate>) {
    env.token_value = "fresh-test-token".into();
    for (index, reply) in replies.into_iter().enumerate() {
        Mock::given(method("GET"))
            .and(path("/api/v4/users/me"))
            .and(header("authorization", "Bearer fresh-test-token"))
            .respond_with(reply)
            .with_priority(index as u8 + 1)
            .up_to_n_times(1)
            .expect(1)
            .mount(&env.mock)
            .await;
    }
}

#[tokio::test]
async fn restart_rejects_bad_identity_without_team_access() {
    for retry in [false, true] {
        for status in [401, 403, 200, 503] {
            let mut env = fixture(&format!("reject-{retry}-{status}")).await;
            let mut responses = Vec::new();
            if retry {
                responses.push(slow());
            }
            responses.push(
                ResponseTemplate::new(status).set_body_json(serde_json::json!({
                    "id":"other","username":"foreign-private","message":"provider-private"
                })),
            );
            parent_responses(&mut env, responses).await;
            Mock::given(path("/api/v4/teams/name/test-team"))
                .respond_with(ResponseTemplate::new(403))
                .with_priority(1)
                .expect(0)
                .mount(&env.mock)
                .await;
            let out = run_chanvoy(&env, &["--json", "daemon", "restart"]).await;
            assert!(!out.status.success(), "{out:?}");
            let receipt: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
            assert_eq!(
                receipt["daemon_disposition"] == "identity-refused",
                status != 503,
                "{out:?}"
            );
            assert!(!format!("{out:?}").contains("-private"));
            assert_eq!(
                env.mock.received_requests().await.unwrap().len(),
                if retry { 2 } else { 1 }
            );
            env.mock.verify().await;
        }
    }
}

#[tokio::test]
async fn recovered_identity_still_requires_team_access() {
    let mut env = fixture("retry-team").await;
    parent_responses(&mut env, vec![slow()]).await;
    Mock::given(path("/api/v4/teams/name/test-team"))
        .respond_with(ResponseTemplate::new(403))
        .with_priority(1)
        .expect(1)
        .mount(&env.mock)
        .await;
    let out = run_chanvoy(&env, &["--json", "daemon", "restart"]).await;
    assert!(!out.status.success(), "{out:?}");
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("403"),
        "{out:?}"
    );
    assert!(!env.socket_path().exists());
    env.mock.verify().await;
}

#[tokio::test]
async fn daemon_start_does_not_retry() {
    let mut env = fixture("start-timeout").await;
    parent_responses(&mut env, vec![slow()]).await;
    let _guard = env.daemon_guard();
    let out = run_chanvoy(&env, &["daemon", "start"]).await;
    assert!(!out.status.success(), "{out:?}");
    assert!(String::from_utf8_lossy(&out.stderr).contains("parent identity probe timed out"));
    assert_eq!(env.mock.received_requests().await.unwrap().len(), 1);
}

#[tokio::test]
async fn persistent_timeout_preserves_daemon_socket_and_live_wait() {
    use chanvoy_core::{WaitFollowEvent, WaitFollowMode};
    let mut env = fixture("retry-preserve").await;
    env.mock_channel_lookup("updates", "channel-id").await;
    env.mock_channel_posts("channel-id", &[]).await;
    env.mock_user_lookup("user-1", "sender").await;
    let _guard = env.daemon_guard();
    let mut daemon = spawn_daemon(&env).await;
    let inode = std::fs::metadata(env.socket_path()).unwrap().ino();
    let mut follow = env
        .chanvoy_command()
        .args([
            "--profile",
            &env.profile_name,
            "wait",
            "updates",
            "--follow",
            "--follow-stdout",
            "--timeout",
            "30s",
        ])
        .kill_on_drop(true)
        .stdout(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(follow.stdout.take().unwrap()).lines();
    let armed: WaitFollowEvent = serde_json::from_str(
        &tokio::time::timeout(Duration::from_secs(5), lines.next_line())
            .await
            .unwrap()
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(armed.mode(), WaitFollowMode::Armed);
    parent_responses(&mut env, vec![slow(), slow()]).await;
    let out = run_chanvoy(&env, &["--json", "daemon", "restart"]).await;
    assert!(!out.status.success(), "{out:?}");
    let receipt: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert!(
        receipt["error"]
            .as_str()
            .unwrap()
            .contains("no stop attempted"),
        "{out:?}"
    );
    env.mock.verify().await;
    assert!(daemon.try_wait().unwrap().is_none());
    assert_eq!(inode, std::fs::metadata(env.socket_path()).unwrap().ino());
    let requests = env.mock.received_requests().await.unwrap();
    assert_eq!(
        requests
            .iter()
            .filter(|r| r.url.path() == "/api/v4/users/me"
                && r.headers
                    .get("authorization")
                    .is_some_and(|v| v == "Bearer fresh-test-token"))
            .count(),
        2
    );
    // Publish in one step so a concurrent poll always sees a valid history.
    let post = "postid00000000000000000001";
    Mock::given(path("/api/v4/channels/channel-id/posts"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "posts": { (post): {
                "id":post, "channel_id":"channel-id", "user_id":"user-1",
                "message":"wake", "create_at":1_700_000_000_001i64, "root_id":""
            }}
        })))
        .with_priority(1)
        .mount(&env.mock)
        .await;
    let live: WaitFollowEvent = serde_json::from_str(
        &tokio::time::timeout(Duration::from_secs(7), lines.next_line())
            .await
            .unwrap()
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(live.wait_id, armed.wait_id);
    assert_eq!(live.mode(), WaitFollowMode::Live);
    common::force_kill_child(follow, "follow").await;
    common::kill_daemon(daemon).await;
}

#[tokio::test]
async fn transient_parent_timeout_replaces_idle_predecessor() {
    let mut env = fixture("retry-recover").await;
    let _guard = env.daemon_guard();
    let mut predecessor = spawn_daemon(&env).await;
    let old_pid = predecessor.id().unwrap();
    parent_responses(&mut env, vec![slow()]).await;
    let out = run_chanvoy(&env, &["--json", "daemon", "restart"]).await;
    assert!(out.status.success(), "{out:?}");
    env.mock.verify().await;
    let receipt: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(receipt["cycled"], true);
    assert!(
        tokio::time::timeout(Duration::from_secs(3), predecessor.wait())
            .await
            .unwrap()
            .unwrap()
            .success()
    );
    let pid_file = env
        .chanvoy_runtime_dir()
        .join(format!("{}.pid", env.profile_name));
    let new_pid = std::fs::read_to_string(pid_file)
        .unwrap()
        .trim()
        .parse::<u32>()
        .unwrap();
    assert_ne!(new_pid, old_pid);
    assert!(common::daemon_serving(&env).await);
    assert!(run_chanvoy(&env, &["daemon", "stop"])
        .await
        .status
        .success());
}
