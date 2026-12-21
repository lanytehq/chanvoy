//! Hermetic CLI coverage. All profile files and sockets belong to TestEnv.
#![allow(dead_code)]
mod common;
use common::{run_chanvoy, spawn_daemon, stop_daemon_cleanly, TestEnv};
use serde_json::Value;
use std::fs;

async fn fixture() -> TestEnv {
    let env = TestEnv::new("primary").await;
    env.write_default_profile("some-handle", "example");
    let valid = fs::read_to_string(env.profile_path()).unwrap();
    for (name, field) in [("bad-role", "env_name"), ("teamless", "team_name")] {
        let data = valid
            .replace("primary", name)
            .lines()
            .filter(|line| !line.starts_with(field))
            .collect::<Vec<_>>()
            .join("\n");
        fs::write(
            env.profile_path().with_file_name(format!("{name}.toml")),
            data,
        )
        .unwrap();
    }
    fs::write(
        env.profile_path().with_file_name("syntax.toml"),
        "env_name = 'PRIVATE-SENTINEL",
    )
    .unwrap();
    env
}

#[tokio::test]
async fn inventory_and_validation_are_independent_and_redacted() {
    let env = fixture().await;
    let out = run_chanvoy(&env, &["profile", "list"]).await;
    let err = String::from_utf8(out.stderr).unwrap();
    assert!(out.status.success() && String::from_utf8_lossy(&out.stdout).contains("primary"));
    assert_eq!(err.matches("WARN ").count(), 3, "{err}");
    assert!(
        err.contains("missing env_name")
            && err.contains("missing team_name")
            && err.contains("line 1"),
        "{err}"
    );
    assert!(!err.contains("PRIVATE-SENTINEL"));
    let out = run_chanvoy(&env, &["--json", "profile", "list"]).await;
    assert_eq!(
        serde_json::from_slice::<Value>(&out.stdout)
            .unwrap()
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        serde_json::from_slice::<Value>(&out.stderr).unwrap()["profile_warnings"]
            .as_array()
            .unwrap()
            .len(),
        3
    );
    for (arg, count) in [
        ("--all", 3),
        (env.profile_path().to_str().unwrap(), 0),
        (
            env.profile_path()
                .with_file_name("syntax.toml")
                .to_str()
                .unwrap(),
            1,
        ),
    ] {
        let out = run_chanvoy(&env, &["--json", "profile", "validate", arg]).await;
        assert_eq!(out.status.success(), count == 0);
        assert!(!String::from_utf8_lossy(&out.stdout).contains("PRIVATE-SENTINEL"));
        let v: Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(v["profile_warnings"].as_array().unwrap().len(), count);
    }
}

#[tokio::test]
async fn broken_target_fails_for_every_selection_source_and_cannot_be_replaced() {
    let env = fixture().await;
    let path = env.profile_path().with_file_name("bad-role.toml");
    let original = fs::read(&path).unwrap();
    fs::write(env.chanvoy_config_dir().join("active_profile"), "bad-role").unwrap();
    for source in ["flag", "env", "derived", "active", "setup", "doctor"] {
        let mut cmd = env.chanvoy_command();
        match source {
            "flag" => {
                cmd.args(["--profile", "bad-role"]);
            }
            "env" => {
                cmd.env("CHANVOY_PROFILE", "bad-role");
            }
            "derived" | "setup" => {
                cmd.env("LANYTE_AGENT_ROLE", "bad")
                    .env("LANYTE_AGENT_SCOPE", "role")
                    .env("LANYTE_MM_URL", env.server_url());
            }
            _ => {}
        }
        let out = cmd
            .arg(match source {
                "setup" => "auto-setup",
                "doctor" => "doctor",
                _ => "whoami",
            })
            .output()
            .await
            .unwrap();
        let err = String::from_utf8(out.stderr).unwrap();
        assert!(
            !out.status.success()
                && err
                    .lines()
                    .last()
                    .unwrap()
                    .contains("bad-role.toml: missing env_name"),
            "{source} {err}"
        );
        if source == "doctor" {
            assert!(String::from_utf8_lossy(&out.stdout).contains("FAIL"));
        }
    }
    assert_eq!(fs::read(path).unwrap(), original);
    let out = env
        .chanvoy_command()
        .args(["--profile", "syntax", "daemon", "restart"])
        .output()
        .await
        .unwrap();
    let err = String::from_utf8(out.stderr).unwrap();
    assert!(
        !out.status.success()
            && err.lines().last().unwrap().contains("syntax.toml")
            && !err.contains("PRIVATE-SENTINEL")
    );
}

#[tokio::test]
async fn bot_username_is_only_a_hint_even_when_unique() {
    let env = fixture().await;
    for multiple in [false, true] {
        if multiple {
            let data = fs::read_to_string(env.profile_path())
                .unwrap()
                .replace("primary", "second");
            fs::write(env.profile_path().with_file_name("second.toml"), data).unwrap();
        }
        let out = env
            .chanvoy_command()
            .args(["--profile", "some-handle", "daemon", "restart"])
            .output()
            .await
            .unwrap();
        let err = String::from_utf8(out.stderr).unwrap();
        assert!(
            !out.status.success() && err.contains("Choose --profile explicitly from primary"),
            "{err}"
        );
        assert_eq!(err.contains(", second"), multiple);
    }
}

#[tokio::test]
async fn selection_and_reduction_require_single_component_names() {
    let env = fixture().await;
    for name in [
        "../outside",
        "/absolute",
        "nested/path",
        ".",
        "..",
        "line\nbreak",
        "",
    ] {
        let out = env
            .chanvoy_command()
            .args(["--profile", name, "whoami"])
            .output()
            .await
            .unwrap();
        assert!(!out.status.success());
        assert!(
            String::from_utf8_lossy(&out.stderr).contains("invalid profile name"),
            "{name:?}"
        );
        assert!(matches!(
            chanvoy_core::load_profile(name),
            Err(chanvoy_core::CoreError::InvalidProfileName)
        ));
    }
    let text = fs::read_to_string(env.profile_path()).unwrap();
    fs::write(
        env.profile_path(),
        format!("{text}\n[reduce]\nuse_profile = '../outside'\n"),
    )
    .unwrap();
    let out = run_chanvoy(
        &env,
        &["profile", "validate", env.profile_path().to_str().unwrap()],
    )
    .await;
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("invalid reduce.use_profile"));
}

#[tokio::test]
async fn selected_invalid_profile_is_a_hard_wait_error_and_json_diagnostic() {
    let env = fixture().await;
    for args in [vec!["wait", "updates"], vec!["whoami"]] {
        let out = env
            .chanvoy_command()
            .args(["--profile", "bad-role", "--json"])
            .args(&args)
            .output()
            .await
            .unwrap();
        assert!(!out.status.success());
        let v: Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(v["profile_warnings"].as_array().unwrap().len(), 3);
        assert!(v["message"].as_str().unwrap().contains("missing env_name"));
        if args[0] == "wait" {
            assert_eq!(out.status.code(), Some(2));
            assert_eq!(v["timeout"], false);
            assert_eq!(v["retryable"], false);
        }
    }
}

#[tokio::test]
async fn broken_running_profile_still_counts_for_selection_and_ambiguity() {
    let env = fixture().await;
    fs::write(env.config_dir().join("active_profile"), "primary").unwrap();
    for name in ["bad-role", "primary"] {
        fs::write(env.runtime_dir().join(format!("{name}.sock")), "").unwrap();
        fs::write(
            env.runtime_dir().join(format!("{name}.pid")),
            std::process::id().to_string(),
        )
        .unwrap();
        let out = env.chanvoy_command().arg("whoami").output().await.unwrap();
        let err = String::from_utf8(out.stderr).unwrap();
        assert!(!out.status.success());
        let expected = if name == "bad-role" {
            "bad-role.toml: missing env_name"
        } else {
            "multiple chanvoy daemons"
        };
        assert!(err.lines().last().unwrap().contains(expected), "{err}");
    }
}

#[tokio::test]
async fn read_and_wait_survive_a_broken_neighbor() {
    let env = TestEnv::new("isolation").await;
    env.write_default_profile("test-bot", "example");
    env.mock_baseline_for_team("bot-id", "test-bot", "team-id-456", "example")
        .await;
    env.mock_channel_lookup("updates", "chan-match").await;
    env.mock_post_lookup("anchor", "chan-match", true).await;
    env.mock_channel_posts(
        "chan-match",
        &[("match", "peer", "user", "hello", 1_780_000_000_100)],
    )
    .await;
    let daemon = spawn_daemon(&env).await;
    std::fs::write(env.profile_path().with_file_name("broken.toml"), "name = [").unwrap();
    let read = run_chanvoy(&env, &["read", "updates"]).await;
    let wait = run_chanvoy(
        &env,
        &[
            "--json",
            "wait",
            "updates",
            "--after",
            "anchor",
            "--timeout",
            "3s",
        ],
    )
    .await;
    assert!(stop_daemon_cleanly(&env, daemon).await);
    for out in [&read, &wait] {
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(out.status.success(), "{err}");
        assert_eq!(err.matches("WARN").count(), 1, "{err}");
    }
    let payload: serde_json::Value = serde_json::from_slice(&wait.stdout).unwrap();
    assert_eq!(payload["messages"][0]["id"], "match");
    assert_eq!(payload["profile_warnings"].as_array().unwrap().len(), 1);
}

#[tokio::test]
async fn doctor_scores_invalid_neighbors_as_hard_failures() {
    let env = TestEnv::new("doctor-profiles").await;
    env.write_default_profile("test-bot", "example");
    env.mock_baseline_for_team("bot-id", "test-bot", "team-id-456", "example")
        .await;
    let daemon = spawn_daemon(&env).await;
    std::fs::write(env.profile_path().with_file_name("broken.toml"), "name = [").unwrap();
    let out = run_chanvoy(&env, &["--json", "doctor"]).await;
    assert!(stop_daemon_cleanly(&env, daemon).await);
    assert_eq!(out.status.code(), Some(2));
    let v: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(v["profile_warnings"].as_array().unwrap().len(), 1);
    assert!(v["notes"]
        .as_array()
        .unwrap()
        .iter()
        .any(|n| n.as_str().unwrap().contains("FAIL profile")));
}
