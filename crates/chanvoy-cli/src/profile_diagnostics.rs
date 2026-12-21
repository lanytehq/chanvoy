//! Invocation-local diagnostics. Only serialization uses task-local state.
//! Resolution and target checks always receive the inventory explicitly.
use super::CliError;
use chanvoy_core::{ProfileInventory, ProfileWarning};
use serde_json::{json, Value};

tokio::task_local! {
    pub static WARNINGS: Vec<ProfileWarning>;
}

pub fn report(json: bool, warnings: &[ProfileWarning]) {
    if warnings.is_empty() {
        return;
    }
    if json {
        eprintln!("{}", json!({"level":"WARN","profile_warnings":warnings}));
    } else {
        for item in warnings {
            eprintln!("WARN {item}");
        }
    }
}

fn with_warnings<T: serde::Serialize + ?Sized>(value: &T) -> serde_json::Result<Value> {
    let mut result = serde_json::to_value(value)?;
    if let Value::Object(map) = &mut result {
        let _ = WARNINGS.try_with(|items| {
            if !items.is_empty() {
                map.insert("profile_warnings".into(), json!(items));
            }
        });
    }
    Ok(result)
}

pub fn write_event(
    writer: impl std::io::Write,
    event: &impl serde::Serialize,
) -> serde_json::Result<()> {
    if WARNINGS.try_with(|w| !w.is_empty()).unwrap_or(false) {
        serde_json::to_writer(writer, &with_warnings(event)?)
    } else {
        serde_json::to_writer(writer, event)
    }
}

pub fn pretty<T: serde::Serialize + ?Sized>(value: &T) -> serde_json::Result<String> {
    if WARNINGS.try_with(|w| !w.is_empty()).unwrap_or(false) {
        serde_json::to_string_pretty(&with_warnings(value)?)
    } else {
        serde_json::to_string_pretty(value)
    }
}

pub fn check_target(
    inventory: &ProfileInventory,
    name: &str,
    suggest: bool,
) -> Result<(), CliError> {
    chanvoy_core::validate_profile_name(name)?;
    if let Some((_, warning)) = inventory.invalid.iter().find(|(n, _)| n == name) {
        return Err(chanvoy_core::CoreError::InvalidProfile(warning.clone()).into());
    }
    if suggest && !inventory.profiles.iter().any(|p| p.name == name) {
        let names: Vec<_> = inventory
            .profiles
            .iter()
            .filter(|p| p.bot_username == name)
            .map(|p| p.name.as_str())
            .collect();
        if !names.is_empty() {
            return Err(CliError::Bootstrap(format!("profile {name} not found. The bot username matches configured profiles. Choose --profile explicitly from {}",names.join(", "))));
        }
    }
    Ok(())
}

pub fn validate(json: bool, path: Option<&std::path::Path>) -> Result<(), CliError> {
    let (checked, warnings) = chanvoy_core::validate_profiles(path)?;
    report(json, &warnings);
    if json {
        println!(
            "{}",
            json!({"checked":checked,"valid":warnings.is_empty(),"profile_warnings":warnings})
        );
    } else {
        println!("Checked {checked} profile(s), {} invalid", warnings.len());
    }
    if !warnings.is_empty() {
        return Err(CliError::Bootstrap("profile validation failed".into()));
    }
    Ok(())
}
