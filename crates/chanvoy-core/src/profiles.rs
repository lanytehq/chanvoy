//! One bounded read and one redacted diagnostic per profile.
use super::*;

#[derive(Debug, Clone, Serialize)]
pub struct ProfileWarning {
    pub path: String,
    pub error: String,
}

impl std::fmt::Display for ProfileWarning {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "profile {}: {}", self.path, self.error)
    }
}

#[derive(Default)]
pub struct ProfileInventory {
    pub profiles: Vec<Profile>,
    pub invalid: Vec<(String, ProfileWarning)>,
}

fn printable(s: &str) -> String {
    let mut result = String::with_capacity(s.len());
    for c in s.chars() {
        if c.is_control() {
            result.extend(c.escape_default());
        } else {
            result.push(c);
        }
    }
    result
}

fn warning(path: &Path, error: String) -> ProfileWarning {
    ProfileWarning {
        path: printable(&path.to_string_lossy()),
        error: printable(&error),
    }
}

/// Names are used as single file components for configuration and runtime state.
pub fn validate_profile_name(name: &str) -> Result<(), CoreError> {
    if name.trim().is_empty()
        || matches!(name, "." | "..")
        || name.contains(['/', '\\'])
        || name.chars().any(char::is_control)
    {
        return Err(CoreError::InvalidProfileName);
    }
    Ok(())
}

fn parse(path: &Path, contents: &str) -> Result<Profile, CoreError> {
    let invalid = |message: String| CoreError::InvalidProfile(warning(path, message));
    let mut profile: Profile = toml::from_str(contents).map_err(|err: toml::de::Error| {
        // Parser messages can quote arbitrary credential values and source lines.
        for field in [
            "name",
            "role",
            "scope",
            "provider",
            "bot_username",
            "team_name",
            "server_url",
            "env_name",
            "use_profile",
            "credential_mode",
            "capability_class",
            "env_file",
            "ipc",
            "reduce",
            "monitored_channels",
        ] {
            for issue in ["missing", "duplicate"] {
                if err
                    .message()
                    .starts_with(&format!("{issue} field `{field}`"))
                {
                    return invalid(format!("{issue} {field}"));
                }
            }
        }
        let offset = err.span().map_or(0, |s| s.start.min(contents.len()));
        let before = &contents.as_bytes()[..offset];
        let line = before.iter().filter(|&&b| b == b'\n').count() + 1;
        let column = before.iter().rev().take_while(|&&b| b != b'\n').count() + 1;
        invalid(format!(
            "invalid TOML or field value at line {line}, byte column {column}"
        ))
    })?;
    let stem = path
        .file_stem()
        .and_then(|s| s.to_str())
        .ok_or_else(|| invalid("invalid filename".into()))?;
    if profile.name.is_empty() {
        profile.name = stem.into();
    }
    if profile.name != stem || validate_profile_name(stem).is_err() {
        return Err(invalid(
            "name must match profile filename without control characters".into(),
        ));
    }
    validate_fields(&profile, path)?;
    Ok(profile)
}

pub(super) fn validate_fields(profile: &Profile, path: &Path) -> Result<(), CoreError> {
    let invalid = |message: String| CoreError::InvalidProfile(warning(path, message));
    if profile
        .reduce
        .as_ref()
        .is_some_and(|r| validate_profile_name(&r.use_profile).is_err())
    {
        return Err(invalid("invalid reduce.use_profile name".into()));
    }
    for (key, value) in [
        ("team_name", &profile.team_name),
        ("env_name", &profile.env_name),
        ("role", &profile.role),
        ("scope", &profile.scope),
        ("server_url", &profile.server_url),
    ] {
        if value.trim().is_empty() {
            return Err(invalid(format!("empty {key}")));
        }
    }
    if profile.credential_mode == CredentialMode::EnvFile
        && profile
            .env_file
            .as_ref()
            .is_none_or(|p| p.as_os_str().is_empty())
    {
        return Err(invalid(
            "missing env_file (required for env_file credentials)".into(),
        ));
    }
    Ok(())
}

fn read(path: &Path) -> Result<Profile, CoreError> {
    parse(path, &read_tool_owned_file(path, DEFAULT_MAX_BYTES)?)
}

pub fn load_profile(name: &str) -> Result<Profile, CoreError> {
    validate_profile_name(name)?;
    let path = default_profile_dir().join(format!("{name}.toml"));
    match read(&path) {
        Err(CoreError::SafeRead(err))
            if err.is_not_found()
                && matches!(fs::symlink_metadata(&path), Err(e) if e.kind() == std::io::ErrorKind::NotFound) =>
        {
            Err(CoreError::ProfileNotFound(name.into()))
        }
        result => result,
    }
}

fn inspect(path: &Path, owned: bool) -> Result<Profile, ProfileWarning> {
    let result = if owned {
        read(path)
    } else {
        read_caller_named_file(path, DEFAULT_MAX_BYTES)
            .map_err(CoreError::from)
            .and_then(|contents| parse(path, &contents))
    };
    result.map_err(|e| match e {
        CoreError::InvalidProfile(w) => w,
        other => warning(path, other.to_string()),
    })
}

pub fn scan_profiles(dir: &Path) -> Result<ProfileInventory, CoreError> {
    let mut result = ProfileInventory::default();
    let entries = match fs::read_dir(dir) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(result),
        other => other?,
    };
    let mut paths = entries
        .map(|e| e.map(|e| e.path()))
        .collect::<Result<Vec<_>, _>>()?;
    paths.sort();
    for path in paths {
        if path.extension().and_then(|s| s.to_str()) != Some("toml") {
            continue;
        }
        match inspect(&path, true) {
            Ok(profile) => result.profiles.push(profile),
            Err(error) => result.invalid.push((
                path.file_stem()
                    .unwrap_or_default()
                    .to_string_lossy()
                    .into_owned(),
                error,
            )),
        }
    }
    result.profiles.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(result)
}

pub fn validate_profiles(path: Option<&Path>) -> Result<(usize, Vec<ProfileWarning>), CoreError> {
    if let Some(path) = path {
        let owned = path.parent() == Some(default_profile_dir().as_path());
        return Ok((1, inspect(path, owned).err().into_iter().collect()));
    }
    let mut dirs = vec![default_profile_dir()];
    if env::var_os("CHANVOY_CONFIG_DIR").is_none() {
        if let Some(home) = dirs::home_dir() {
            dirs.push(home.join(".config/lanytehq/chanvoy/profiles"));
        }
    }
    dirs.sort();
    dirs.dedup();
    let mut count = 0;
    let mut errors = Vec::new();
    for dir in dirs {
        let inventory = scan_profiles(&dir)?;
        count += inventory.profiles.len() + inventory.invalid.len();
        errors.extend(inventory.invalid.into_iter().map(|(_, w)| w));
    }
    Ok((count, errors))
}
