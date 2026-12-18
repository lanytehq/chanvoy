//! Explicit recovery of a legacy pathname only. No automatic lifecycle path
//! calls this, and neither a failed connect nor a missing PID proves absence.
use super::{
    filesystem::{FileFingerprint, PrivateDirectory},
    observe_listener_table, ListenerTableObservation, Namespace, NativeCandidateKind, PathBytes,
    RuntimeAuthority, RuntimeError,
};
use std::{
    ffi::{CString, OsStr},
    fs, io,
    os::unix::ffi::OsStrExt,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

fn absent(path: &Path) -> Result<(), RuntimeError> {
    match fs::symlink_metadata(path) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e.into()),
        Ok(_) => Err(RuntimeError::Invalid("PID record present; use daemon stop")),
    }
}

fn conflicts(kind: &NativeCandidateKind, profile: &str, namespace: &Namespace) -> bool {
    match kind {
        NativeCandidateKind::Managed(marker) => {
            &marker.namespace == namespace || marker.profile == profile
        }
        NativeCandidateKind::Legacy { explicit_profile } => explicit_profile
            .as_deref()
            .is_none_or(|name| name == profile),
    }
}

fn require_legacy(authority: &RuntimeAuthority, namespace: &Namespace) -> Result<(), RuntimeError> {
    if authority.read_record(namespace)?.is_some() {
        return Err(RuntimeError::Invalid(
            "managed runtime record present; use daemon stop",
        ));
    }
    Ok(())
}

fn require_missing_pids(pid: &Path, old_pid: &Path) -> Result<(), RuntimeError> {
    absent(pid)?;
    absent(old_pid)
}

/// Quarantine only the named, configured legacy socket, under the same
/// namespace exclusion used by managed launch. Refuse symlinks at capture and revalidation.
pub async fn quarantine_orphan(profile: &str) -> Result<PathBuf, RuntimeError> {
    if profile.is_empty()
        || profile.contains('/')
        || matches!(profile, "." | "..")
        || crate::load_profile(profile)
            .map_err(|_| RuntimeError::Invalid("configured profile required"))?
            .name
            != profile
    {
        return Err(RuntimeError::Invalid("exact profile name required"));
    }
    let path = crate::socket_path_for_profile(profile);
    let pid = crate::pid_path_for_profile(profile);
    let old_pid = path.with_extension("pid");
    require_missing_pids(&pid, &old_pid)?;
    let bootstrap = crate::bootstrap_path_for_profile(profile);
    let handoff_clear = || {
        for file in [&bootstrap, &bootstrap.with_extension("json.tmp")] {
            if absent(file).is_err() {
                return Err(RuntimeError::Unavailable(
                    "bootstrap handoff present or unreadable; state retained",
                ));
            }
        }
        Ok(())
    };
    handoff_clear()?;
    let authority = RuntimeAuthority::initialize()?;
    let config = fs::canonicalize(crate::default_chanvoy_config_dir())?;
    let namespace = Namespace::derive(authority.uid(), &PathBytes::from_path(&config)?, profile)?;
    let operation = authority.try_operation(&namespace)?;
    let lease = authority.try_lifetime(&operation)?;
    let check = || {
        if fs::canonicalize(crate::default_chanvoy_config_dir())? != config {
            return Err(RuntimeError::Changed("configuration directory"));
        }
        handoff_clear()?;
        operation.verify(&authority)?;
        lease.verify(&authority)?;
        require_legacy(&authority, &namespace)?;
        require_missing_pids(&pid, &old_pid)
    };
    check()?;
    let inventory = super::native_inventory::orphan_inventory(
        authority.uid(),
        profile,
        Instant::now() + Duration::from_secs(5),
    )?;
    if inventory
        .candidates
        .iter()
        .any(|candidate| conflicts(&candidate.kind, profile, &namespace))
    {
        return Err(RuntimeError::Invalid(
            "possible live daemon for this profile; state retained",
        ));
    }
    quarantine(&path, authority.uid(), check, observe_listener_table).await
}

async fn quarantine(
    path: &Path,
    uid: u32,
    check: impl Fn() -> Result<(), RuntimeError>,
    table: impl Fn(&PathBytes) -> Result<ListenerTableObservation, RuntimeError>,
) -> Result<PathBuf, RuntimeError> {
    let raw = PathBytes::from_path(path)?;
    let name = path
        .file_name()
        .ok_or(RuntimeError::Invalid("missing socket name"))?;
    let root = fs::canonicalize(
        path.parent()
            .ok_or(RuntimeError::Invalid("missing socket parent"))?,
    )?;
    let dir = PrivateDirectory::open_canonical(&root, uid)?;
    super::locality::validate_legacy_socket_filesystem(dir.raw_fd())?;
    let canonical = PathBytes::from_path(&root.join(name))?;
    let original = FileFingerprint::of(&fs::symlink_metadata(path)?);
    let verify = || {
        check()?;
        if FileFingerprint::of(&fs::symlink_metadata(path)?) != original {
            return Err(RuntimeError::Changed("legacy socket"));
        }
        dir.verify_socket_named(name, original.identity)
    };
    verify()?;
    match tokio::time::timeout(
        Duration::from_millis(750),
        tokio::net::UnixStream::connect(path),
    )
    .await
    {
        Ok(Err(e)) if e.kind() == io::ErrorKind::ConnectionRefused => (),
        _ => {
            return Err(RuntimeError::Unavailable(
                "socket active or inconclusive; state retained",
            ))
        }
    }
    if table(&raw)? != ListenerTableObservation::NotObserved
        || (raw != canonical && table(&canonical)? != ListenerTableObservation::NotObserved)
    {
        return Err(RuntimeError::Invalid(
            "socket still in kernel table; state retained",
        ));
    }
    let target = format!(".chanvoy-orphan-{}", uuid::Uuid::new_v4());
    root.join(&target)
        .to_str()
        .ok_or(RuntimeError::Invalid("quarantine path cannot be reported"))?;
    verify()?;
    rename_exclusive(dir.raw_fd(), name, OsStr::new(&target))?;
    dir.verify_socket_named(OsStr::new(&target), original.identity)
        .map_err(|_| {
            RuntimeError::Changed(
                "quarantine completed but identity uncertain; inspect .chanvoy-orphan-*",
            )
        })?;
    Ok(root.join(target))
}

fn rename_exclusive(fd: i32, name: &OsStr, target: &OsStr) -> Result<(), RuntimeError> {
    let c =
        |s: &OsStr| CString::new(s.as_bytes()).map_err(|_| RuntimeError::Invalid("socket name"));
    let from = c(name)?;
    let to = c(target)?;
    // SAFETY: the verified directory descriptor remains open. Both names
    // are single terminated components, and an existing target is never replaced.
    #[cfg(target_os = "linux")]
    let result = unsafe {
        libc::syscall(
            libc::SYS_renameat2,
            fd,
            from.as_ptr(),
            fd,
            to.as_ptr(),
            libc::RENAME_NOREPLACE,
        )
    };
    #[cfg(target_os = "macos")]
    let result =
        unsafe { libc::renameatx_np(fd, from.as_ptr(), fd, to.as_ptr(), libc::RENAME_EXCL) };
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    let result = return Err(RuntimeError::Unavailable(
        "exclusive socket rename unsupported",
    ));
    if result != 0 {
        return Err(io::Error::last_os_error().into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::{
        fs::{symlink, PermissionsExt},
        net::UnixListener,
    };

    fn fixture() -> (tempfile::TempDir, PathBuf, u32) {
        let dir = tempfile::tempdir_in(super::super::SocketRoot::test_socket_parent()).unwrap();
        let root = dir.path().canonicalize().unwrap();
        fs::set_permissions(&root, fs::Permissions::from_mode(0o700)).unwrap();
        let uid = super::super::NativeAccount::resolve().unwrap().uid();
        (dir, root.join("bravo.sock"), uid)
    }
    fn bind(path: &Path) -> UnixListener {
        let socket = UnixListener::bind(path).unwrap();
        fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
        socket
    }
    fn clear(_: &PathBytes) -> Result<ListenerTableObservation, RuntimeError> {
        Ok(ListenerTableObservation::NotObserved)
    }

    #[test]
    fn either_pid_record_or_a_managed_record_prevents_recovery() {
        use super::super::{InstanceId, RuntimePhase, RuntimeRecord};
        let (_dir, path, uid) = fixture();
        let pid = path.with_file_name("durable.pid");
        let old = path.with_extension("pid");
        for p in [&pid, &old] {
            fs::write(p, "123").unwrap();
            assert!(require_missing_pids(&pid, &old).is_err());
            fs::remove_file(p).unwrap();
        }
        let home = super::super::filesystem::tests::fixture();
        let root = home.path();
        let config_root = PathBytes::from_path(root).unwrap();
        let namespace = Namespace::derive(uid, &config_root, "bravo").unwrap();
        let authority = RuntimeAuthority::open_for_test(root.to_owned());
        let operation = authority.try_operation(&namespace).unwrap();
        let lease = authority.try_lifetime(&operation).unwrap();
        require_legacy(&authority, &namespace).unwrap();
        let record = RuntimeRecord {
            schema_version: 1,
            namespace: namespace.clone(),
            instance_uuid: InstanceId::new(),
            revision: 0,
            phase: RuntimePhase::Starting,
            uid,
            config_root,
            profile: "bravo".into(),
            process: None,
            socket: None,
            build: None,
            ready: false,
        };
        authority
            .create_starting(&operation, &lease, &record)
            .unwrap();
        assert!(require_legacy(&authority, &namespace).is_err());
    }

    #[test]
    fn same_profile_across_configuration_roots_and_ambiguous_legacy_candidates_block() {
        use super::super::{InstanceId, RuntimeLaunchMarker};
        let (_dir, path, uid) = fixture();
        let config_root = PathBytes::from_path(path.parent().unwrap()).unwrap();
        let namespace =
            Namespace::derive(uid, &PathBytes::from_path(&path).unwrap(), "bravo").unwrap();
        let other = Namespace::derive(uid, &config_root, "bravo").unwrap();
        assert_ne!(namespace, other);
        let managed = NativeCandidateKind::Managed(RuntimeLaunchMarker {
            profile: "bravo".into(),
            namespace: other,
            config_root,
            instance_uuid: InstanceId::new(),
        });
        assert!(conflicts(&managed, "bravo", &namespace));
        for explicit_profile in [None, Some("bravo".into())] {
            assert!(conflicts(
                &NativeCandidateKind::Legacy { explicit_profile },
                "bravo",
                &namespace
            ));
        }
    }

    #[tokio::test]
    async fn moves_only_the_dead_named_socket_and_preserves_its_inode() {
        let (_dir, path, uid) = fixture();
        drop(bind(&path));
        let peer = path.with_file_name("other.sock");
        let _listener = bind(&peer);
        let before = FileFingerprint::of(&fs::symlink_metadata(&path).unwrap());
        let moved = quarantine(&path, uid, || Ok(()), clear).await.unwrap();
        assert!(!path.exists());
        assert_eq!(
            before,
            FileFingerprint::of(&fs::symlink_metadata(moved).unwrap())
        );
        assert!(std::os::unix::net::UnixStream::connect(peer).is_ok());
        let _successor = bind(&path);
    }

    #[tokio::test]
    async fn refuses_live_or_inconclusive_even_when_pid_absent() {
        let (_dir, path, uid) = fixture();
        let listener = bind(&path);
        assert!(quarantine(&path, uid, || Ok(()), clear).await.is_err());
        drop(listener);
        for denied in [false, true] {
            assert!(quarantine(
                &path,
                uid,
                || Ok(()),
                |_| if denied {
                    Err(RuntimeError::Unavailable("denied"))
                } else {
                    Ok(ListenerTableObservation::Present)
                }
            )
            .await
            .is_err());
            assert!(path.exists());
        }
    }

    #[tokio::test]
    async fn refuses_replacement_or_pid_appearing_during_observation() {
        let (_dir, path, uid) = fixture();
        let pid = path.with_extension("pid");
        drop(bind(&path));
        let result = quarantine(
            &path,
            uid,
            || absent(&pid),
            |p| {
                fs::write(&pid, "1")?;
                clear(p)
            },
        )
        .await;
        assert!(result.is_err() && path.exists() && pid.exists());
        let saved = path.with_file_name("old");
        let result = quarantine(
            &path,
            uid,
            || Ok(()),
            |p| {
                fs::rename(&path, &saved)?;
                drop(bind(&path));
                clear(p)
            },
        )
        .await;
        assert!(result.is_err() && path.exists() && saved.exists());
    }

    #[tokio::test]
    async fn refuses_links_regular_files_and_broad_permissions() {
        let (_dir, path, uid) = fixture();
        let other = path.with_file_name("original");
        drop(bind(&other));
        symlink(&other, &path).unwrap();
        assert!(quarantine(&path, uid, || Ok(()), clear).await.is_err());
        assert!(path.is_symlink());
        fs::remove_file(&path).unwrap();
        fs::write(&path, "keep").unwrap();
        assert!(quarantine(&path, uid, || Ok(()), clear).await.is_err());
        assert_eq!(fs::read_to_string(&path).unwrap(), "keep");
        fs::set_permissions(&other, fs::Permissions::from_mode(0o666)).unwrap();
        assert!(quarantine(&other, uid, || Ok(()), clear).await.is_err());
        assert!(other.exists());
    }

    #[test]
    fn quarantine_destination_is_never_overwritten() {
        let (_dir, path, uid) = fixture();
        let dir = PrivateDirectory::open_canonical(path.parent().unwrap(), uid).unwrap();
        drop(bind(&path));
        let existing = path.with_file_name("existing");
        fs::write(&existing, "keep").unwrap();
        assert!(rename_exclusive(
            dir.raw_fd(),
            path.file_name().unwrap(),
            existing.file_name().unwrap()
        )
        .is_err());
        assert_eq!(fs::read_to_string(existing).unwrap(), "keep");
        assert!(path.exists());
    }
}
