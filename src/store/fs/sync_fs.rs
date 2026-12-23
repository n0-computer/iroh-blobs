//! Flush the data filesystem when opening a PowerLoss store, where supported.

use std::{io, path::Path};

#[cfg(any(target_os = "linux", target_os = "android"))]
pub(super) fn sync(path: &Path) -> io::Result<()> {
    use std::os::fd::AsRawFd;

    let dir = std::fs::File::open(path)?;
    // SAFETY: `dir` owns a valid descriptor for the duration of the call.
    if unsafe { libc::syncfs(dir.as_raw_fd()) } == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

#[cfg(any(target_os = "macos", target_os = "ios"))]
fn should_fallback_to_dir_sync(error: libc::c_int) -> bool {
    matches!(
        error,
        libc::EPERM | libc::EACCES | libc::ENOTSUP | libc::EINVAL
    )
}

#[cfg(any(target_os = "macos", target_os = "ios"))]
pub(super) fn sync(path: &Path) -> io::Result<()> {
    use std::os::fd::AsRawFd;

    // Available since macOS 10.8 / iOS 6, but not exposed by the libc crate.
    unsafe extern "C" {
        fn fsync_volume_np(fd: libc::c_int, flags: libc::c_int) -> libc::c_int;
    }
    const SYNC_VOLUME_FULLSYNC: libc::c_int = 0x01;
    const SYNC_VOLUME_WAIT: libc::c_int = 0x02;

    let dir = std::fs::File::open(path)?;
    // SAFETY: `dir` owns a valid descriptor and both flags are documented.
    let error =
        unsafe { fsync_volume_np(dir.as_raw_fd(), SYNC_VOLUME_FULLSYNC | SYNC_VOLUME_WAIT) };
    if error == 0 {
        Ok(())
    } else if should_fallback_to_dir_sync(error) {
        // Sandboxed macOS/iOS processes and some removable or FUSE volumes disallow
        // volume-wide fsync_volume_np; fall back to syncing the store directory descriptor.
        dir.sync_all()
    } else {
        // Unlike syncfs, this API returns the error number directly.
        Err(io::Error::from_raw_os_error(error))
    }
}

#[cfg(not(any(
    target_os = "linux",
    target_os = "android",
    target_os = "macos",
    target_os = "ios"
)))]
pub(super) fn sync(_path: &Path) -> io::Result<()> {
    // Preserve existing behavior on other platforms. In particular, Windows'
    // volume-wide FlushFileBuffers requires administrator privileges.
    Ok(())
}

#[cfg(all(test, any(target_os = "macos", target_os = "ios")))]
mod tests {
    use super::*;

    #[test]
    fn sandbox_and_unsupported_errors_fall_back_to_dir_sync() {
        for err in [libc::EPERM, libc::EACCES, libc::ENOTSUP, libc::EINVAL] {
            assert!(should_fallback_to_dir_sync(err));
        }
        assert!(!should_fallback_to_dir_sync(libc::EIO));
        assert!(!should_fallback_to_dir_sync(libc::EBADF));
    }

    #[test]
    fn sync_succeeds_on_temp_dir() {
        let dir = tempfile::tempdir().unwrap();
        sync(dir.path()).unwrap();
    }
}
