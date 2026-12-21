/// Elevated Windows accounts can default to the Administrators group as
/// owner. A Runner home must belong to the account starting the service.
pub fn home() -> tempfile::TempDir {
    #[cfg(windows)]
    let directory = undercurrent_platform_windows::with_current_user_file_owner(tempfile::tempdir)
        .expect("set the current user as temporary directory owner");
    #[cfg(unix)]
    let directory = tempfile::tempdir();
    directory.expect("create temporary Runner home")
}
