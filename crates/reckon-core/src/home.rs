use std::path::PathBuf;

/// The user's home directory.
///
/// `$HOME` wins when it is set and non-empty (tests and Unix behave as
/// before). Otherwise the platform default from [`std::env::home_dir`], which
/// on Windows is the user profile: `HOME` is usually not set there, e.g. when
/// reckon is started by a GUI app rather than a Unix-like shell. Falls back to
/// `.` only when neither is known.
#[must_use]
pub fn home_dir() -> PathBuf {
    std::env::var_os("HOME")
        .filter(|home| !home.is_empty())
        .map(PathBuf::from)
        .or_else(std::env::home_dir)
        .unwrap_or_else(|| PathBuf::from("."))
}
