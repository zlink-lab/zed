//! Serves `project.*` for local projects that no Zed window has open, straight from disk
//! with the same visibility rules a worktree applies.

use ignore::WalkBuilder;
use worktree::WorktreeSettings;

use super::*;

pub(super) struct DiskEntry {
    pub path: String,
    pub is_dir: bool,
    pub size: u64,
}

#[derive(Clone)]
pub(super) enum DiskScope {
    Tree,
    /// Direct children of a directory; the empty path is the root.
    Directory(String),
    File(String),
}

impl DiskScope {
    fn descends(&self, path: &str) -> bool {
        let leads_to = |target: &str| {
            target == path
                || target
                    .strip_prefix(path)
                    .is_some_and(|rest| rest.starts_with('/'))
        };
        match self {
            DiskScope::Tree => true,
            DiskScope::Directory(directory) => leads_to(directory) || is_child(directory, path),
            DiskScope::File(file) => leads_to(file),
        }
    }

    fn yields(&self, path: &str, is_dir: bool) -> bool {
        match self {
            DiskScope::Tree => true,
            DiskScope::Directory(directory) => is_child(directory, path),
            DiskScope::File(file) => !is_dir && file == path,
        }
    }
}

fn is_child(directory: &str, path: &str) -> bool {
    let rest = if directory.is_empty() {
        Some(path)
    } else {
        path.strip_prefix(directory)
            .and_then(|rest| rest.strip_prefix('/'))
    };
    rest.is_some_and(|rest| !rest.is_empty() && !rest.contains('/'))
}

fn unix_relative(root: &Path, path: &Path) -> Option<String> {
    let relative = path.strip_prefix(root).ok()?;
    let parts = relative
        .components()
        .map(|component| match component {
            Component::Normal(part) => part.to_str(),
            _ => None,
        })
        .collect::<Option<Vec<_>>>()?;
    Some(parts.join("/"))
}

pub(super) fn is_listable(path: &str, settings: &WorktreeSettings) -> bool {
    !excluded_remote_path(path)
        && RelPath::from_unix_str(path).is_ok_and(|path| {
            !settings.is_path_private(path)
                && !settings.is_path_excluded(path)
                && !settings.is_path_hidden(path)
        })
}

/// Walks `root` (canonical) honouring .gitignore and Zed's hidden, private and excluded files.
/// Symlinks are not followed or listed, so every yielded path stays under `root`. Returns at
/// most `limit` entries and whether more were found.
pub(super) fn disk_entries(
    root: &Path,
    scope: DiskScope,
    files_only: bool,
    limit: usize,
    settings: &WorktreeSettings,
) -> (Vec<DiskEntry>, bool) {
    let walk = WalkBuilder::new(root)
        .hidden(true)
        .follow_links(false)
        .require_git(false)
        .sort_by_file_name(|left, right| left.cmp(right))
        .filter_entry({
            let root = root.to_path_buf();
            let scope = scope.clone();
            let settings = settings.clone();
            move |entry| {
                entry.depth() == 0
                    || unix_relative(&root, entry.path())
                        .is_some_and(|path| is_listable(&path, &settings) && scope.descends(&path))
            }
        })
        .build();
    let mut entries = Vec::new();
    for entry in walk {
        let Ok(entry) = entry else {
            continue;
        };
        if entry.depth() == 0 {
            continue;
        }
        let Some(file_type) = entry.file_type() else {
            continue;
        };
        let is_dir = file_type.is_dir();
        if !is_dir && !file_type.is_file() {
            continue;
        }
        if files_only && is_dir {
            continue;
        }
        let Some(path) = unix_relative(root, entry.path()) else {
            continue;
        };
        if !scope.yields(&path, is_dir) {
            continue;
        }
        if entries.len() == limit {
            return (entries, true);
        }
        let size = if is_dir {
            0
        } else {
            entry.metadata().map_or(0, |metadata| metadata.len())
        };
        entries.push(DiskEntry { path, is_dir, size });
    }
    (entries, false)
}

/// `path` must already be a validated relative path.
pub(super) fn disk_directory_allowed(root: &Path, path: &str, settings: &WorktreeSettings) -> bool {
    if path.is_empty() {
        return true;
    }
    let parent = path.rsplit_once('/').map_or("", |(parent, _)| parent);
    let (entries, _) = disk_entries(
        root,
        DiskScope::Directory(parent.to_string()),
        false,
        usize::MAX,
        settings,
    );
    entries
        .iter()
        .any(|entry| entry.is_dir && entry.path == path)
        && fs::canonicalize(root.join(path))
            .is_ok_and(|absolute| absolute.starts_with(root) && absolute.is_dir())
}

/// `path` must already be a validated relative path.
pub(super) fn disk_file(
    root: &Path,
    path: &str,
    settings: &WorktreeSettings,
) -> std::result::Result<PathBuf, &'static str> {
    let (entries, _) = disk_entries(root, DiskScope::File(path.to_string()), true, 1, settings);
    if entries.is_empty() && !is_listable(path, settings) {
        return Err("FILE_UNAVAILABLE");
    }
    let candidate = fs::canonicalize(root.join(path)).map_err(|_| "FILE_UNAVAILABLE")?;
    if !candidate.starts_with(root) || !candidate.is_file() {
        return Err("FILE_UNAVAILABLE");
    }
    Ok(candidate)
}

/// A file named by absolute path that lies outside the folder of the project a request is
/// about. It is served only when, with every symlink resolved, it sits below one of `roots`
/// (canonical folders) and the visibility rules allow its path below the deepest such folder.
pub(super) fn outside_file(
    path: &str,
    roots: &[PathBuf],
    settings: &WorktreeSettings,
) -> std::result::Result<PathBuf, &'static str> {
    if path.len() > 1024 || !Path::new(path).is_absolute() {
        return Err("INVALID_REQUEST");
    }
    let candidate = fs::canonicalize(path).map_err(|_| "FILE_UNAVAILABLE")?;
    let root = roots
        .iter()
        .filter(|root| candidate.starts_with(root))
        .max_by_key(|root| root.components().count())
        .ok_or("FILE_UNAVAILABLE")?;
    let relative = unix_relative(root, &candidate).ok_or("FILE_UNAVAILABLE")?;
    disk_file(root, &relative, settings)
}

#[cfg(test)]
mod tests {
    use super::*;
    use util::paths::{PathMatcher, PathStyle};

    fn settings() -> WorktreeSettings {
        let matcher = |patterns: &[&str]| {
            PathMatcher::new(patterns.iter().copied(), PathStyle::local()).unwrap_or_default()
        };
        WorktreeSettings {
            prevent_sharing_in_public_channels: false,
            file_scan_exclusions: matcher(&["**/.git"]),
            file_scan_inclusions: matcher(&[]),
            parent_dir_scan_inclusions: matcher(&[]),
            scan_symlinks: Default::default(),
            file_scan_depth: None,
            private_files: matcher(&["**/*.crt"]),
            hidden_files: matcher(&[]),
            read_only_files: matcher(&[]),
        }
    }

    fn project() -> (tempfile::TempDir, PathBuf) {
        let directory = tempfile::tempdir().expect("temporary directory");
        let root = fs::canonicalize(directory.path()).expect("canonical root");
        for (path, content) in [
            (".gitignore", "build/\n*.log\n"),
            ("README.md", "hello world"),
            ("src/main.rs", "fn main() { hello(); }"),
            ("src/nested/lib.rs", "pub fn hello() {}"),
            ("build/out.txt", "hello"),
            ("debug.log", "hello"),
            ("server.crt", "hello"),
            ("secret.pem", "hello"),
            (".env", "TOKEN=hello"),
            ("node_modules/package/index.js", "hello"),
        ] {
            let absolute = root.join(path);
            if let Some(parent) = absolute.parent() {
                fs::create_dir_all(parent).expect("create directory");
            }
            fs::write(absolute, content).expect("write file");
        }
        (directory, root)
    }

    fn paths(entries: &[DiskEntry]) -> Vec<&str> {
        entries.iter().map(|entry| entry.path.as_str()).collect()
    }

    #[test]
    fn tree_listing_skips_ignored_hidden_private_and_excluded() {
        let (_directory, root) = project();
        let (entries, truncated) = disk_entries(&root, DiskScope::Tree, false, 100, &settings());
        assert!(!truncated);
        assert_eq!(
            paths(&entries),
            [
                "README.md",
                "src",
                "src/main.rs",
                "src/nested",
                "src/nested/lib.rs"
            ]
        );
        assert_eq!(entries[0].size, 11);
        assert!(entries[1].is_dir);

        let (files, truncated) = disk_entries(&root, DiskScope::Tree, true, 2, &settings());
        assert!(truncated);
        assert_eq!(paths(&files), ["README.md", "src/main.rs"]);
    }

    #[test]
    fn directory_listing_returns_direct_children() {
        let (_directory, root) = project();
        let (entries, _) = disk_entries(
            &root,
            DiskScope::Directory(String::new()),
            false,
            100,
            &settings(),
        );
        assert_eq!(paths(&entries), ["README.md", "src"]);
        let (entries, _) = disk_entries(
            &root,
            DiskScope::Directory("src".to_string()),
            false,
            100,
            &settings(),
        );
        assert_eq!(paths(&entries), ["src/main.rs", "src/nested"]);
        assert!(disk_directory_allowed(&root, "src/nested", &settings()));
        assert!(!disk_directory_allowed(&root, "build", &settings()));
        assert!(!disk_directory_allowed(&root, "missing", &settings()));
    }

    #[test]
    fn file_access_follows_listing_rules() {
        let (_directory, root) = project();
        assert_eq!(
            disk_file(&root, "src/nested/lib.rs", &settings()),
            Ok(root.join("src/nested/lib.rs"))
        );
        for path in [
            "server.crt",
            "secret.pem",
            "src",
            "missing.rs",
            "build/missing.png",
        ] {
            assert_eq!(
                disk_file(&root, path, &settings()),
                Err("FILE_UNAVAILABLE"),
                "{path}"
            );
        }
    }

    #[test]
    fn ignored_files_are_served_by_path_but_not_excluded_or_private_ones() {
        let (_directory, root) = project();
        fs::write(root.join("build/shot.png"), "png").expect("write file");
        for path in ["build/shot.png", "build/out.txt", "debug.log"] {
            assert_eq!(
                disk_file(&root, path, &settings()),
                Ok(root.join(path)),
                "{path}"
            );
        }
        for path in ["node_modules/package/index.js", "server.crt", "secret.pem"] {
            assert_eq!(
                disk_file(&root, path, &settings()),
                Err("FILE_UNAVAILABLE"),
                "{path}"
            );
        }
    }

    #[cfg(unix)]
    #[test]
    fn symlinks_out_of_the_root_are_not_served() {
        let (_directory, root) = project();
        let outside = tempfile::tempdir().expect("temporary directory");
        fs::write(outside.path().join("secret.txt"), "outside").expect("write file");
        std::os::unix::fs::symlink(outside.path(), root.join("linked")).expect("symlink");
        std::os::unix::fs::symlink(outside.path().join("secret.txt"), root.join("file.txt"))
            .expect("symlink");
        let (entries, _) = disk_entries(&root, DiskScope::Tree, false, 100, &settings());
        assert!(
            !paths(&entries)
                .iter()
                .any(|path| path.starts_with("linked") || *path == "file.txt")
        );
        assert_eq!(
            disk_file(&root, "file.txt", &settings()),
            Err("FILE_UNAVAILABLE")
        );
        assert_eq!(
            disk_file(&root, "linked/secret.txt", &settings()),
            Err("FILE_UNAVAILABLE")
        );
    }

    fn absolute(root: &Path, path: &str) -> String {
        root.join(path).to_string_lossy().into_owned()
    }

    #[test]
    fn outside_files_follow_the_listing_rules_of_their_folder() {
        let (_directory, root) = project();
        fs::write(root.join("build/shot.png"), "png").expect("write file");
        let roots = [root.clone()];
        for path in [
            "src/nested/lib.rs",
            "README.md",
            "build/shot.png",
            "debug.log",
        ] {
            assert_eq!(
                outside_file(&absolute(&root, path), &roots, &settings()),
                Ok(root.join(path)),
                "{path}"
            );
        }
        for path in [
            ".env",
            ".gitignore",
            "server.crt",
            "secret.pem",
            "node_modules/package/index.js",
            "src",
            "missing.rs",
        ] {
            assert_eq!(
                outside_file(&absolute(&root, path), &roots, &settings()),
                Err("FILE_UNAVAILABLE"),
                "{path}"
            );
        }
    }

    #[test]
    fn outside_files_must_be_absolute_and_below_an_allowed_folder() {
        let (_directory, root) = project();
        let (_other_directory, other) = project();
        let roots = [root.clone()];
        assert_eq!(
            outside_file("src/main.rs", &roots, &settings()),
            Err("INVALID_REQUEST")
        );
        assert_eq!(
            outside_file(&"/a".repeat(600), &roots, &settings()),
            Err("INVALID_REQUEST")
        );
        assert_eq!(
            outside_file(&absolute(&other, "src/main.rs"), &roots, &settings()),
            Err("FILE_UNAVAILABLE")
        );
        assert_eq!(
            outside_file(&absolute(&other, "src/main.rs"), &[], &settings()),
            Err("FILE_UNAVAILABLE")
        );
        assert_eq!(
            outside_file(
                &absolute(&other, "src/main.rs"),
                &[root.clone(), other.clone()],
                &settings()
            ),
            Ok(other.join("src/main.rs"))
        );
        assert_eq!(
            outside_file(
                &absolute(&root, "../../../../../../etc/passwd"),
                &roots,
                &settings()
            ),
            Err("FILE_UNAVAILABLE")
        );
    }

    #[test]
    fn outside_files_cannot_climb_back_into_hidden_files() {
        let (_directory, root) = project();
        let roots = [root.clone()];
        assert_eq!(
            outside_file(&absolute(&root, "src/../.env"), &roots, &settings()),
            Err("FILE_UNAVAILABLE")
        );
        assert_eq!(
            outside_file(&absolute(&root, "src/./main.rs"), &roots, &settings()),
            Ok(root.join("src/main.rs"))
        );
    }

    #[test]
    fn a_folder_that_contains_another_allowed_folder_uses_the_deepest_one() {
        let (_directory, root) = project();
        fs::create_dir_all(root.join("src/.hidden")).expect("create directory");
        fs::write(root.join("src/.hidden/notes.txt"), "notes").expect("write file");
        let inner = root.join("src/.hidden");
        assert_eq!(
            outside_file(
                &absolute(&root, "src/.hidden/notes.txt"),
                &[root.clone()],
                &settings()
            ),
            Err("FILE_UNAVAILABLE")
        );
        assert_eq!(
            outside_file(
                &absolute(&root, "src/.hidden/notes.txt"),
                &[root.clone(), inner.clone()],
                &settings()
            ),
            Ok(inner.join("notes.txt"))
        );
    }

    #[cfg(unix)]
    #[test]
    fn outside_files_are_judged_by_where_their_symlinks_lead() {
        let (_directory, root) = project();
        let elsewhere = tempfile::tempdir().expect("temporary directory");
        let elsewhere = fs::canonicalize(elsewhere.path()).expect("canonical folder");
        fs::write(elsewhere.join("note.txt"), "note").expect("write file");
        let link = |target: PathBuf, name: &str| {
            let link = root.join(name);
            std::os::unix::fs::symlink(target, &link).expect("symlink");
            absolute(&root, name)
        };
        let roots = [root.clone()];
        assert_eq!(
            outside_file(
                &link(elsewhere.join("note.txt"), "to-note.txt"),
                &roots,
                &settings()
            ),
            Err("FILE_UNAVAILABLE")
        );
        assert_eq!(
            outside_file(&link(elsewhere.clone(), "to-folder"), &roots, &settings()),
            Err("FILE_UNAVAILABLE")
        );
        assert_eq!(
            outside_file(&link(root.join(".env"), "to-env"), &roots, &settings()),
            Err("FILE_UNAVAILABLE")
        );
        assert_eq!(
            outside_file(
                &link(root.join("src/main.rs"), "to-main"),
                &roots,
                &settings()
            ),
            Ok(root.join("src/main.rs"))
        );
        std::os::unix::fs::symlink(root.join("README.md"), elsewhere.join("readme-link"))
            .expect("symlink");
        assert_eq!(
            outside_file(&absolute(&elsewhere, "readme-link"), &roots, &settings()),
            Ok(root.join("README.md"))
        );
    }
}
