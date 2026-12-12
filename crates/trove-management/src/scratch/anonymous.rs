//! Bounded Linux procfs accounting for this host and its provider children.
use super::*;
use std::{collections::VecDeque, io::Read, os::unix::ffi::OsStrExt, path::Component};

const MAX_PROCESSES: usize = 128;
const MAX_THREADS: usize = 2_048;
const MAX_FDS: usize = 16_384;
const MAX_CHILD_BYTES: u64 = 4096;

fn exceeds_limit() -> io::Error {
    io::Error::other("scratch descriptor scan incomplete")
}

fn scratch_link(root: &Path, link: &Path) -> bool {
    link.strip_prefix(root).is_ok_and(|relative| {
        relative
            .components()
            .all(|c| matches!(c, Component::Normal(_)))
            && relative.as_os_str().as_bytes().ends_with(b" (deleted)")
    })
}

fn anonymous_len(meta: &fs::Metadata, device: u64, seen: &mut Inodes) -> u64 {
    if meta.is_file()
        && meta.nlink() == 0
        && meta.dev() == device
        && seen.insert((device, meta.ino()))
    {
        meta.len()
    } else {
        0
    }
}

#[cfg(target_os = "linux")]
pub(super) fn used_bytes(root: &Path, seen: &mut Inodes) -> io::Result<u64> {
    let root = fs::canonicalize(root)?;
    let device = fs::metadata(&root)?.dev();
    scan(Path::new("/proc"), std::process::id(), &root, device, seen)
}

fn scan(procfs: &Path, pid: u32, root: &Path, device: u64, seen: &mut Inodes) -> io::Result<u64> {
    let mut remaining_fds = MAX_FDS;
    let mut remaining_threads = MAX_THREADS;
    let mut processes = HashSet::from([pid]);
    let mut queue = VecDeque::from([pid]);
    let mut total = 0u64;
    while let Some(child) = queue.pop_front() {
        let process = procfs.join(child.to_string());
        let fds = match fs::read_dir(process.join("fd")) {
            Err(e) if child != pid && e.kind() == io::ErrorKind::NotFound => continue,
            entries => entries?,
        };
        for entry in fds {
            remaining_fds = remaining_fds.checked_sub(1).ok_or_else(exceeds_limit)?;
            let fd = entry?.path();
            // A descriptor can disappear or be reused during observation. Never
            // open file contents, and stat only plausible anonymous scratch files.
            let mut candidate = || -> io::Result<u64> {
                let link = fs::read_link(&fd)?;
                if !scratch_link(root, &link) {
                    return Ok(0);
                }
                let meta = fs::metadata(&fd)?;
                if fs::read_link(&fd)? != link {
                    return Ok(0);
                }
                Ok(anonymous_len(&meta, device, seen))
            };
            match candidate() {
                Ok(bytes) => total = total.checked_add(bytes).ok_or_else(exceeds_limit)?,
                Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
                Err(e) => return Err(e),
            }
        }
        // A Tokio worker can spawn a provider from any thread. Read only this
        // process tree's child lists instead of enumerating all system PIDs.
        let tasks = match fs::read_dir(process.join("task")) {
            Err(e) if child != pid && e.kind() == io::ErrorKind::NotFound => continue,
            entries => entries?,
        };
        for task in tasks {
            remaining_threads = remaining_threads.checked_sub(1).ok_or_else(exceeds_limit)?;
            let path = task?.path().join("children");
            let mut children = String::new();
            let file = match fs::File::open(&path) {
                Err(e)
                    if e.kind() == io::ErrorKind::NotFound && !path.parent().unwrap().exists() =>
                {
                    continue;
                }
                file => file?,
            };
            if file
                .take(MAX_CHILD_BYTES + 1)
                .read_to_string(&mut children)? as u64
                > MAX_CHILD_BYTES
            {
                return Err(exceeds_limit());
            }
            for child in children.split_ascii_whitespace() {
                let id = child.parse::<u32>().map_err(|_| exceeds_limit())?;
                if processes.insert(id) {
                    if processes.len() > MAX_PROCESSES {
                        return Err(exceeds_limit());
                    }
                    queue.push_back(id);
                }
            }
        }
    }
    Ok(total)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn anonymous_files_are_scoped_to_the_root_and_deduplicated_by_inode() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("scratch");
        fs::create_dir(&root).unwrap();
        assert!(scratch_link(&root, &root.join("sub/#12 (deleted)")));
        for name in [
            "scratch-sibling/f (deleted)",
            "scratch/../elsewhere (deleted)",
            "scratch/live",
        ] {
            assert!(!scratch_link(&root, &tmp.path().join(name)));
        }
        let path = root.join("regular (deleted)");
        let file = fs::File::create(&path).unwrap();
        file.set_len(123).unwrap();
        let device = file.metadata().unwrap().dev();
        let mut seen = Inodes::new();
        assert_eq!(
            anonymous_len(&file.metadata().unwrap(), device, &mut seen),
            0
        );
        fs::remove_file(path).unwrap();
        let meta = file.metadata().unwrap();
        assert_eq!(anonymous_len(&meta, device.wrapping_add(1), &mut seen), 0);
        assert_eq!(anonymous_len(&meta, device, &mut seen), 123);
        assert_eq!(
            anonymous_len(
                &file.try_clone().unwrap().metadata().unwrap(),
                device,
                &mut seen
            ),
            0
        );
        let procfs = tmp.path().join("proc");
        for (pid, children) in [(1, "2"), (2, "")] {
            let base = procfs.join(pid.to_string());
            fs::create_dir_all(base.join("fd")).unwrap();
            fs::create_dir_all(base.join("task/t")).unwrap();
            fs::write(base.join("task/t/children"), children).unwrap();
        }
        assert_eq!(scan(&procfs, 1, &root, device, &mut seen).unwrap(), 0);
        fs::write(
            procfs.join("2/task/t/children"),
            "3 ".repeat(MAX_CHILD_BYTES as usize),
        )
        .unwrap();
        assert!(scan(&procfs, 1, &root, device, &mut seen).is_err());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn procfs_observes_open_deleted_scratch_without_sibling_or_descriptor_double_count() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("scratch");
        fs::create_dir(&root).unwrap();
        let sibling = tmp.path().join("scratch-other");
        fs::create_dir(&sibling).unwrap();
        fs::write(root.join("named"), [1; 10]).unwrap();
        let file = tempfile::tempfile_in(&root).unwrap();
        file.set_len(123).unwrap();
        let dup = file.try_clone().unwrap();
        let other = tempfile::tempfile_in(&sibling).unwrap();
        other.set_len(4000).unwrap();
        let usage = ScratchLocation::explicit(root).usage().unwrap();
        assert_eq!(usage.space.used_bytes, Some(10));
        assert_eq!(usage.anonymous, Some(123));
        assert_eq!(usage.total(), Some(133));
        drop((file, dup, other));
    }
}
