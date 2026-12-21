//! Host and cgroup memory limit probing (`02 §2`, `mem-8`, `03 §5`).
//!
//! Shared by `[memory] budget` sizing and the `zcashd-compat` preflight. The
//! probe reports the hard limit and the throttle point apart: the preflight
//! checks the hard limit, and `auto` sizing takes the tighter of the two.
//!
//! - **Linux:** reads `MemTotal` from `/proc/meminfo`. It finds the cgroup v2
//!   and v1 `memory` hierarchies in `/proc/self/mountinfo`, maps the process's
//!   cgroup from `/proc/self/cgroup` into each mount through the mount's root,
//!   and walks every visible ancestor up to the mount point. The hard limit
//!   is the minimum of `MemTotal`, cgroup v2 `memory.max`, and cgroup v1
//!   `memory.limit_in_bytes` and `memory.stat`'s `hierarchical_memory_limit`.
//!   The throttle point is the minimum cgroup v2 `memory.high`. The probe
//!   ignores `"max"`, the v1 unlimited sentinels, `MemAvailable` and
//!   `RLIMIT_AS`.
//!
//!   A cgroup v2 mount whose root lies below the hierarchy root hides the
//!   ancestors above that root, and the probe reports
//!   [`ProcessCgroup::MappedSubtree`]. A private cgroup namespace hides the
//!   ancestors above the namespace's root too, but the process sees that
//!   root as `/`, so the probe can't detect it. Cgroup v1 hides no hard
//!   limit: the kernel computes `hierarchical_memory_limit` across every
//!   ancestor.
//! - **Windows:** reads physical RAM with `GlobalMemoryStatusEx`. The hard
//!   limit is the minimum of physical RAM and the process and job memory
//!   limits of the job object that holds the process.
//! - **Other Unix targets:** queries physical RAM via `sysconf(_SC_PHYS_PAGES)
//!   * sysconf(_SC_PAGESIZE)`. No container detection.
//! - **Other targets, or an unreadable limit:** returns an error.

#[cfg(not(target_os = "linux"))]
use eyre::eyre;
use eyre::Report;

#[cfg(target_os = "linux")]
pub use linux::read_process_rss_bytes;

/// The memory limits the probe found for this process.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct HostMemory {
    /// The tightest hard limit: physical RAM, or a cgroup limit past which
    /// the kernel kills the process.
    pub hard_bytes: u64,
    /// The tightest cgroup v2 `memory.high`, past which the kernel throttles
    /// the process and reclaims its memory.
    pub high_bytes: Option<u64>,
    /// Whether the probe found the cgroup that holds the process's memory
    /// controller.
    pub cgroup: ProcessCgroup,
}

impl HostMemory {
    /// The most memory the process can use without throttling: the smaller
    /// of [`Self::hard_bytes`] and [`Self::high_bytes`].
    pub fn budget_bytes(&self) -> u64 {
        self.high_bytes
            .map_or(self.hard_bytes, |high| high.min(self.hard_bytes))
    }
}

/// Whether the probe found the cgroup that holds the process's memory
/// controller, and so could read every limit on the process.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ProcessCgroup {
    /// The process has no memory cgroup, or the platform has no cgroups.
    Absent,
    /// The probe read every limit from the process's cgroup up to the
    /// hierarchy root. In a private cgroup namespace, the namespace's root
    /// counts as the hierarchy root, so the probe can miss a limit above it.
    Mapped,
    /// A cgroup v2 mount shows the process's cgroup, but every such mount's
    /// root lies below the hierarchy root, as when a container sees only its
    /// own subtree. The probe read every directory from the process's cgroup
    /// up to the mount point. It can miss a tighter limit on an ancestor
    /// above the mount's root.
    MappedSubtree,
    /// A cgroup hierarchy is mounted, but no mount's root holds the
    /// process's cgroup, as in a private cgroup namespace that kept the
    /// host's mount. The probe read only the mount points, so it can miss the
    /// process's limit.
    Unmapped,
    /// No mount shows the process's cgroup hierarchy, so the probe read no
    /// cgroup limit.
    Unmounted,
}

/// Detect this process's memory limits.
pub fn detect_host_memory() -> Result<HostMemory, Report> {
    #[cfg(target_os = "linux")]
    {
        linux::detect_memory(&linux::ProbePaths::system())
    }

    #[cfg(any(windows, all(unix, not(target_os = "linux"))))]
    {
        let hard_bytes = detect_physical_memory_bytes()?;
        #[cfg(windows)]
        let hard_bytes = job_memory_limit_bytes().map_or(hard_bytes, |limit| limit.min(hard_bytes));
        Ok(HostMemory {
            hard_bytes,
            high_bytes: None,
            cgroup: ProcessCgroup::Absent,
        })
    }

    #[cfg(not(any(unix, windows)))]
    {
        Err(eyre!(
            "automatic host memory detection is not supported on this platform"
        ))
    }
}

#[cfg(all(unix, not(target_os = "linux")))]
#[allow(unsafe_code)]
fn detect_physical_memory_bytes() -> Result<u64, Report> {
    // SAFETY: `sysconf` takes only integer selector constants and returns a
    // scalar configuration value or `-1` on failure.
    let pages = unsafe { libc::sysconf(libc::_SC_PHYS_PAGES) };
    let page_size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
    if pages <= 0 || page_size <= 0 {
        return Err(eyre!("failed to detect physical memory via sysconf"));
    }
    let pages = u64::try_from(pages).map_err(|_| eyre!("invalid sysconf _SC_PHYS_PAGES"))?;
    let page_size = u64::try_from(page_size).map_err(|_| eyre!("invalid sysconf _SC_PAGESIZE"))?;
    Ok(pages.saturating_mul(page_size))
}

#[cfg(windows)]
#[allow(unsafe_code)]
fn detect_physical_memory_bytes() -> Result<u64, Report> {
    use windows_sys::Win32::System::SystemInformation::{GlobalMemoryStatusEx, MEMORYSTATUSEX};

    let mut status = MEMORYSTATUSEX {
        // The struct is 64 bytes, so its size fits in `u32`.
        dwLength: std::mem::size_of::<MEMORYSTATUSEX>() as u32,
        ..MEMORYSTATUSEX::default()
    };
    // SAFETY: `status` is a writable `MEMORYSTATUSEX` whose `dwLength` holds
    // its size, as `GlobalMemoryStatusEx` requires.
    if unsafe { GlobalMemoryStatusEx(&mut status) } == 0 {
        return Err(eyre!(
            "failed to detect physical memory via GlobalMemoryStatusEx: {}",
            std::io::Error::last_os_error()
        ));
    }
    if status.ullTotalPhys == 0 {
        return Err(eyre!(
            "GlobalMemoryStatusEx reported 0 bytes of physical memory"
        ));
    }
    Ok(status.ullTotalPhys)
}

/// The tightest memory limit of the job object that holds this process: its
/// per-process or its whole-job committed memory limit, whichever it sets
/// and is lower. `None` when the process is in no job, the job sets neither
/// limit, or the query fails.
///
/// In a nested job it reads the job that holds the process directly, so it
/// can miss a tighter limit on a parent job.
#[cfg(windows)]
#[allow(unsafe_code)]
fn job_memory_limit_bytes() -> Option<u64> {
    use windows_sys::Win32::System::JobObjects::{
        JobObjectExtendedLimitInformation, QueryInformationJobObject,
        JOBOBJECT_EXTENDED_LIMIT_INFORMATION, JOB_OBJECT_LIMIT_JOB_MEMORY,
        JOB_OBJECT_LIMIT_PROCESS_MEMORY,
    };

    let mut info = JOBOBJECT_EXTENDED_LIMIT_INFORMATION::default();
    // SAFETY: a null job handle queries the job that holds the calling
    // process. `info` is a writable `JOBOBJECT_EXTENDED_LIMIT_INFORMATION`,
    // the struct the `JobObjectExtendedLimitInformation` class fills, and the
    // length passed is its size. The return length pointer may be null.
    let queried = unsafe {
        QueryInformationJobObject(
            std::ptr::null_mut(),
            JobObjectExtendedLimitInformation,
            std::ptr::from_mut(&mut info).cast(),
            // The struct is under 200 bytes, so its size fits in `u32`.
            std::mem::size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>() as u32,
            std::ptr::null_mut(),
        )
    };
    if queried == 0 {
        return None;
    }
    let flags = info.BasicLimitInformation.LimitFlags;
    [
        (JOB_OBJECT_LIMIT_PROCESS_MEMORY, info.ProcessMemoryLimit),
        (JOB_OBJECT_LIMIT_JOB_MEMORY, info.JobMemoryLimit),
    ]
    .into_iter()
    .filter(|&(flag, limit)| flags & flag != 0 && limit > 0)
    .filter_map(|(_, limit)| u64::try_from(limit).ok())
    .min()
}

#[cfg(target_os = "linux")]
mod linux {
    use std::{
        fs, io,
        path::{Path, PathBuf},
    };

    use eyre::{eyre, Report};

    use super::{HostMemory, ProcessCgroup};

    /// Cgroup v1 unlimited sentinel threshold (`02 §2`, matching Linux kernel
    /// `PAGE_COUNTER_MAX` / `LONG_MAX` rounded down to page alignment).
    const CGROUP_UNLIMITED_SENTINEL: u64 = 0x7fff_ffff_ffff_f000;

    /// Sample the current process's resident set size (VmRSS) in bytes
    /// (`03 §5`: `zakura.memory.process_rss_bytes`, sampled every 10 s).
    pub fn read_process_rss_bytes() -> Option<u64> {
        let status = fs::read_to_string("/proc/self/status").ok()?;
        proc_kib_field_bytes(&status, "VmRSS:")
    }

    /// The bytes of the first `/proc` field named `prefix`, which `/proc`
    /// reports in KiB.
    pub(super) fn proc_kib_field_bytes(contents: &str, prefix: &str) -> Option<u64> {
        let kib = contents
            .lines()
            .find_map(|line| line.strip_prefix(prefix))?
            .split_whitespace()
            .next()?
            .parse::<u64>()
            .ok()?;
        Some(kib.saturating_mul(1024))
    }

    #[derive(Clone, Copy, Debug)]
    pub(super) struct ProbePaths<'a> {
        pub(super) meminfo: &'a Path,
        pub(super) self_cgroup: &'a Path,
        pub(super) self_mountinfo: &'a Path,
    }

    impl ProbePaths<'static> {
        pub(super) fn system() -> Self {
            Self {
                meminfo: Path::new("/proc/meminfo"),
                self_cgroup: Path::new("/proc/self/cgroup"),
                self_mountinfo: Path::new("/proc/self/mountinfo"),
            }
        }
    }

    /// The finite cgroup limits on the process, and whether the probe found
    /// its memory cgroup.
    struct CgroupLimits {
        /// The smallest hard limit.
        hard: Option<u64>,
        /// The smallest `memory.high`.
        high: Option<u64>,
        cgroup: ProcessCgroup,
    }

    /// The process's memory limits under `paths`: the hard limit is the
    /// smallest of `MemTotal` and every finite cgroup hard limit.
    pub(super) fn detect_memory(paths: &ProbePaths<'_>) -> Result<HostMemory, Report> {
        let mem_total = read_meminfo_total_bytes(paths.meminfo)?;
        let limits = read_cgroup_limits(paths)?;
        Ok(HostMemory {
            hard_bytes: limits.hard.map_or(mem_total, |limit| limit.min(mem_total)),
            high_bytes: limits.high,
            cgroup: limits.cgroup,
        })
    }

    fn read_meminfo_total_bytes(meminfo_path: &Path) -> Result<u64, Report> {
        let meminfo = fs::read_to_string(meminfo_path)
            .map_err(|error| eyre!("failed to read {}: {error}", meminfo_path.display()))?;
        match proc_kib_field_bytes(&meminfo, "MemTotal:") {
            Some(0) => Err(eyre!("MemTotal in {} is 0", meminfo_path.display())),
            Some(bytes) => Ok(bytes),
            None => Err(eyre!(
                "MemTotal field missing or unparsable in {}",
                meminfo_path.display()
            )),
        }
    }

    fn read_cgroup_limits(paths: &ProbePaths<'_>) -> Result<CgroupLimits, Report> {
        let mut limits = CgroupLimits {
            hard: None,
            high: None,
            cgroup: ProcessCgroup::Absent,
        };
        let Some(self_cgroup) = read_optional(paths.self_cgroup)? else {
            return Ok(limits);
        };
        let (v2_rel, v1_rel) = parse_self_cgroup_paths(&self_cgroup);
        if v2_rel.is_none() && v1_rel.is_none() {
            return Ok(limits);
        }
        let mountinfo = read_optional(paths.self_mountinfo)?.unwrap_or_default();
        let mounts = parse_cgroup_mounts(&mountinfo);

        // cgroup v2: read `memory.max` and `memory.high` across EVERY directory
        // from the process's cgroup up to the mount point inclusive (`02 §2`).
        if let Some(rel) = v2_rel {
            let (dirs, cgroup) = cgroup_dirs(&mounts, CgroupHierarchy::V2, &rel);
            limits.cgroup = cgroup;
            for dir in dirs {
                tighten(
                    &mut limits.hard,
                    parse_cgroup_limit_file(&dir.join("memory.max"))?,
                );
                tighten(
                    &mut limits.high,
                    parse_cgroup_limit_file(&dir.join("memory.high"))?,
                );
            }
        }

        // cgroup v1: read `memory.limit_in_bytes` and `memory.stat`'s
        // `hierarchical_memory_limit` across every ancestor directory (`02 §2`).
        // The leaf's `hierarchical_memory_limit` also covers ancestors above
        // the mount's root, so a v1 subtree mount hides no hard limit. A
        // process with a v1 `memory` cgroup has its memory controller there,
        // so v1's mapping decides `cgroup`.
        if let Some(rel) = v1_rel {
            let (dirs, cgroup) = cgroup_dirs(&mounts, CgroupHierarchy::V1Memory, &rel);
            limits.cgroup = match cgroup {
                ProcessCgroup::MappedSubtree => ProcessCgroup::Mapped,
                cgroup => cgroup,
            };
            for dir in dirs {
                tighten(
                    &mut limits.hard,
                    parse_cgroup_limit_file(&dir.join("memory.limit_in_bytes"))?,
                );
                tighten(
                    &mut limits.hard,
                    parse_cgroup_v1_hierarchical_limit(&dir.join("memory.stat"))?,
                );
            }
        }

        Ok(limits)
    }

    /// Lowers `min_limit` to `limit` when `limit` is finite and smaller.
    fn tighten(min_limit: &mut Option<u64>, limit: Option<u64>) {
        if let Some(limit) = limit {
            *min_limit = Some(min_limit.map_or(limit, |current| current.min(limit)));
        }
    }

    fn parse_self_cgroup_paths(self_cgroup: &str) -> (Option<String>, Option<String>) {
        let mut v2_relative_path = None;
        let mut v1_memory_relative_path = None;

        for line in self_cgroup.lines() {
            let mut fields = line.splitn(3, ':');
            let _hierarchy_id = fields.next();
            let controllers = fields.next();
            let relative_path = fields.next();

            let (Some(controllers), Some(relative_path)) = (controllers, relative_path) else {
                continue;
            };

            if controllers.is_empty() {
                v2_relative_path = Some(relative_path.to_string());
            } else if controllers
                .split(',')
                .any(|controller| controller == "memory")
            {
                v1_memory_relative_path = Some(relative_path.to_string());
            }
        }

        (v2_relative_path, v1_memory_relative_path)
    }

    /// A cgroup hierarchy that can hold memory limits.
    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    enum CgroupHierarchy {
        /// The unified cgroup v2 hierarchy.
        V2,
        /// The cgroup v1 hierarchy that carries the `memory` controller.
        V1Memory,
    }

    /// One mount of a cgroup hierarchy, from `/proc/self/mountinfo`.
    #[derive(Clone, Debug, Eq, PartialEq)]
    struct CgroupMount {
        hierarchy: CgroupHierarchy,
        /// The cgroup that the mount point shows, as a path in the hierarchy.
        root: String,
        /// Where the hierarchy's `root` cgroup is mounted.
        mount_point: PathBuf,
    }

    /// Every cgroup v2 mount and cgroup v1 `memory` mount in `mountinfo`.
    ///
    /// Each line is `id parent major:minor root mount_point options
    /// [optional...] - fstype source super_options` (`proc(5)`).
    fn parse_cgroup_mounts(mountinfo: &str) -> Vec<CgroupMount> {
        mountinfo
            .lines()
            .filter_map(|line| {
                let (mount, filesystem) = line.split_once(" - ")?;
                let mut mount = mount.split(' ');
                let root = mount.nth(3)?;
                let mount_point = mount.next()?;
                let mut filesystem = filesystem.split(' ');
                let fstype = filesystem.next()?;
                let super_options = filesystem.nth(1).unwrap_or_default();
                let hierarchy = match fstype {
                    "cgroup2" => CgroupHierarchy::V2,
                    "cgroup" if super_options.split(',').any(|option| option == "memory") => {
                        CgroupHierarchy::V1Memory
                    }
                    _ => return None,
                };
                Some(CgroupMount {
                    hierarchy,
                    root: unescape_mountinfo(root),
                    mount_point: PathBuf::from(unescape_mountinfo(mount_point)),
                })
            })
            .collect()
    }

    /// Decodes the octal escapes (`\040` for a space) that `mountinfo` uses in
    /// paths.
    fn unescape_mountinfo(field: &str) -> String {
        let bytes = field.as_bytes();
        let mut decoded = Vec::with_capacity(bytes.len());
        let mut index = 0;
        while index < bytes.len() {
            let escape = bytes
                .get(index + 1..index + 4)
                .filter(|_| bytes[index] == b'\\')
                .and_then(|digits| std::str::from_utf8(digits).ok())
                .and_then(|digits| u8::from_str_radix(digits, 8).ok());
            match escape {
                Some(byte) => {
                    decoded.push(byte);
                    index += 4;
                }
                None => {
                    decoded.push(bytes[index]);
                    index += 1;
                }
            }
        }
        String::from_utf8_lossy(&decoded).into_owned()
    }

    /// The directories to read for the process's cgroup `cgroup` in
    /// `hierarchy`, and whether a mount holds `cgroup`: in each mount whose
    /// root holds `cgroup`, every directory from the mount point down to the
    /// cgroup's own. Only a mount rooted at the hierarchy root shows every
    /// ancestor. Otherwise the cgroup is [`ProcessCgroup::MappedSubtree`].
    ///
    /// When no mount holds `cgroup`, as when the process runs in a private
    /// cgroup namespace or moved after the mount, the directories are the
    /// mount points. Reading a limit that may not apply can only lower the
    /// budget.
    fn cgroup_dirs(
        mounts: &[CgroupMount],
        hierarchy: CgroupHierarchy,
        cgroup: &str,
    ) -> (Vec<PathBuf>, ProcessCgroup) {
        let mounts = mounts.iter().filter(|mount| mount.hierarchy == hierarchy);
        let holding: Vec<(&CgroupMount, &str)> = mounts
            .clone()
            .filter_map(|mount| Some((mount, strip_cgroup_prefix(cgroup, &mount.root)?)))
            .collect();
        if !holding.is_empty() {
            let dirs = holding
                .iter()
                .flat_map(|(mount, below_root)| {
                    cgroup_ancestor_dirs(&mount.mount_point, below_root)
                })
                .collect();
            let shows_hierarchy_root = holding
                .iter()
                .any(|(mount, _)| mount.root.trim_end_matches('/').is_empty());
            let cgroup = if shows_hierarchy_root {
                ProcessCgroup::Mapped
            } else {
                ProcessCgroup::MappedSubtree
            };
            return (dirs, cgroup);
        }
        let mount_points: Vec<PathBuf> = mounts.map(|mount| mount.mount_point.clone()).collect();
        if mount_points.is_empty() {
            (mount_points, ProcessCgroup::Unmounted)
        } else {
            (mount_points, ProcessCgroup::Unmapped)
        }
    }

    /// The part of the cgroup path `cgroup` below `root`, or `None` when
    /// `root` is not `cgroup` or one of its ancestors.
    fn strip_cgroup_prefix<'a>(cgroup: &'a str, root: &str) -> Option<&'a str> {
        let root = root.trim_end_matches('/');
        let rest = cgroup.strip_prefix(root)?;
        (rest.is_empty() || rest.starts_with('/')).then_some(rest)
    }

    /// Returns every directory from `base` down to `base/<relative_path>`,
    /// inclusive, skipping unsafe `.` or `..` components.
    fn cgroup_ancestor_dirs(base: &Path, relative_path: &str) -> Vec<PathBuf> {
        let mut dirs = vec![base.to_path_buf()];
        let mut current = base.to_path_buf();
        for segment in relative_path.trim_matches('/').split('/') {
            if segment.is_empty() || segment == "." || segment == ".." {
                continue;
            }
            current.push(segment);
            dirs.push(current.clone());
        }
        dirs
    }

    /// The contents of `path`, or `None` when it doesn't exist.
    fn read_optional(path: &Path) -> Result<Option<String>, Report> {
        match fs::read_to_string(path) {
            Ok(contents) => Ok(Some(contents)),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(eyre!("failed to read {}: {error}", path.display())),
        }
    }

    fn parse_cgroup_limit_str(raw: &str, path: &Path) -> Result<Option<u64>, Report> {
        let trimmed = raw.trim();
        if trimmed.eq_ignore_ascii_case("max") {
            return Ok(None);
        }
        let parsed = trimmed.parse::<u64>().map_err(|error| {
            eyre!(
                "failed to parse cgroup memory limit from {}: {error}",
                path.display()
            )
        })?;
        Ok((parsed < CGROUP_UNLIMITED_SENTINEL).then_some(parsed))
    }

    fn parse_cgroup_limit_file(path: &Path) -> Result<Option<u64>, Report> {
        match read_optional(path)? {
            Some(raw) => parse_cgroup_limit_str(&raw, path),
            None => Ok(None),
        }
    }

    fn parse_cgroup_v1_hierarchical_limit(stat_path: &Path) -> Result<Option<u64>, Report> {
        let Some(raw) = read_optional(stat_path)? else {
            return Ok(None);
        };
        let limit = raw.lines().find_map(|line| {
            let token = line.strip_prefix("hierarchical_memory_limit")?.trim();
            (!token.is_empty()).then_some(token)
        });
        match limit {
            Some(token) => parse_cgroup_limit_str(token, stat_path),
            None => Ok(None),
        }
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use std::fs;

    use tempfile::TempDir;

    use super::linux::{detect_memory, proc_kib_field_bytes, ProbePaths};
    use super::*;

    const GIB: u64 = 1024 * 1024 * 1024;
    const V2: &str = "sys/fs/cgroup";
    const V1: &str = "sys/fs/cgroup/memory";
    /// A cgroup v1 `memory` hierarchy mounted away from `/sys/fs/cgroup`, at
    /// a path with a space, which `mountinfo` escapes as `\040`.
    const MOVED_V1: &str = "cg mem";
    /// A second cgroup v2 mount, which shows only a subtree.
    const SUBTREE_V2: &str = "subtree";

    /// `/proc/self/mountinfo` of a standard host. `{tmp}` is the fixture root.
    const STANDARD_MOUNTS: &str = "\
22 1 0:21 / /proc rw,nosuid shared:12 - proc proc rw
30 25 0:26 / {tmp}/sys/fs/cgroup rw,nosuid,nodev,noexec shared:4 - cgroup2 cgroup2 rw,nsdelegate
31 25 0:27 / {tmp}/sys/fs/cgroup/memory rw,nosuid shared:5 - cgroup cgroup rw,memory
32 25 0:28 / {tmp}/sys/fs/cgroup/cpu rw,nosuid shared:6 - cgroup cgroup rw,cpu,cpuacct
";

    struct SyntheticTree {
        dir: TempDir,
    }

    impl SyntheticTree {
        fn new(mem_total_gib: u64, self_cgroup: &str, mountinfo: &str) -> Self {
            let dir = TempDir::new().expect("tempdir");
            fs::create_dir_all(dir.path().join("proc/self")).unwrap();
            fs::create_dir_all(dir.path().join(V1)).unwrap();
            // Include a small MemAvailable to confirm the probe ignores it (`02 §2`).
            let meminfo = format!(
                "MemTotal:       {} kB\nMemFree:        1024 kB\nMemAvailable:   2048 kB\n",
                mem_total_gib * 1024 * 1024
            );
            fs::write(dir.path().join("proc/meminfo"), meminfo).unwrap();
            fs::write(dir.path().join("proc/self/cgroup"), self_cgroup).unwrap();
            let tmp = dir.path().to_str().expect("a UTF-8 tempdir");
            fs::write(
                dir.path().join("proc/self/mountinfo"),
                mountinfo.replace("{tmp}", tmp),
            )
            .unwrap();
            Self { dir }
        }

        /// Writes `value` to `file` in the cgroup `rel_dir` under the fixture
        /// directory `root` ([`V2`], [`V1`], [`MOVED_V1`] or [`SUBTREE_V2`]).
        fn write(&self, root: &str, rel_dir: &str, file: &str, value: &str) {
            let target_dir = self.dir.path().join(root).join(rel_dir.trim_matches('/'));
            fs::create_dir_all(&target_dir).unwrap();
            fs::write(target_dir.join(file), format!("{value}\n")).unwrap();
        }

        fn probe(&self) -> Result<HostMemory, Report> {
            let meminfo = self.dir.path().join("proc/meminfo");
            let self_cgroup = self.dir.path().join("proc/self/cgroup");
            let self_mountinfo = self.dir.path().join("proc/self/mountinfo");
            detect_memory(&ProbePaths {
                meminfo: &meminfo,
                self_cgroup: &self_cgroup,
                self_mountinfo: &self_mountinfo,
            })
        }
    }

    /// One cgroup file write: fixture directory, cgroup directory, file, value.
    type Write = (&'static str, &'static str, &'static str, &'static str);

    /// One probe case: name, `MemTotal` in GiB, `/proc/self/cgroup`,
    /// `/proc/self/mountinfo`, the expected [`ProcessCgroup`], and steps of
    /// writes, each followed by the probe's expected hard limit and budget in
    /// GiB.
    type Case = (
        &'static str,
        u64,
        &'static str,
        &'static str,
        ProcessCgroup,
        &'static [(&'static [Write], u64, u64)],
    );

    const V2_LEAF: &str = "/system.slice/zakura.slice/worker.scope";
    const V2_PARENT: &str = "/system.slice/zakura.slice";
    const V1_LEAF: &str = "/kubepods/burstable/pod123";
    /// The cgroup v1 unlimited sentinel, and `i64::MAX`.
    const SENTINEL: &str = "9223372036854771712";
    const I64_MAX: &str = "9223372036854775807";

    const CASES: [Case; 9] = [
        // Root unlimited, an intermediate ancestor sets a tight `memory.high`,
        // a deeper parent sets `memory.max`, the leaf is `max`. The hard
        // limit ignores `memory.high`. Then tightening the leaf's
        // `memory.max` wins.
        (
            "nested v2",
            64,
            "0::/system.slice/zakura.slice/worker.scope\n",
            STANDARD_MOUNTS,
            ProcessCgroup::Mapped,
            &[
                (
                    &[
                        (V2, "/", "memory.max", "max"),
                        (V2, "/system.slice", "memory.max", "32G"),
                        (V2, "/system.slice", "memory.high", "12G"),
                        (V2, V2_PARENT, "memory.max", "24G"),
                        (V2, V2_PARENT, "memory.high", "max"),
                        (V2, V2_LEAF, "memory.max", "max"),
                        (V2, V2_LEAF, "memory.high", "max"),
                    ],
                    24,
                    12,
                ),
                (&[(V2, V2_LEAF, "memory.max", "8G")], 8, 8),
            ],
        ),
        // Unlimited sentinels at the leaf and root, a tighter limit at an
        // intermediate ancestor. Then a finite `hierarchical_memory_limit`
        // tighter than the ancestor wins.
        (
            "nested v1",
            64,
            "4:memory:/kubepods/burstable/pod123\n",
            STANDARD_MOUNTS,
            ProcessCgroup::Mapped,
            &[
                (
                    &[
                        (V1, "/", "memory.limit_in_bytes", SENTINEL),
                        (V1, "/kubepods", "memory.limit_in_bytes", "20G"),
                        (V1, "/kubepods/burstable", "memory.limit_in_bytes", I64_MAX),
                        (V1, V1_LEAF, "memory.limit_in_bytes", SENTINEL),
                        (V1, V1_LEAF, "memory.stat", SENTINEL),
                    ],
                    20,
                    20,
                ),
                (&[(V1, V1_LEAF, "memory.stat", "14G")], 14, 14),
            ],
        ),
        // `MemTotal` is tighter than both hierarchies. Then tightening a v1
        // ancestor below `MemTotal` takes effect.
        (
            "hybrid v1 + v2",
            16,
            "0::/user.slice/app.scope\n2:cpu,memory:/containers/app\n",
            STANDARD_MOUNTS,
            ProcessCgroup::Mapped,
            &[
                (
                    &[
                        (V2, "/user.slice", "memory.max", "32G"),
                        (V1, "/containers/app", "memory.limit_in_bytes", "24G"),
                    ],
                    16,
                    16,
                ),
                (&[(V1, "/containers", "memory.limit_in_bytes", "10G")], 10, 10),
            ],
        ),
        // F-905: a container's view, where `/sys/fs/cgroup` mounts the
        // container's own cgroup, so the mount's root is not `/`. The
        // process's cgroup maps below the mount point, not at its full path.
        // F-1137: the mount hides `/machine.slice` and `/`, so the probe
        // reports the cgroup as a subtree.
        (
            "v2 subtree mount",
            64,
            "0::/machine.slice/c1.scope/payload/app.service\n",
            "30 25 0:26 /machine.slice/c1.scope {tmp}/sys/fs/cgroup rw shared:4 - cgroup2 cgroup2 rw\n",
            ProcessCgroup::MappedSubtree,
            &[
                (
                    &[
                        (V2, "/", "memory.max", "16G"),
                        (V2, "/payload/app.service", "memory.max", "4G"),
                    ],
                    4,
                    4,
                ),
                (&[(V2, "/payload", "memory.high", "3G")], 4, 3),
            ],
        ),
        // F-1137: a second mount rooted at `/` shows every ancestor of a
        // cgroup that a subtree mount also shows, so the probe reads
        // `/system.slice` and reports the cgroup mapped.
        (
            "v2 subtree mount beside a root mount",
            64,
            "0::/system.slice/foo/app\n",
            "\
30 25 0:26 / {tmp}/sys/fs/cgroup rw shared:4 - cgroup2 cgroup2 rw
41 25 0:26 /system.slice/foo {tmp}/subtree rw shared:8 - cgroup2 cgroup2 rw
",
            ProcessCgroup::Mapped,
            &[(
                &[
                    (V2, "/system.slice", "memory.max", "6G"),
                    (SUBTREE_V2, "/app", "memory.max", "8G"),
                ],
                6,
                6,
            )],
        ),
        // F-1137: a container on cgroup v1 sees its own `memory` subtree.
        // The leaf's `hierarchical_memory_limit` covers the hidden
        // ancestors, so the probe reports the cgroup mapped.
        (
            "v1 subtree mount",
            64,
            "4:memory:/docker/c1\n",
            "31 25 0:27 /docker/c1 {tmp}/sys/fs/cgroup/memory rw shared:5 - cgroup cgroup rw,memory\n",
            ProcessCgroup::Mapped,
            &[(
                &[
                    (V1, "/", "memory.limit_in_bytes", SENTINEL),
                    (V1, "/", "memory.stat", "6G"),
                ],
                6,
                6,
            )],
        ),
        // F-905: the v1 `memory` controller mounted away from
        // `/sys/fs/cgroup/memory`, beside `cpu`. A limit at the usual path
        // belongs to no mount, so it doesn't apply.
        (
            "v1 memory mounted elsewhere",
            64,
            "5:cpu,memory:/kubepods/pod9\n",
            "40 25 0:30 / {tmp}/cg\\040mem rw shared:7 - cgroup cgroup rw,cpu,memory\n",
            ProcessCgroup::Mapped,
            &[
                (
                    &[
                        (V1, "/kubepods/pod9", "memory.limit_in_bytes", "2G"),
                        (MOVED_V1, "/kubepods/pod9", "memory.limit_in_bytes", "6G"),
                    ],
                    6,
                    6,
                ),
                (
                    &[(MOVED_V1, "/kubepods", "memory.limit_in_bytes", "5G")],
                    5,
                    5,
                ),
            ],
        ),
        // A mount whose root doesn't hold the process's cgroup gives only its
        // mount point, and the probe reports the cgroup unmapped.
        (
            "unmapped cgroup",
            64,
            "0::/elsewhere/app\n",
            "30 25 0:26 /ns-root {tmp}/sys/fs/cgroup rw shared:4 - cgroup2 cgroup2 rw\n",
            ProcessCgroup::Unmapped,
            &[(
                &[
                    (V2, "/", "memory.max", "10G"),
                    (V2, "/elsewhere/app", "memory.max", "1G"),
                ],
                10,
                10,
            )],
        ),
        // A private cgroup namespace that kept the host's mount: the process
        // sees its cgroup as `/`, and the mount's root lies above the
        // namespace. The root cgroup has no `memory.max`, so the probe falls
        // back to `MemTotal` and reports the cgroup unmapped.
        (
            "private namespace, host mount",
            64,
            "0::/\n",
            "30 25 0:26 /../.. {tmp}/sys/fs/cgroup rw shared:4 - cgroup2 cgroup2 rw\n",
            ProcessCgroup::Unmapped,
            &[(&[], 64, 64)],
        ),
    ];

    /// mem-8: the probe's hard limit is the minimum of `MemTotal` and every
    /// finite hard limit across every cgroup v2 and v1 ancestor that the
    /// mounts in `mountinfo` show, and its budget also counts `memory.high`.
    /// It ignores `"max"`, the v1 unlimited sentinels and `MemAvailable`.
    #[test]
    fn mem8_probe_takes_the_minimum_across_memtotal_and_cgroup_ancestors() {
        for (name, mem_total_gib, self_cgroup, mountinfo, cgroup, steps) in CASES {
            let tree = SyntheticTree::new(mem_total_gib, self_cgroup, mountinfo);
            for &(writes, hard_gib, budget_gib) in steps {
                for &(root, rel_dir, file, value) in writes {
                    // `N G` is N GiB. `memory.stat` holds the limit among
                    // other fields.
                    let value = match value.strip_suffix('G') {
                        Some(gib) => (gib.parse::<u64>().unwrap() * GIB).to_string(),
                        None => value.to_owned(),
                    };
                    let value = if file == "memory.stat" {
                        format!("cache 4096\nhierarchical_memory_limit {value}\nrss 8192")
                    } else {
                        value
                    };
                    tree.write(root, rel_dir, file, &value);
                }
                let host = tree.probe().unwrap();
                assert_eq!(host.hard_bytes, hard_gib * GIB, "{name}: hard limit");
                assert_eq!(host.budget_bytes(), budget_gib * GIB, "{name}: budget");
                assert_eq!(host.cgroup, cgroup, "{name}: cgroup");
            }
        }
    }

    /// A process in a cgroup that no mount shows keeps `MemTotal`, and the
    /// probe reports the cgroup unmounted.
    #[test]
    fn an_unmounted_cgroup_keeps_memtotal() {
        let tree = SyntheticTree::new(
            48,
            "0::/system.slice/zakura.service\n",
            "22 1 0:21 / /proc rw - proc proc rw\n",
        );
        tree.write(
            V2,
            "/system.slice/zakura.service",
            "memory.max",
            "1073741824",
        );
        let host = tree.probe().unwrap();
        assert_eq!(host.hard_bytes, 48 * GIB);
        assert_eq!(host.cgroup, ProcessCgroup::Unmounted);
    }

    /// Unreadable `/proc/meminfo` fails and names the file. The error has no
    /// `[memory] budget` hint: the preflight never reads that setting.
    #[test]
    fn unreadable_meminfo_fails_and_names_the_file() {
        let dir = TempDir::new().expect("tempdir");
        let missing = dir.path().join("no-meminfo");
        let self_cgroup = dir.path().join("no-cgroup");
        let self_mountinfo = dir.path().join("no-mountinfo");
        let err = detect_memory(&ProbePaths {
            meminfo: &missing,
            self_cgroup: &self_cgroup,
            self_mountinfo: &self_mountinfo,
        })
        .unwrap_err()
        .to_string();
        assert!(err.contains("no-meminfo"), "unexpected error: {err}");
        assert!(!err.contains("[memory] budget"), "unexpected hint: {err}");
    }

    #[test]
    fn parses_proc_status_vm_rss() {
        let sample = "Name:\tzakurad\nVmSize:\t  123456 kB\nVmRSS:\t  524288 kB\nThreads:\t8\n";
        assert_eq!(proc_kib_field_bytes(sample, "VmRSS:"), Some(524_288 * 1024));
        assert_eq!(proc_kib_field_bytes("Name:\tzakurad\n", "VmRSS:"), None);
    }
}
