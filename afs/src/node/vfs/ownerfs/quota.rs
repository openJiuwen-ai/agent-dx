//! OwnerFS workspace 磁盘硬配额内核封装（ext4 project quota）。
//!
//! 所有内核交互直接走 `ioctl(2)` / `quotactl(2)`（libc），不 shell 外部
//! 命令。运行语义：
//!
//! * 配额是硬限制：超过 limit 的写入先发生短写（write 返回部分字节），
//!   再写入返回 `EDQUOT`。持有 `CAP_SYS_RESOURCE` 的进程（root 默认
//!   持有）被内核 `ignore_hardlimit` 直接放行超限写入。
//! * 目录必须携带 `FS_XFLAG_PROJINHERIT`，子文件/子目录才继承 projid。
//! * 卷必须以 `prjquota` 挂载且 mkfs 启用 project 特性。两者缺一的表现不同：
//!   缺特性时 ioctl 直接 `ENOTSUP`；特性在但未挂 `prjquota` 时打标、设限额、
//!   读回全部成功而内核不执行限制，只能靠挂载选项识别（见
//!   `block_device_entry`）。这类环境错误统一映射为
//!   `IO_QUOTA_NOT_SUPPORTED`，其余 errno 映射为 `IO_QUOTA_UPDATE_FAILED`。
//! * quotactl(2) 的 special 参数必须是块设备路径（真机实证：传挂载点
//!   等普通路径返回 `ENOTBLK`），因此统一先从 /proc/self/mountinfo
//!   解析挂载源设备与挂载选项。
//! * `if_dqblk` 限额字段以 1 KiB 块计（uapi `QIF_DQBLKSIZE`），须取整
//!   转换；`Q_SETQUOTA` 只应用 `dqb_valid`（`QIF_BLIMITS`）标记的字段。
//!
//! projid 分配：`projid = PROJECT_ID_BASE + root_epoch - 1`。root_epoch
//! 由 Meta 全局单调发放并持久化，因此每个 workspace 代际天然获得
//! `[100000, 2^31)` 内唯一且单调的 projid；Meta 是 workspace →
//! {projid, limit} 的 source of truth。projid 永不复用，本模块只提供
//! `zero_limit` / `strip_project` 原语。

use afs_error::{Error, Result};
use std::ffi::CString;
use std::fs::File;
use std::io;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::OpenOptionsExt;
use std::os::unix::io::AsRawFd;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock};

/// 项目 ID 起始值（含）。低于该区间的 projid 留给文件系统内部使用。
pub(crate) const PROJECT_ID_BASE: u32 = 100_000;
/// 项目 ID 上界（不含）：`2^31`。
const PROJECT_ID_CEILING: u64 = 1 << 31;

/// 单个 project quota 记录的账面状态。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct QuotaState {
    pub limit_bytes: u64,
    pub used_bytes: u64,
}

/// `struct fsxattr`（uapi/linux/fs.h），布局不得改动。
#[repr(C)]
struct Fsxattr {
    xflags: u32,
    extsize: u32,
    nextents: u32,
    projid: u32,
    cowextsize: u32,
    pad: [u8; 8],
}

impl Fsxattr {
    fn zeroed() -> Self {
        Self {
            xflags: 0,
            extsize: 0,
            nextents: 0,
            projid: 0,
            cowextsize: 0,
            pad: [0; 8],
        }
    }
}

/// `struct if_dqblk`（uapi/linux/quota.h）。字段对齐由内核自然对齐为 72
/// 字节，与 `#[repr(C)]` 布局一致。
#[repr(C)]
struct IfDqblk {
    bhardlimit: u64,
    bsoftlimit: u64,
    curspace: u64,
    ihardlimit: u64,
    isoftlimit: u64,
    curinodes: u64,
    btime: u64,
    itime: u64,
    valid: u32,
    pad: u32,
}

impl IfDqblk {
    fn zeroed() -> Self {
        Self {
            bhardlimit: 0,
            bsoftlimit: 0,
            curspace: 0,
            ihardlimit: 0,
            isoftlimit: 0,
            curinodes: 0,
            btime: 0,
            itime: 0,
            valid: 0,
            pad: 0,
        }
    }
}

/// `_IOR('X', 31, struct fsxattr)`，`struct fsxattr` 为 28 字节。
const FS_IOC_FSGETXATTR: libc::c_ulong = 0x801C_581F;
/// `_IOW('X', 32, struct fsxattr)`。
const FS_IOC_FSSETXATTR: libc::c_ulong = 0x401C_5820;
/// `FS_XFLAG_PROJINHERIT`。
const FS_XFLAG_PROJINHERIT: u32 = 0x0000_0200;

/// uapi `QIF_DQBLKSIZE`：`if_dqblk` 限额字段的单位是 1 KiB 块（内核
/// `qbtos`/`stoqb` 按 10 位换算），`dqb_curspace` 本身是字节。
const QIF_DQBLKSIZE: u64 = 1024;
/// uapi `QIF_BLIMITS`：`dqb_valid` 中标记 bhard/bsoftlimit 生效的位。
/// `Q_SETQUOTA` 只应用该掩码标记的字段（真机实证：valid=0 时 rc=0 但
/// 限额不生效）。
const QIF_BLIMITS: u32 = 1;

/// 限额字节 → 内核 1 KiB 块账面，向上取整（防 0：限额 <1024 字节时
/// 取整为 0 块会被内核当作"无限"）。
fn limit_to_blocks(limit_bytes: u64) -> u64 {
    (limit_bytes >> 10) + u64::from(limit_bytes & (QIF_DQBLKSIZE - 1) != 0)
}

/// 块账面 → 有效限额字节。取整后的有效限额可比请求多出不足 1 KiB。
fn blocks_to_limit_bytes(blocks: u64) -> Result<u64> {
    blocks.checked_mul(QIF_DQBLKSIZE).ok_or_else(|| {
        Error::coded(
            afs_error::IO_QUOTA_UPDATE_FAILED,
            "kernel quota block count overflows the byte range",
        )
    })
}

/// PRJQUOTA 命名空间编号（uapi linux/quota.h）。
const PRJQUOTA: libc::c_int = 2;
/// `QCMD(cmd, type) = (cmd << 8) | type`（uapi linux/quota.h）。
const fn qcmd(cmd: libc::c_int, quota_type: libc::c_int) -> libc::c_int {
    (cmd << 8) | (quota_type & 0xFF)
}

/// 由 Meta 发放的 root epoch 派生该 workspace 代际的 projid。
///
/// epoch 从 1 开始全局单调递增，因此 projid 落在
/// `[PROJECT_ID_BASE, 2^31)` 内且永不复用。epoch 为 0 或派生值超出
/// 上界属于 Meta 数据错误，必须失败关闭。
pub(crate) fn projid_from_epoch(epoch: u64) -> Result<u32> {
    if epoch == 0 {
        return Err(Error::coded(
            afs_error::IO_QUOTA_UPDATE_FAILED,
            "workspace root epoch 0 cannot derive a project id",
        ));
    }
    // checked：epoch 来自持久化数据，超界属于 Meta 数据损坏而非 panic。
    let projid = (PROJECT_ID_BASE as u64 - 1)
        .checked_add(epoch)
        .ok_or_else(|| {
            Error::coded(
                afs_error::IO_QUOTA_UPDATE_FAILED,
                "workspace root epoch exhausts the project id range",
            )
        })?;
    if projid >= PROJECT_ID_CEILING {
        return Err(Error::coded(
            afs_error::IO_QUOTA_UPDATE_FAILED,
            "workspace root epoch exhausts the project id range",
        ));
    }
    Ok(projid as u32)
}

fn quota_error(operation: &str, errno: i32) -> Error {
    let message = format!(
        "{operation} failed: {}",
        io::Error::from_raw_os_error(errno)
    );
    // `ENODEV`/`ENOTBLK`：卷没有激活 quota 子系统，或 special 参数不是块设备。
    // 两者都无法由本进程修复，与"缺 prjquota 挂载"是同一类环境信号；缺了它们
    // 会被归成 500，让运维以为代码有 bug，且删除路径的 `NOT_SUPPORTED` 降级
    // （`release_workspace_quota`）也不会生效。
    if matches!(
        errno,
        libc::ENOTSUP | libc::ENOTTY | libc::ESRCH | libc::ENODEV | libc::ENOTBLK
    ) {
        // 卷缺少 project quota 特性或未以 prjquota 挂载。
        Error::coded(afs_error::IO_QUOTA_NOT_SUPPORTED, message)
    } else if errno == libc::EDQUOT {
        Error::coded(afs_error::IO_QUOTA_EXCEEDED, message)
    } else {
        Error::coded(afs_error::IO_QUOTA_UPDATE_FAILED, message)
    }
}

fn ioctl_errno(operation: &str) -> Error {
    let errno = io::Error::last_os_error()
        .raw_os_error()
        .unwrap_or(libc::EIO);
    quota_error(operation, errno)
}

/// 打开待打标的 inode。`O_NONBLOCK` 防止路径在 `file_type()` 与 `open()`
/// 之间被替换成 FIFO 时永久阻塞；`O_NOFOLLOW` 防止符号链接竞态把打标带到
/// 树外。目录与普通文件都接受这两个标志。
fn open_dir_handle(path: &Path, operation: &str) -> Result<File> {
    File::options()
        .read(true)
        .custom_flags(libc::O_CLOEXEC | libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
        .map_err(|error| Error::coded(afs_error::IO_OTHER, format!("{operation} failed: {error}")))
}

fn fsgetxattr_handle(handle: &File) -> Result<Fsxattr> {
    let mut fsx = Fsxattr::zeroed();
    // SAFETY: `fsx` 是本函数栈上的 `Fsxattr`（repr(C)、28 字节），按
    // ioctl 约定传入可变指针；`handle` 带 O_CLOEXEC 不跨 exec 泄漏。
    let rc = unsafe {
        libc::ioctl(
            handle.as_raw_fd(),
            FS_IOC_FSGETXATTR,
            &mut fsx as *mut Fsxattr as *mut libc::c_void,
        )
    };
    if rc != 0 {
        return Err(ioctl_errno("FS_IOC_FSGETXATTR"));
    }
    Ok(fsx)
}

fn fssetxattr_handle(handle: &File, fsx: &mut Fsxattr) -> Result<()> {
    // SAFETY: `fsx` 由调用方提供且已按内核 ABI 布局填充；ioctl 期间借用
    // 不逃逸，`handle` 带 O_CLOEXEC。
    let rc = unsafe {
        libc::ioctl(
            handle.as_raw_fd(),
            FS_IOC_FSSETXATTR,
            fsx as *mut Fsxattr as *mut libc::c_void,
        )
    };
    if rc != 0 {
        return Err(ioctl_errno("FS_IOC_FSSETXATTR"));
    }
    Ok(())
}

fn fsgetxattr(dir: &Path) -> Result<Fsxattr> {
    let handle = open_dir_handle(dir, "FS_IOC_FSGETXATTR")?;
    fsgetxattr_handle(&handle)
}

fn fssetxattr(dir: &Path, fsx: &mut Fsxattr) -> Result<()> {
    let handle = open_dir_handle(dir, "FS_IOC_FSSETXATTR")?;
    fssetxattr_handle(&handle, fsx)
}

fn quotactl_path(path: &Path) -> Result<CString> {
    CString::new(path.as_os_str().as_bytes()).map_err(|_| {
        Error::coded(
            afs_error::IO_INVALID,
            "quota path contains an interior NUL byte",
        )
    })
}

/// 还原 mountinfo 字段的八进制转义：`\040` 空格、`\011` 制表、`\012`
/// 换行、`\134` 反斜杠。
fn decode_mountinfo_escape(field: &str) -> String {
    let bytes = field.as_bytes();
    let mut decoded = String::with_capacity(field.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'\\' && bytes.len() - index >= 4 {
            match &bytes[index..index + 4] {
                b"\\040" => {
                    decoded.push(' ');
                    index += 4;
                    continue;
                }
                b"\\011" => {
                    decoded.push('\t');
                    index += 4;
                    continue;
                }
                b"\\012" => {
                    decoded.push('\n');
                    index += 4;
                    continue;
                }
                b"\\134" => {
                    decoded.push('\\');
                    index += 4;
                    continue;
                }
                _ => {}
            }
        }
        // 非转义序列按字符原样复制，避免截断多字节字符。`index` 只按
        // 整字符长度或 ASCII 转义序列推进，必然落在字符边界上；用
        // `get` 防御性取字符，边界异常时按替换字符收尾而不是 panic。
        let ch = field
            .get(index..)
            .and_then(|rest| rest.chars().next())
            .unwrap_or('\u{FFFD}');
        decoded.push(ch);
        index += ch.len_utf8();
    }
    decoded
}

/// 解析 mountinfo 中的挂载点、源设备与挂载选项，供 [`MountTable`] 缓存。
///
/// mountinfo 行格式：`id parent maj:min root mountpoint opts [可选字段]
/// - fstype source super_opts`，`-` 之后固定三段。挂载选项取 `opts` 与
/// `super_opts` 的并集：`prjquota` 出现在 superblock 选项里（`fields[sep+3]`），
/// 而 `rw`/`relatime` 之类在 `opts`（`fields[5]`）里，只看一处会漏。行格式
/// 不完整的条目直接跳过；覆盖性与 `/dev` 校验由调用方按需做。
fn parse_mountinfo(mountinfo: &str) -> Vec<MountEntry> {
    let mut entries = Vec::new();
    for line in mountinfo.lines() {
        let fields: Vec<&str> = line.split(' ').collect();
        // sep 为 `-` 分隔符位置；sep >= 5 保证 mountpoint 字段存在。
        let Some(sep) = fields.iter().position(|field| *field == "-") else {
            continue;
        };
        if sep < 5 || fields.len() < sep + 3 {
            continue;
        }
        let mut options: Vec<String> = vec![fields[5].to_string()];
        if let Some(super_options) = fields.get(sep + 3) {
            options.push((*super_options).to_string());
        }
        entries.push(MountEntry {
            mount_point: PathBuf::from(decode_mountinfo_escape(fields[4])),
            device: PathBuf::from(decode_mountinfo_escape(fields[sep + 2])),
            options,
        });
    }
    entries
}

/// 一条挂载记录：挂载点、源设备、以及 `opts` 与 `super_opts` 的原文。
///
/// 选项保留原文而不是解析成标志位：这里只需要回答"这个挂载有没有启用
/// 某个特性"，按子串匹配即可，且新增选项（别名、透传参数）不会让解析器
/// 出错。逗号分隔的匹配由 [`has_option`] 负责，避免 `noprjquota` 被
/// 误判成 `prjquota`。
struct MountEntry {
    mount_point: PathBuf,
    device: PathBuf,
    options: Vec<String>,
}

impl MountEntry {
    /// 该挂载是否显式声明了 `option`（逗号分隔的完整字段匹配）。
    ///
    /// 必须整字段比较：ext4 的 `noprjquota` 含 `prjquota` 子串，子串匹配
    /// 会把关掉配额的挂载判成已启用——这正是本检查要拦的情况。
    fn has_option(&self, option: &str) -> bool {
        self.options
            .iter()
            .flat_map(|group| group.split(','))
            .any(|field| field == option)
    }
}

/// 已解析的挂载表：按挂载点深度无关地全部保留。
///
/// 挂载布局在进程生命周期内不变化（卷改挂需要重启 afs-node），因此解析一次
/// 即可复用；`list` 与启动 reconcile 会按 workspace 逐个查块设备，逐个重读
/// 并逐行解析 `/proc/self/mountinfo` 是纯浪费。
struct MountTable {
    entries: Vec<MountEntry>,
}

impl MountTable {
    /// 覆盖 `path` 的最深挂载。`None` 表示没有任何挂载覆盖该路径。
    fn covering(&self, path: &Path) -> Option<&MountEntry> {
        let mut best: Option<(usize, &MountEntry)> = None;
        for entry in &self.entries {
            if !path.starts_with(&entry.mount_point) {
                continue;
            }
            let depth = entry.mount_point.components().count();
            if best
                .as_ref()
                .is_none_or(|(best_depth, _)| depth > *best_depth)
            {
                best = Some((depth, entry));
            }
        }
        best.map(|(_, entry)| entry)
    }
}

fn read_mount_table() -> Result<MountTable> {
    let mountinfo = std::fs::read_to_string("/proc/self/mountinfo").map_err(|error| {
        Error::coded(
            afs_error::IO_QUOTA_NOT_SUPPORTED,
            format!("cannot read /proc/self/mountinfo: {error}"),
        )
    })?;
    Ok(MountTable {
        entries: parse_mountinfo(&mountinfo),
    })
}

/// 把一次挂载表查询结果转成可用作 quotactl `special` 的块设备路径。
///
/// 校验与查询解耦，缓存命中路径与首次加载路径共用同一判定：
///
/// - 覆盖 `path` 的挂载必须存在、挂载点绝对、源设备在 `/dev` 下。tmpfs、
///   proc、overlay 等伪文件系统的挂载源不是块设备，传给 quotactl 只会得到
///   ENOTBLK/ENODEV 并被错分类成 500。
/// - 该挂载必须显式带 `prjquota`。这条是**唯一能挡住"卷有 project 特性但
///   没启用 project quota"的检查**（真机实证）：此时 `FS_IOC_FSSETXATTR`
///   打标成功、`Q_SETQUOTA` 返回 0、`Q_GETQUOTA` 也能读回请求的限额，
///   门禁的"set + 读回自证"全通过，而内核根本不记账——写入完全不受限。
///   在没有 prjquota 的挂载上，任何自证都只能证明"值被存下来了"，不能证明
///   "值被执行了"，所以判据必须回到挂载选项本身。
///
/// 两者都归 `NOT_SUPPORTED`（503）：都是重建挂载才能消除的环境前提，不是
/// 本进程可修复的状态，重试也没有意义。
fn block_device_entry(path: &Path, covering: Option<&MountEntry>) -> Result<PathBuf> {
    let entry = covering.ok_or_else(|| {
        Error::coded(
            afs_error::IO_QUOTA_NOT_SUPPORTED,
            format!("no mount covers {path:?}; cannot resolve a quota block device"),
        )
    })?;
    if !entry.mount_point.is_absolute() || !entry.device.starts_with("/dev/") {
        return Err(Error::coded(
            afs_error::IO_QUOTA_NOT_SUPPORTED,
            format!(
                "filesystem backing {path:?} is not on a block device \
                 ({:?}); project quota requires an ext4 volume",
                entry.device,
            ),
        ));
    }
    if !entry.has_option(MOUNT_OPTION_PROJECT_QUOTA) {
        return Err(Error::coded(
            afs_error::IO_QUOTA_NOT_SUPPORTED,
            format!(
                "filesystem backing {path:?} ({:?}) is not mounted with {MOUNT_OPTION_PROJECT_QUOTA}; \
                 project quota limits are stored but not enforced without it",
                entry.device,
            ),
        ));
    }
    Ok(entry.device.clone())
}

/// project quota 的挂载选项名。ext4 只接受这一种拼写（真机实证：`project`
/// 与 `prjquota` 之外的写法 mount(2) 直接 EINVAL），因此不维护别名表。
const MOUNT_OPTION_PROJECT_QUOTA: &str = "prjquota";

/// `path` 所在文件系统的块设备路径（/proc/self/mountinfo 的挂载源）。
///
/// 挂载表解析一次后缓存；查询未命中（进程启动后有新挂载）时重载一次再试，
/// 仍不命中才失败关闭。缓存使得同一卷上的 N 个 workspace 只解析一次。
fn block_device_of(path: &Path) -> Result<PathBuf> {
    static TABLE: OnceLock<Mutex<MountTable>> = OnceLock::new();
    let table = TABLE.get_or_init(|| {
        Mutex::new(MountTable {
            entries: Vec::new(),
        })
    });
    if let Ok(mut table) = table.lock() {
        // 命中缓存：直接用缓存里的结论（含块设备与 prjquota 校验）。校验
        // 不通过时**不重载**——同一份挂载表重读一遍只会得到同样的答案，而
        // 热路径上每次 quotactl 都重读会把一次文件解析摊到每次配额操作上。
        if !table.entries.is_empty()
            && let Some(entry) = table.covering(path)
        {
            return block_device_entry(path, Some(entry));
        }
        // 空表（尚未加载）或未命中（进程启动后才挂上的）：解析一次再判。
        *table = read_mount_table()?;
        return block_device_entry(path, table.covering(path));
    }
    // 锁中毒（其他线程 panic 过）时不缓存，直接走一次解析，保证功能可用。
    let table = read_mount_table()?;
    block_device_entry(path, table.covering(path))
}

/// 生命周期路径（create / adopt / 调额 / 门禁重放）的卷能力检查：
/// **每次重读挂载表**，不复用 `block_device_of` 的热路径缓存。
///
/// 缓存命中只看“覆盖路径的最深挂载”，卷在运行期被重挂成不带 `prjquota`
/// 后缓存里仍是旧结论；而这一步的全部意义是赶在任何目录打标之前发现
/// 能力缺失——缓存会把它变成“先打标、再在 set_limit 处失败”，被改坏的
/// 目录树无法回滚。create/adopt 不是热路径，一次 /proc 读取可以接受。
pub(crate) fn require_capability(path: &Path) -> Result<()> {
    let table = read_mount_table()?;
    block_device_entry(path, table.covering(path)).map(|_| ())
}

/// 对 `path` 所在文件系统执行 quotactl(2)。special 参数必须是该文件
/// 系统的块设备路径（真机实证：传挂载点等普通路径返回 ENOTBLK），因此
/// 先从 /proc/self/mountinfo 解析覆盖 `path` 的最深挂载的源设备。
fn quotactl(cmd: libc::c_int, path: &Path, id: libc::c_int, data: *mut libc::c_char) -> Result<()> {
    let special = quotactl_path(&block_device_of(path)?)?;
    // SAFETY: `special` 是不含 NUL 的 CString 指针；`data` 指向调用方
    // 按 `if_dqblk`/`if_nextdqblk` ABI 提供的可写缓冲，调用期间保持有效。
    let rc = unsafe { libc::quotactl(cmd, special.as_ptr(), id, data) };
    if rc != 0 {
        return Err(ioctl_errno("quotactl"));
    }
    Ok(())
}

/// 给目录打上 `projid` 并设置 `FS_XFLAG_PROJINHERIT`，使新建子项继承
/// 该 projid。幂等：已是目标状态时直接成功。
pub(crate) fn apply_project(dir: &Path, projid: u32) -> Result<()> {
    let mut fsx = fsgetxattr(dir)?;
    if fsx.projid == projid && (fsx.xflags & FS_XFLAG_PROJINHERIT) != 0 {
        return Ok(());
    }
    fsx.projid = projid;
    fsx.xflags |= FS_XFLAG_PROJINHERIT;
    fssetxattr(dir, &mut fsx)
}

/// 给普通文件设置 `projid`（不带 `PROJINHERIT`：该标志仅对目录合法，
/// 内核对非目录置位返回 `EOPNOTSUPP`，真机实证）。幂等。
///
/// 只对**普通文件**生效：FIFO/socket/设备/symlink 直接跳过。除了语义上
/// project quota 只统计可写数据外，这也是安全要求——`open(FIFO, O_RDONLY)`
/// 会阻塞到有写者，socket 会返回 ENXIO；如果调用点只按 `file_type()` 过滤，
/// 路径在 check 与 open 之间被替换时仍可能阻塞/失败。
pub(crate) fn apply_project_id(file: &Path, projid: u32) -> Result<()> {
    let metadata = std::fs::symlink_metadata(file).map_err(|error| {
        Error::coded(
            afs_error::IO_OTHER,
            format!("FS_IOC_FSGETXATTR stat failed: {error}"),
        )
    })?;
    if !metadata.is_file() {
        return Ok(());
    }
    let handle = match open_dir_handle(file, "FS_IOC_FSGETXATTR") {
        Ok(handle) => handle,
        Err(error) => {
            // open 与 stat 之间的竞态：路径被替换成 socket 时 open 返回
            // ENXIO。重新 stat，非普通文件按跳过处理。
            if std::fs::symlink_metadata(file).is_ok_and(|metadata| !metadata.is_file()) {
                return Ok(());
            }
            return Err(error);
        }
    };
    if !handle.metadata().is_ok_and(|metadata| metadata.is_file()) {
        return Ok(());
    }
    let mut fsx = fsgetxattr_handle(&handle)?;
    if fsx.projid == projid {
        return Ok(());
    }
    fsx.projid = projid;
    fssetxattr_handle(&handle, &mut fsx)
}

/// 判断整棵树是否已全部归属 `projid`（`apply_project_tree` 的快速路径）。
///
/// 返回 `true` 表示：根目录已带正确 projid + `PROJINHERIT`，且递归扫描到的
/// 每个目录/普通文件都持有同一 projid。用于重复准备（重试 / 保留目录）：
/// 一次中断的 Create 重试时目录可能已打标完毕，整树重扫在 workspace 锁内
/// 对大目录是纯浪费。
///
/// 只读、不改账目；扫描中遇到不支持的条目（socket/FIFO/设备）与 symlink
/// 按"已打标"放过，与 `apply_project_tree` 的跳过集合一致。任何一次读取
/// 失败都返回 `false`（保守地退回完整门禁），不把错误当成"已完成"。
pub(crate) fn project_tree_matches(root: &Path, projid: u32) -> bool {
    let Ok(fsx) = fsgetxattr(root) else {
        return false;
    };
    if fsx.projid != projid || fsx.xflags & FS_XFLAG_PROJINHERIT == 0 {
        return false;
    }
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&dir) else {
            return false;
        };
        for entry in entries {
            let Ok(entry) = entry else {
                return false;
            };
            let Ok(file_type) = entry.file_type() else {
                return false;
            };
            if file_type.is_symlink() {
                continue;
            }
            if !file_type.is_dir() && !file_type.is_file() {
                // socket/FIFO/设备：`apply_project_tree` 同样跳过。
                continue;
            }
            let path = entry.path();
            let Ok(item) = fsgetxattr(&path) else {
                return false;
            };
            if item.projid != projid {
                return false;
            }
            if file_type.is_dir() {
                stack.push(path);
            }
        }
    }
    true
}

/// 递归把 `root` 及其全部存量条目（目录、普通文件；跳过符号链接与
/// socket/FIFO/设备等特殊文件——符号链接没有自己的数据块，特殊文件部分
/// 文件系统不接受 project id）迁移到 `projid`。
///
/// 存量纳管（5.2）路径：先根目录（此后新建条目自动继承），再深度优先
/// 递归打标存量条目。目录打 projid + `PROJINHERIT`；普通文件只设
/// projid（继承位对文件非法）。文件系统自身在打标时经 `dquot_transfer`
/// 把用量迁入新 projid 账户（穿刺实证，无需 du 预扫）。返回打标条目数
/// （含根）。
pub(crate) fn apply_project_tree(root: &Path, projid: u32) -> Result<u64> {
    apply_project(root, projid)?;
    let mut applied = 1u64;
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let entries = std::fs::read_dir(&dir).map_err(|error| {
            Error::coded(
                afs_error::IO_QUOTA_UPDATE_FAILED,
                format!("adopt scan of {dir:?} failed: {error}"),
            )
        })?;
        for entry in entries {
            let entry = entry.map_err(|error| {
                Error::coded(
                    afs_error::IO_QUOTA_UPDATE_FAILED,
                    format!("adopt scan of {dir:?} failed: {error}"),
                )
            })?;
            let file_type = entry.file_type().map_err(|error| {
                Error::coded(
                    afs_error::IO_QUOTA_UPDATE_FAILED,
                    format!("adopt scan of {dir:?} failed: {error}"),
                )
            })?;
            // 符号链接不持有自己的数据块，跳过；指向的目标（若在树内）
            // 会作为真实条目被单独打标。
            if file_type.is_symlink() {
                continue;
            }
            let path = entry.path();
            if file_type.is_dir() {
                stack.push(path.clone());
                apply_project(&path, projid)?;
                applied += 1;
            } else if file_type.is_file() {
                apply_project_id(&path, projid)?;
                applied += 1;
            }
            // 特殊文件（socket/FIFO/设备）没有可配额的数据块，且部分文件
            // 系统不接受在其上设置 project id；跳过它们，避免整树纳管因
            // 一个 socket 失败，也避免把非普通文件算进“已打标”统计。
        }
    }
    Ok(applied)
}

/// 撤销 `apply_project` 的效果（projid 归零、清除 PROJINHERIT）。幂等。
pub(crate) fn strip_project(dir: &Path) -> Result<()> {
    let mut fsx = fsgetxattr(dir)?;
    if fsx.projid == 0 && (fsx.xflags & FS_XFLAG_PROJINHERIT) == 0 {
        return Ok(());
    }
    fsx.projid = 0;
    fsx.xflags &= !FS_XFLAG_PROJINHERIT;
    fssetxattr(dir, &mut fsx)
}

/// 目录当前的 project 归属（projid, 是否带 `PROJINHERIT`）。
///
/// 诊断与测试用：删除回收的判定必须能区分“目录持有本代次派生值”“目录
/// 未打标”和“目录带外部项目号”，只靠布尔是否成功看不出来。
#[cfg(test)]
pub(crate) fn project_identity(dir: &Path) -> Result<(u32, bool)> {
    let fsx = fsgetxattr(dir)?;
    Ok((fsx.projid, (fsx.xflags & FS_XFLAG_PROJINHERIT) != 0))
}

/// 为 `projid` 设置硬块配额 `limit_bytes`（向上取整到 1 KiB 块账面）。
/// 软限制与硬限制一致，纯硬语义、无宽限期。`volume_path` 为目标卷上
/// 任一路径。
pub(crate) fn set_limit(volume_path: &Path, projid: u32, limit_bytes: u64) -> Result<()> {
    let mut dqblk = IfDqblk::zeroed();
    dqblk.bhardlimit = limit_to_blocks(limit_bytes);
    dqblk.bsoftlimit = dqblk.bhardlimit;
    // valid=0 会被内核静默忽略（真机实证）；QIF_BLIMITS 覆盖 hard+soft。
    dqblk.valid = QIF_BLIMITS;
    quotactl(
        qcmd(libc::Q_SETQUOTA, PRJQUOTA),
        volume_path,
        projid as libc::c_int,
        &mut dqblk as *mut IfDqblk as *mut libc::c_char,
    )
}

/// 读取 `projid` 的当前账面（有效硬限制与已用字节）。硬限制为 0 表示
/// 该 projid 尚无配额记录。有效限额是 1 KiB 取整后的内核账面，可能比
/// 设置请求多出不足 1 KiB；`used_bytes`（`dqb_curspace`）本身是字节。
pub(crate) fn read_state(volume_path: &Path, projid: u32) -> Result<QuotaState> {
    let mut dqblk = IfDqblk::zeroed();
    quotactl(
        qcmd(libc::Q_GETQUOTA, PRJQUOTA),
        volume_path,
        projid as libc::c_int,
        &mut dqblk as *mut IfDqblk as *mut libc::c_char,
    )?;
    Ok(QuotaState {
        limit_bytes: blocks_to_limit_bytes(dqblk.bhardlimit)?,
        used_bytes: dqblk.curspace,
    })
}

/// 清零 `projid` 的块配额记录（hard/soft 归零；inode/时间不动）。用量
/// 归零后内核会在释放 dquot 时删除该记录。
pub(crate) fn zero_limit(volume_path: &Path, projid: u32) -> Result<()> {
    let mut dqblk = IfDqblk::zeroed();
    dqblk.valid = QIF_BLIMITS;
    quotactl(
        qcmd(libc::Q_SETQUOTA, PRJQUOTA),
        volume_path,
        projid as libc::c_int,
        &mut dqblk as *mut IfDqblk as *mut libc::c_char,
    )
}

/// 摘账时对“这一代次的配额是不是 AFS 设的”已知到什么程度。
///
/// 这个事实不能用“目录 projid 落在 AFS 号段内”推断：号段由全局 epoch
/// 派生，外部系统（运维按团队分号、宿主机镜像、纳管前就存在的数据）完全
/// 可以在同一段里放自己的 project id，`197431` 就是 `100000 + 97431`。
/// 判据只能来自持久记录或本代次派生值本身。
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ReleaseClaim {
    /// 权威记录证明这一代由 AFS 设过配额（Meta 的 `quota_limit_bytes`），
    /// 或本进程刚刚完成打标。此时目录上出现别的 projid 说明归属被人改过：
    /// 我们的账目会被永久遗弃，失败关闭交由运维排查。
    Ours,
    /// 没有权威记录（tombstone 回收时 Meta 记录已注销、Meta 暂不可达、
    /// 门禁中途失败）。只把“目录 projid 等于本代次派生值”当正向证据；
    /// 其余一律视为外部项目号，原样不动。
    Maybe,
}

/// `release_quota` 实际做了什么，供日志与断言区分“真的回收了”和“不是我们的”。
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ReleaseOutcome {
    /// 目录已不在：账目随 inode 消失收敛。
    Absent,
    /// 目录未打标（projid 0 且无继承位）：不是我们的，什么都没改。
    Unlabelled,
    /// 目录带外部项目号：什么都没改，删除必须继续。
    Foreign,
    /// 目录已剥标，只补清账目（删除重试的幂等分支）。
    LimitCleared,
    /// 正常回收：剥归属 + 清账目。
    Released,
}

/// 摘账计划（纯函数，便于穷举判定矩阵）。
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ReleasePlan {
    Leave,
    ClearLimit,
    Release,
    Conflict,
}

/// 判定矩阵：唯一正向证据是“目录 projid == 本代次派生值”。
///
/// - 相等：无论 `claim` 都回收（派生值卷内唯一，命中即这棵树的账）。
/// - 目录 projid 0 且有继承位：`+P` 没有 project id 对任何外部记账都是
///   空操作，这种组合只来自本实现的半打标（内核留下继承位却没存下
///   projid），`Ours` 时连继承位一起剥掉；`Maybe` 仍原样不动。
/// - 目录 projid 0 且无继承位：`Ours` 说明归属已被剥过、账目可能还在，
///   只补清账目；`Maybe` 无事可做。
/// - 其它非 0 值：`Ours` 说明是我们的号被人改了，失败关闭；`Maybe`
///   视为外部项目号，原样不动。
fn plan_release(
    held_projid: u32,
    held_inherit: bool,
    projid: u32,
    claim: ReleaseClaim,
) -> ReleasePlan {
    if held_projid == projid {
        return ReleasePlan::Release;
    }
    if held_projid == 0 {
        if held_inherit {
            // `+P` 而没有 project id 对任何外部记账都是空操作：这种组合
            // 只会来自本实现自己的半打标（内核留下了继承位、却没存下
            // projid 的文件系统），所以 `Ours` 时连继承位一起剥掉。
            return match claim {
                ReleaseClaim::Ours => ReleasePlan::Release,
                ReleaseClaim::Maybe => ReleasePlan::Leave,
            };
        }
        return match claim {
            ReleaseClaim::Ours => ReleasePlan::ClearLimit,
            ReleaseClaim::Maybe => ReleasePlan::Leave,
        };
    }
    match claim {
        ReleaseClaim::Ours => ReleasePlan::Conflict,
        ReleaseClaim::Maybe => ReleasePlan::Leave,
    }
}

/// 删除回收（5.4）的摘账原语：只有确认这一代由 AFS 打标时才清空账目并
/// 剥离目录归属；目录未打标、已不存在或带外部项目号时直接成功且**不改
/// 任何 xattr**，不凭空创建配额记录。
///
/// 无条件的“strip + zero”是错的：`ownerfs_data_dir` 是客户卷上的普通
/// 目录，ext4 的 project 继承会把父目录的号带进 workspace；配额关闭
/// （默认部署）时 AFS 一次都不碰 xattr，删除时就会撞上外部号。此时剥
/// 归属会永久破坏外部的记账归属（删除失败回滚后数据仍在、归属已丢），
/// 清零则可能清掉别人的限额记录。
///
/// 调用方在删除失败回滚时一律重放门禁补偿（见 `restore_workspace_quota`），
/// 不区分本次是否真的摘过账。
///
/// strip 只作用于根目录、不递归：子目录残留的 projid/PROJINHERIT 随整个
/// 业务目录一并移入 trash、由 trash 清理最终消亡；projid 永不复用（元
/// 数据裁决），不会被子树继续记账成泄漏。穿刺实证：mv 进 trash 不清账，
/// 此步必须在移入 trash 之前完成。
pub(crate) fn release_quota(
    dir: &Path,
    projid: u32,
    claim: ReleaseClaim,
) -> Result<ReleaseOutcome> {
    // 目录已不在（前次删除走到目录移除后才失败的重试路径）：账目已随
    // 目录删除收敛，无需摘账。
    if !dir.exists() {
        return Ok(ReleaseOutcome::Absent);
    }
    let fsx = fsgetxattr(dir)?;
    let inherit = (fsx.xflags & FS_XFLAG_PROJINHERIT) != 0;
    match plan_release(fsx.projid, inherit, projid, claim) {
        ReleasePlan::Release => {
            // 先剥归属、后清限额（N2）：失败点不得产生"限额已清而归属
            // 仍在"的半状态。strip 失败 ⇒ 账目原样保留，调用方按"未摘账"
            // 回滚即可。
            strip_project(dir)?;
            zero_limit_after_strip(dir, projid);
            Ok(ReleaseOutcome::Released)
        }
        ReleasePlan::ClearLimit => {
            zero_limit_after_strip(dir, projid);
            Ok(ReleaseOutcome::LimitCleared)
        }
        ReleasePlan::Leave => Ok(if fsx.projid == 0 {
            ReleaseOutcome::Unlabelled
        } else {
            ReleaseOutcome::Foreign
        }),
        ReleasePlan::Conflict => Err(Error::coded(
            afs_error::IO_QUOTA_UPDATE_FAILED,
            format!(
                "release quota mismatch: directory holds projid {} but the \
                 workspace generation owns projid {projid}",
                fsx.projid
            ),
        )),
    }
}

/// strip 成功后的清账。失败只残留一条无归属的 limit 记录，不影响生效中
/// 的配额（目录已无 projid，不再记账）；这条残留没有自动回收路径，只
/// 记录告警供人工 `setquota -P <projid> 0 0` 清零。
fn zero_limit_after_strip(dir: &Path, projid: u32) {
    if let Err(error) = zero_limit(dir, projid) {
        afs_logging::warn!("ownerfs.quota.release.zero_limit_failed";
            "dir" => ?dir, "projid" => projid, "error" => error.to_string());
    }
}

/// 读回 `projid` 的块限额（hard 与 soft），供 `verify` 比对。
///
/// `read_state` 只回 `bhardlimit`：`set_limit` 写的是 soft == hard 的纯硬语义，
/// 但外部（运维手工 `setquota`、旧记录）可能留下 soft < hard 的宽限期配置。
/// 只比 hard 会让这种漂移静默通过——用户在宽限期内可以超出硬限继续写。
fn read_limits(volume_path: &Path, projid: u32) -> Result<(u64, u64)> {
    let mut dqblk = IfDqblk::zeroed();
    quotactl(
        qcmd(libc::Q_GETQUOTA, PRJQUOTA),
        volume_path,
        projid as libc::c_int,
        &mut dqblk as *mut IfDqblk as *mut libc::c_char,
    )?;
    Ok((
        blocks_to_limit_bytes(dqblk.bhardlimit)?,
        blocks_to_limit_bytes(dqblk.bsoftlimit)?,
    ))
}

/// 门禁自证：目录确实持有 `projid` + `PROJINHERIT`，且内核账面与
/// 期望 limit 一致。任一不符即 `IO_QUOTA_UPDATE_FAILED`（fail-closed）。
pub(crate) fn verify(dir: &Path, projid: u32, limit_bytes: u64) -> Result<()> {
    let fsx = fsgetxattr(dir)?;
    if fsx.projid != projid || (fsx.xflags & FS_XFLAG_PROJINHERIT) == 0 {
        return Err(Error::coded(
            afs_error::IO_QUOTA_UPDATE_FAILED,
            format!(
                "project id verification failed: directory holds projid {} \
                 with PROJINHERIT {} instead of projid {projid}",
                fsx.projid,
                (fsx.xflags & FS_XFLAG_PROJINHERIT) != 0,
            ),
        ));
    }
    // 账面限额是 1 KiB 取整后的有效值；与请求按同一规则取整后比较。
    let expected = blocks_to_limit_bytes(limit_to_blocks(limit_bytes))?;
    let (hard, soft) = read_limits(dir, projid)?;
    if hard != expected {
        return Err(Error::coded(
            afs_error::IO_QUOTA_UPDATE_FAILED,
            format!(
                "quota verification failed: kernel hard limit is {hard} bytes, \
                 expected {expected}",
            ),
        ));
    }
    if soft != expected {
        return Err(Error::coded(
            afs_error::IO_QUOTA_UPDATE_FAILED,
            format!(
                "quota verification failed: kernel soft limit is {soft} bytes, \
                 expected {expected} (soft and hard must both be the hard limit)",
            ),
        ));
    }
    Ok(())
}

/// 卷总容量（`statvfs(2)` 的 `f_blocks * f_frsize`），作为
/// `quota_max_limit` 的派生来源。
///
/// `f_blocks` 的单位是片段大小 `f_frsize`，不是"最优传输块大小" `f_bsize`。
/// 两者在默认 ext4 上相同，但 `mkfs.ext4 -b 4096 -f 1024` 这类格式化会让
/// `f_bsize` 大于 `f_frsize`，用后者乘会把容量高估数倍，`max_limit` 随之
/// 虚高、配额失去保护意义。
pub(crate) fn volume_total_bytes(volume_path: &Path) -> Result<u64> {
    let path = quotactl_path(volume_path)?;
    // SAFETY: `vfs` 是栈上 `statvfs`（repr(C)）输出缓冲；`path` 无 NUL。
    let mut vfs = unsafe { std::mem::zeroed::<libc::statvfs>() };
    // SAFETY: 同上，内核仅写入 `vfs` 指向的缓冲。
    let rc = unsafe { libc::statvfs(path.as_ptr(), &mut vfs) };
    if rc != 0 {
        return Err(ioctl_errno("statvfs"));
    }
    vfs.f_blocks
        .checked_mul(vfs.f_frsize as u64)
        .ok_or_else(|| {
            Error::coded(
                afs_error::IO_QUOTA_UPDATE_FAILED,
                "volume capacity overflows when deriving quota_max_limit",
            )
        })
}

/// 卷当前可用字节（`statvfs(2)` 的 `f_bavail * f_frsize`），即普通
///（非特权）写入者还能落盘的量。容量准入把它当**静态线**：节点会话启动
/// 时取一次（随 QuotaSettings 注入），运行期不刷新——预分配语义下
/// Σ 限额 ≤ 线即不超卖，线随写入收缩只会引入"Σ 未满却拒绝"的难解释
/// 行为；重启重取一次即收敛敞口。与 `volume_total_bytes` 同理用
/// `f_frsize` 而非 `f_bsize`，且 `f_bavail`（非 `f_bfree`）不含 root
/// 保留块——准入口径按普通写入者可用计。
pub(crate) fn volume_available_bytes(volume_path: &Path) -> Result<u64> {
    let path = quotactl_path(volume_path)?;
    // SAFETY: `vfs` 是栈上 `statvfs`（repr(C)）输出缓冲；`path` 无 NUL。
    let mut vfs = unsafe { std::mem::zeroed::<libc::statvfs>() };
    // SAFETY: 同上，内核仅写入 `vfs` 指向的缓冲。
    let rc = unsafe { libc::statvfs(path.as_ptr(), &mut vfs) };
    if rc != 0 {
        return Err(ioctl_errno("statvfs"));
    }
    vfs.f_bavail
        .checked_mul(vfs.f_frsize as u64)
        .ok_or_else(|| {
            Error::coded(
                afs_error::IO_QUOTA_UPDATE_FAILED,
                "volume available capacity overflows when admitting quota",
            )
        })
}

/// `volume` 所在挂载是否显式带 `prjquota`。
///
/// 与 [`project_quota_supported`] 的区别：后者靠"打标 + 设限额都成功"探测，
/// 而这两个动作在**未挂 prjquota** 的卷上同样成功（真机实证），所以它无法
/// 区分"能设值"与"能执行"。本函数只读挂载文件，回答的是"限额会不会被执行"，
/// 用于诊断与测试分流。
#[cfg(test)]
pub(crate) fn mounted_with_project_quota(volume: &Path) -> bool {
    read_mount_table()
        .ok()
        .and_then(|table| {
            table
                .covering(volume)
                .map(|entry| entry.has_option(MOUNT_OPTION_PROJECT_QUOTA))
        })
        .unwrap_or(false)
}

/// 仅测试：探测 `volume` 所在卷是否实际支持 project quota（apply + set
/// 都成功才算支持）。fail-closed 断言类测试用它显式声明"本卷无
/// prjquota"前提；宿主真有 prjquota 时跳过而不是反向断言失败（M17）。
///
/// **注意**：本函数证明的是"值能设进去"，不是"值会被执行"。未挂 `prjquota`
/// 的卷上它同样返回 true；要判执行效果必须看 [`mounted_with_project_quota`]。
#[cfg(test)]
pub(crate) fn project_quota_supported(volume: &Path) -> bool {
    // 探测专用高位 projid，避开生产与 gated 用例的派生区间。
    const PROBE_PROJID: u32 = 400_000_000;
    let probe = volume.join("afs-quota-support-probe");
    let supported = (|| -> std::io::Result<()> {
        std::fs::create_dir(&probe)?;
        apply_project(&probe, PROBE_PROJID)
            .map_err(|error| std::io::Error::other(error.to_string()))?;
        set_limit(volume, PROBE_PROJID, 4096)
            .map_err(|error| std::io::Error::other(error.to_string()))?;
        Ok(())
    })()
    .is_ok();
    let _ = zero_limit(volume, PROBE_PROJID);
    let _ = strip_project(&probe);
    let _ = std::fs::remove_dir(&probe);
    supported
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    /// `CAP_SYS_RESOURCE`（capability 24）：内核 `ignore_hardlimit` 对
    /// 持有它的进程放行超限写入（穿刺 T0-1）。
    const CAP_SYS_RESOURCE_BIT: u32 = 24;
    /// `_LINUX_CAPABILITY_VERSION_3`。
    const LINUX_CAPABILITY_VERSION_3: u32 = 0x2008_0522;

    /// uapi `__user_cap_header_struct`。
    #[repr(C)]
    struct CapHeader {
        version: u32,
        pid: i32,
    }

    /// uapi `__user_cap_data_struct`（V3 一次传两份，覆盖 64 位）。
    #[repr(C)]
    #[derive(Clone, Copy)]
    struct CapData {
        effective: u32,
        permitted: u32,
        inheritable: u32,
    }

    /// gated 用例的工作区守卫（m7）：断言失败 panic 时也保证
    /// zero_limit + strip + 目录删除，不在共享 prjquota 卷上残留账目。
    struct GatedWorkspace {
        volume: PathBuf,
        ws: PathBuf,
        projid: u32,
    }

    impl GatedWorkspace {
        /// `slot` 区分同进程内的不同用例；projid 从 200k 起步，避开
        /// adopt 纳管用例从 epoch 派生的 100000（m7 碰撞）。
        fn new(tag: &str, slot: u32) -> Self {
            let volume = PathBuf::from(std::env::var("AFS_QUOTA_TEST_DIR").unwrap());
            let projid = 200_000 + (std::process::id() as u32 % 10_000) * 10 + slot;
            let ws = volume.join(format!("afs-quota-{tag}-{}", std::process::id()));
            std::fs::create_dir_all(&ws).unwrap();
            Self { volume, ws, projid }
        }
        fn ws(&self) -> &Path {
            &self.ws
        }
        fn volume(&self) -> &Path {
            &self.volume
        }
        fn cleanup(&self) {
            let _ = zero_limit(&self.volume, self.projid);
            let _ = strip_project(&self.ws);
            let _ = std::fs::remove_dir_all(&self.ws);
        }
    }

    impl Drop for GatedWorkspace {
        fn drop(&mut self) {
            self.cleanup();
        }
    }

    /// 撤销当前线程的 `CAP_SYS_RESOURCE`（写入阶段让硬限真实生效）。
    /// capset 的子集规则使撤销无法在同一进程内恢复，因此只用于该
    /// gated 测试的写入阶段及之后同线程内不需要该 capability 的步骤。
    fn drop_cap_sys_resource() {
        let header = CapHeader {
            version: LINUX_CAPABILITY_VERSION_3,
            pid: 0,
        };
        let mut data = [CapData {
            effective: 0,
            permitted: 0,
            inheritable: 0,
        }; 2];
        // SAFETY: capget(2) 把当前 capability 集写入栈上 repr(C) 缓冲，
        // 布局与 uapi __user_cap_header_struct/__user_cap_data_struct 一致。
        let rc = unsafe {
            libc::syscall(
                libc::SYS_capget,
                &header as *const CapHeader,
                data.as_mut_ptr(),
            )
        };
        assert_eq!(rc, 0, "capget failed");
        let mask = !(1u32 << CAP_SYS_RESOURCE_BIT);
        for entry in &mut data {
            entry.effective &= mask;
            entry.permitted &= mask;
        }
        // SAFETY: 只清除位 24，保持 capset 的子集约束；pid=0 只作用于
        // 当前线程。
        let rc =
            unsafe { libc::syscall(libc::SYS_capset, &header as *const CapHeader, data.as_ptr()) };
        assert_eq!(rc, 0, "capset failed");
    }

    /// 真机内核语义（UC1/UC2/UC15，64 MiB 测试额度）：设置 limit → 读回
    /// 一致；写穿额度得到 EDQUOT；used 反映真实占用；zero/strip 后配额
    /// 不再计入。需要 `AFS_QUOTA_TEST_DIR` 指向一个已挂载 `prjquota` 的
    /// ext4 目录：`cargo test -- --ignored`。
    #[test]
    #[ignore = "requires AFS_QUOTA_TEST_DIR on an ext4 volume mounted with prjquota"]
    fn kernel_project_quota_enforces_the_hard_limit() {
        let Ok(_) = std::env::var("AFS_QUOTA_TEST_DIR") else {
            return;
        };
        // 独立子目录 + 槽位化 projid；panic 亦由守卫兜底清理（m7）。
        let guard = GatedWorkspace::new("kernel", 0);
        let volume = guard.volume().to_path_buf();
        let ws = guard.ws().to_path_buf();
        let projid = guard.projid;
        // UC1：创建即生效 —— apply + set + verify + 读回一致。
        apply_project(&ws, projid).unwrap();
        let limit: u64 = 64 * 1024 * 1024;
        set_limit(&volume, projid, limit).unwrap();
        verify(&ws, projid, limit).unwrap();
        let state = read_state(&volume, projid).unwrap();
        assert_eq!(state.limit_bytes, limit);
        // 打 projid 时目录自身的首个块会转账到该 projid（ext4
        // dquot_transfer）；新目录不应有更多占用。
        assert!(
            state.used_bytes <= 8 * 1024,
            "fresh directory must only carry its own bookkeeping: {state:?}"
        );
        // UC2/穿刺 T0-1：硬限制在 write 路径同步报告，短写后重试得
        // EDQUOT。内核 `ignore_hardlimit` 对持有 CAP_SYS_RESOURCE 的
        // 进程（root 默认持有）放行超限写入，因此写入阶段先撤销该
        // capability（uid=0 随即同样受限）。capset 的子集规则使撤销无
        // 法在同一进程内恢复，但只影响当前线程，且后续步骤（读账、
        // 清零、剥 projid）只需 CAP_SYS_ADMIN，不受影响。
        drop_cap_sys_resource();
        use std::io::Write;
        let block = vec![0u8; 1024 * 1024];
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(ws.join("data"))
            .unwrap();
        let mut saw_edquot = false;
        while !saw_edquot {
            match file.write(&block) {
                Ok(0) => panic!("hard quota must reject further writes"),
                Ok(written) if written < block.len() => {
                    // 短写后重试必须得到 EDQUOT。
                    if let Err(error) = file.write(&block[written..]) {
                        assert_eq!(
                            error.raw_os_error(),
                            Some(libc::EDQUOT),
                            "retry after short write: {error}"
                        );
                        saw_edquot = true;
                    }
                }
                Ok(_) => {}
                Err(error) => {
                    assert_eq!(error.raw_os_error(), Some(libc::EDQUOT), "{error}");
                    saw_edquot = true;
                }
            }
        }
        drop(file);
        assert!(saw_edquot);
        let length = std::fs::metadata(ws.join("data")).unwrap().len();
        assert!(
            length <= limit,
            "file must not exceed the hard limit: {length}"
        );
        // UC15：查询账面 —— used 反映真实占用（被拒字节不计入）。
        let state = read_state(&volume, projid).unwrap();
        assert_eq!(state.limit_bytes, limit);
        assert!(
            state.used_bytes >= limit * 3 / 4,
            "used must track real usage: {state:?}"
        );
        assert!(state.used_bytes <= limit);
        // 清理：zero + strip 后配额不再计入（同删除回收的内核原语）；
        // Drop 守卫对未覆盖的残余幂等兜底。
        guard.cleanup();
    }

    /// 整树"已完成"判定的快速路径：全树归属同一 projid 时返回 true，
    /// 任一子目录/普通文件归属不同就返回 false；未打标的根直接 false。
    #[test]
    fn project_tree_matches_detects_a_fully_tagged_tree() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("ws");
        std::fs::create_dir(&root).unwrap();
        std::fs::create_dir(root.join("sub")).unwrap();
        std::fs::write(root.join("file"), b"x").unwrap();
        std::fs::write(root.join("sub/deep"), b"y").unwrap();
        if !project_quota_supported(temp.path()) {
            // 无 prjquota 的卷上无法构造已打标现场。
            return;
        }
        let projid = 100_000;
        // 未打标：false。
        assert!(!project_tree_matches(&root, projid));
        // 只打根目录：子项仍在 projid 0，必须 false（否则跳过整树会漏掉
        // 既有数据）。
        apply_project(&root, projid).unwrap();
        assert!(
            !project_tree_matches(&root, projid),
            "children must be tagged before the fast path may skip the tree"
        );
        // 整树打标后：true，且查询不同 projid 必须 false。
        apply_project_tree(&root, projid).unwrap();
        assert!(project_tree_matches(&root, projid));
        assert!(!project_tree_matches(&root, projid + 1));
        let _ = strip_project(&root);
        let _ = zero_limit(temp.path(), projid);
    }

    /// 真机内核语义：`verify` 同时比对 soft 与 hard。`set_limit` 写的是
    /// soft == hard 的纯硬语义，但外部（运维手工 `setquota`、旧记录）可能
    /// 留下 soft < hard 的宽限期配置——用户在宽限期内可以超出硬限继续写，
    /// 只比 hard 会让这种漂移静默通过。需要 `AFS_QUOTA_TEST_DIR`。
    #[test]
    #[ignore = "requires AFS_QUOTA_TEST_DIR on an ext4 volume mounted with prjquota"]
    fn kernel_verify_rejects_a_soft_limit_below_the_hard_limit() {
        let Ok(_) = std::env::var("AFS_QUOTA_TEST_DIR") else {
            return;
        };
        let guard = GatedWorkspace::new("soft", 3);
        let volume = guard.volume().to_path_buf();
        let ws = guard.ws().to_path_buf();
        let projid = guard.projid;
        apply_project(&ws, projid).unwrap();
        let limit: u64 = 64 * 1024 * 1024;
        set_limit(&volume, projid, limit).unwrap();
        verify(&ws, projid, limit).unwrap();

        // 只把 soft 调低，hard 保持：宽限期配置必须被 verify 发现。
        let mut dqblk = IfDqblk::zeroed();
        dqblk.bhardlimit = limit_to_blocks(limit);
        dqblk.bsoftlimit = limit_to_blocks(limit / 2);
        dqblk.valid = QIF_BLIMITS;
        quotactl(
            qcmd(libc::Q_SETQUOTA, PRJQUOTA),
            &volume,
            projid as libc::c_int,
            &mut dqblk as *mut IfDqblk as *mut libc::c_char,
        )
        .unwrap();
        let error = verify(&ws, projid, limit).unwrap_err();
        assert_eq!(error.code(), afs_error::IO_QUOTA_UPDATE_FAILED, "{error}");
        assert!(
            error.to_string().contains("soft limit"),
            "the failure must name the soft limit: {error}"
        );

        // 门禁重放把 soft 恢复成 hard 后重新自证通过。
        set_limit(&volume, projid, limit).unwrap();
        verify(&ws, projid, limit).unwrap();
        guard.cleanup();
    }

    /// 真机内核语义（UC4，64 MiB → 128 MiB → 32 MiB）：调高后立即恢复
    /// 写入；调低于用量后存量完整可读、新写被拒（EDQUOT）。同样需要
    /// `AFS_QUOTA_TEST_DIR`。
    #[test]
    #[ignore = "requires AFS_QUOTA_TEST_DIR on an ext4 volume mounted with prjquota"]
    fn kernel_adjusting_the_limit_restores_writes_and_keeps_existing_data() {
        let Ok(_) = std::env::var("AFS_QUOTA_TEST_DIR") else {
            return;
        };
        let guard = GatedWorkspace::new("adjust", 2);
        let volume = guard.volume().to_path_buf();
        let ws = guard.ws().to_path_buf();
        let projid = guard.projid;
        apply_project(&ws, projid).unwrap();
        let low: u64 = 64 * 1024 * 1024;
        set_limit(&volume, projid, low).unwrap();
        verify(&ws, projid, low).unwrap();
        // 写穿低额度触顶（真实受限：撤销 CAP_SYS_RESOURCE）。
        drop_cap_sys_resource();
        use std::io::Write;
        let block = vec![0xA5u8; 1024 * 1024];
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(ws.join("data"))
            .unwrap();
        loop {
            match file.write(&block) {
                Ok(written) if written < block.len() => {
                    if let Err(error) = file.write(&block[written..]) {
                        assert_eq!(
                            error.raw_os_error(),
                            Some(libc::EDQUOT),
                            "retry after short write: {error}"
                        );
                        break;
                    }
                }
                Ok(_) => continue,
                Err(error) => {
                    assert_eq!(error.raw_os_error(), Some(libc::EDQUOT), "{error}");
                    break;
                }
            }
        }
        drop(file);
        let used_at_cap = read_state(&volume, projid).unwrap().used_bytes;
        assert!(used_at_cap >= low * 3 / 4 && used_at_cap <= low);
        // 调高 2 倍：同一文件句柄语义由文件重开覆盖（重新 open append）。
        let high: u64 = 128 * 1024 * 1024;
        set_limit(&volume, projid, high).unwrap();
        verify(&ws, projid, high).unwrap();
        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(ws.join("data"))
            .unwrap();
        file.write_all(&block).unwrap();
        file.write_all(&block).unwrap();
        drop(file);
        let state = read_state(&volume, projid).unwrap();
        assert_eq!(state.limit_bytes, high);
        assert!(
            state.used_bytes > used_at_cap,
            "writes must resume: {state:?}"
        );
        // 调低于用量（32 MiB < used）：存量完整、新写被拒。
        let floor: u64 = 32 * 1024 * 1024;
        set_limit(&volume, projid, floor).unwrap();
        verify(&ws, projid, floor).unwrap();
        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(ws.join("data"))
            .unwrap();
        let error = file
            .write(&block)
            .expect_err("writes below the used floor must be rejected");
        assert_eq!(error.raw_os_error(), Some(libc::EDQUOT), "{error}");
        drop(file);
        // 存量完整：重读整文件，校验长度与首尾内容。短写使长度天然
        // 非块对齐，只断言长度区间，不做对齐断言。
        let data = std::fs::read(ws.join("data")).unwrap();
        assert!(
            data.len() > floor as usize,
            "existing data must survive: len={}",
            data.len()
        );
        assert_eq!(&data[..4], &[0xA5u8; 4]);
        assert_eq!(&data[data.len() - 4..], &[0xA5u8; 4]);
        guard.cleanup();
    }

    /// FIFO 的 open(O_RDONLY) 会阻塞到有写者，socket 的 open 返回 ENXIO；
    /// 存量目录里这两类条目很常见。`apply_project_id` 必须在 open 之前按
    /// inode 类型跳过，且即便发生类型竞态也不能阻塞或让纳管失败。
    #[test]
    fn project_tag_skips_fifo_and_socket_without_blocking() {
        let temp = tempfile::tempdir().unwrap();
        let fifo = temp.path().join("pipe");
        let fifo_c = CString::new(fifo.as_os_str().as_bytes()).unwrap();
        // SAFETY: fifo_c 是有效 NUL 结尾路径；mkfifo 只创建文件节点。
        let rc = unsafe { libc::mkfifo(fifo_c.as_ptr(), 0o600) };
        assert_eq!(rc, 0, "mkfifo failed: {}", std::io::Error::last_os_error());
        let started = std::time::Instant::now();
        apply_project_id(&fifo, 100_000).unwrap();
        assert!(
            started.elapsed() < std::time::Duration::from_secs(1),
            "a FIFO must be skipped without opening it in blocking mode"
        );

        let socket = temp.path().join("sock");
        let listener = std::os::unix::net::UnixListener::bind(&socket).unwrap();
        let started = std::time::Instant::now();
        apply_project_id(&socket, 100_000).unwrap();
        assert!(
            started.elapsed() < std::time::Duration::from_secs(1),
            "a unix socket must be skipped instead of failing adoption"
        );
        drop(listener);
    }

    #[test]
    fn mount_table_prefers_the_deepest_mount() {
        let mountinfo = "\
36 35 0:23 / / rw - ext4 /dev/vda1 rw,prjquota\n\
40 36 8:1 /quota /root/quota-mnt rw - ext4 /dev/loop1 rw,prjquota\n\
41 36 0:24 / /proc rw - proc proc rw\n";
        let table = MountTable {
            entries: parse_mountinfo(mountinfo),
        };
        // 深挂载下的子路径取最深挂载的源设备。
        let entry = table.covering(Path::new("/root/quota-mnt/ws")).unwrap();
        assert_eq!(entry.mount_point, PathBuf::from("/root/quota-mnt"));
        assert_eq!(entry.device, PathBuf::from("/dev/loop1"));
        // 未被深挂载覆盖的路径落回根文件系统的设备。
        let entry = table.covering(Path::new("/root/other")).unwrap();
        assert_eq!(entry.mount_point, PathBuf::from("/"));
        assert_eq!(entry.device, PathBuf::from("/dev/vda1"));
        // 相对路径不被任何挂载覆盖。
        assert!(table.covering(Path::new("relative/path")).is_none());
    }

    /// 挂载选项必须同时读 `opts` 与 `super_opts`：`prjquota` 只出现在后者，
    /// 只解析 `opts` 会让每个正常挂载都被判成"未启用配额"。
    #[test]
    fn mount_entry_reads_project_quota_from_superblock_options() {
        let with = parse_mountinfo("40 36 8:1 / /data rw,relatime - ext4 /dev/loop1 rw,prjquota\n");
        assert!(with[0].has_option("prjquota"));
        assert!(with[0].has_option("relatime"));

        let without = parse_mountinfo("40 36 8:1 / /data rw,relatime - ext4 /dev/loop1 rw\n");
        assert!(!without[0].has_option("prjquota"));
        assert!(without[0].has_option("rw"));
    }

    /// `noprjquota` 含 `prjquota` 子串。子串匹配会把显式关掉配额的挂载判成
    /// 已启用，正是本检查要拦的情形；必须整字段比较。
    #[test]
    fn mount_entry_does_not_match_noprjquota() {
        let entries = parse_mountinfo("40 36 8:1 / /data rw - ext4 /dev/loop1 rw,noprjquota\n");
        assert!(!entries[0].has_option("prjquota"));

        let entries = parse_mountinfo("40 36 8:1 / /data rw,noprjquota - ext4 /dev/loop1 rw\n");
        assert!(!entries[0].has_option("prjquota"));
    }

    /// 缓存必须对同一卷上的不同路径命中同一条记录。
    ///
    /// `block_device_of` 的调用方传的是每个 workspace 的目录（不是挂载点），
    /// 若缓存键用传入路径就会永远 miss，每次重读 mountinfo。
    #[test]
    fn mount_table_shares_one_entry_per_volume() {
        let mountinfo = "\
36 35 0:23 / / rw - ext4 /dev/vda1 rw,prjquota\n\
40 36 8:1 /quota /root/quota-mnt rw - ext4 /dev/loop1 rw,prjquota\n";
        let table = MountTable {
            entries: parse_mountinfo(mountinfo),
        };
        // 同卷的两个不同 workspace 目录解析到同一挂载点与同一设备。
        let first = table.covering(Path::new("/root/quota-mnt/alpha")).unwrap();
        let second = table.covering(Path::new("/root/quota-mnt/beta")).unwrap();
        assert_eq!(first.device, second.device);
        assert_eq!(first.mount_point, PathBuf::from("/root/quota-mnt"));
    }

    #[test]
    fn block_device_resolution_rejects_pseudo_filesystems() {
        // tmpfs/proc 的挂载源不是 /dev 块设备，project quota 失败关闭。
        let mountinfo = "\
50 36 0:25 / /dev/shm rw - tmpfs tmpfs rw\n\
41 36 0:24 / /proc rw - proc proc rw\n";
        let table = MountTable {
            entries: parse_mountinfo(mountinfo),
        };
        for path in ["/dev/shm/ws", "/proc/self"] {
            let entry = table.covering(Path::new(path)).unwrap();
            assert!(
                !entry.device.starts_with("/dev/"),
                "{path} must not resolve to a block device: {:?}",
                entry.device
            );
        }
    }

    #[test]
    fn block_device_resolution_decodes_mountinfo_escapes() {
        // 挂载点名含空格（\040）：转义还原后才能覆盖该路径。
        let mountinfo = "60 36 8:2 /quota /root/own\\040erfs rw - ext4 /dev/loop2 rw,prjquota\n";
        let table = MountTable {
            entries: parse_mountinfo(mountinfo),
        };
        let entry = table.covering(Path::new("/root/own erfs/ws")).unwrap();
        assert_eq!(entry.mount_point, PathBuf::from("/root/own erfs"));
        assert_eq!(entry.device, PathBuf::from("/dev/loop2"));
    }

    #[test]
    fn block_device_of_resolves_a_local_block_device() {
        // 支持块设备的根（WSL/真机 ext4）必须解析出 /dev 块设备；容器
        // overlayfs/tmpfs 等非块设备根按 fail-closed 语义拒绝。断言两种
        // 合法结局，不假定宿主布局（m8）。
        let dir = std::env::current_dir().unwrap();
        match block_device_of(&dir) {
            Ok(device) => assert!(
                device.starts_with("/dev/"),
                "resolved device must live under /dev: {device:?}"
            ),
            Err(error) => assert_eq!(
                error.code(),
                afs_error::IO_QUOTA_NOT_SUPPORTED,
                "non-block roots must fail closed: {error}"
            ),
        }
    }

    #[test]
    fn limit_conversion_rounds_up_to_one_kib() {
        // 1 KiB 的整数倍精确往返；非整数倍向上取整（有效限额可能比请求
        // 多出不足 1 KiB）；< 1 KiB 的请求取整为 1 块（0 块 = 内核视为
        // 无限额）。
        assert_eq!(limit_to_blocks(0), 0);
        assert_eq!(limit_to_blocks(1024), 1);
        assert_eq!(limit_to_blocks(64 * 1024 * 1024), 65_536);
        assert_eq!(limit_to_blocks(1025), 2);
        assert_eq!(limit_to_blocks(1), 1);
        assert_eq!(
            blocks_to_limit_bytes(limit_to_blocks(64 * 1024 * 1024)).unwrap(),
            64 * 1024 * 1024
        );
        assert_eq!(blocks_to_limit_bytes(limit_to_blocks(1025)).unwrap(), 2048);
    }

    #[test]
    fn projid_follows_the_epoch() {
        assert_eq!(projid_from_epoch(1).unwrap(), 100_000);
        assert_eq!(projid_from_epoch(2).unwrap(), 100_001);
        // 最大合法 epoch：projid = 2^31 − 1 = BASE − 1 + epoch。
        let max_epoch = 2_147_483_647u64 - (PROJECT_ID_BASE as u64 - 1);
        assert_eq!(projid_from_epoch(max_epoch).unwrap(), 2_147_483_647);
    }

    #[test]
    fn projid_rejects_invalid_epochs() {
        assert!(projid_from_epoch(0).is_err());
        let max_epoch = 2_147_483_647u64 - (PROJECT_ID_BASE as u64 - 1);
        assert!(projid_from_epoch(max_epoch + 1).is_err());
        assert!(projid_from_epoch(u64::MAX).is_err());
    }

    #[test]
    fn qcmd_encodes_type_into_the_low_byte() {
        assert_eq!(qcmd(libc::Q_GETQUOTA, PRJQUOTA) as u32, 0x8000_0702);
        assert_eq!(qcmd(libc::Q_SETQUOTA, PRJQUOTA) as u32, 0x8000_0802);
    }

    #[test]
    fn volume_available_bytes_reports_a_sane_capacity_line() {
        // 容量准入的静态线：任意支持 statvfs 的目录都应给出正的可用字节，
        // 且不超过卷总容量（f_bavail ≤ f_blocks × f_frsize）。
        let temp = tempfile::tempdir().unwrap();
        let available = volume_available_bytes(temp.path()).unwrap();
        assert!(available > 0, "available bytes must be positive");
        let total = volume_total_bytes(temp.path()).unwrap();
        assert!(
            available <= total,
            "available {available} must not exceed total {total}"
        );
    }

    #[test]
    fn quota_error_classifies_not_supported() {
        for errno in [
            libc::ENOTSUP,
            libc::ENOTTY,
            libc::ESRCH,
            libc::ENODEV,
            libc::ENOTBLK,
        ] {
            let error = quota_error("test", errno);
            assert_eq!(error.code(), afs_error::IO_QUOTA_NOT_SUPPORTED);
        }
        let error = quota_error("test", libc::EDQUOT);
        assert_eq!(error.code(), afs_error::IO_QUOTA_EXCEEDED);
        let error = quota_error("test", libc::EIO);
        assert_eq!(error.code(), afs_error::IO_QUOTA_UPDATE_FAILED);
    }

    /// 缓存命中路径必须与首次加载路径过同一套校验：伪文件系统的挂载源
    /// （tmpfs/proc）不是 `/dev` 下的块设备，不能当 quotactl 的 special；
    /// 块设备还必须带 `prjquota` 挂载选项。
    #[test]
    fn block_device_entry_rejects_pseudo_filesystems_on_the_cached_path() {
        let pseudo = MountEntry {
            mount_point: PathBuf::from("/proc"),
            device: PathBuf::from("proc"),
            options: vec!["rw".into()],
        };
        let error = block_device_entry(Path::new("/proc/sys"), Some(&pseudo)).unwrap_err();
        assert_eq!(error.code(), afs_error::IO_QUOTA_NOT_SUPPORTED);

        let shm = MountEntry {
            mount_point: PathBuf::from("/run/shm"),
            device: PathBuf::from("tmpfs"),
            options: vec!["rw".into()],
        };
        let error = block_device_entry(Path::new("/run/shm"), Some(&shm)).unwrap_err();
        assert_eq!(error.code(), afs_error::IO_QUOTA_NOT_SUPPORTED);

        let backed = MountEntry {
            mount_point: PathBuf::from("/data"),
            device: PathBuf::from("/dev/vda1"),
            options: vec!["rw,relatime".into(), "rw,prjquota".into()],
        };
        assert_eq!(
            block_device_entry(Path::new("/data/ownerfs"), Some(&backed)).unwrap(),
            PathBuf::from("/dev/vda1")
        );

        // 没有任何挂载覆盖该路径：同样按环境不支持拒绝。
        let error = block_device_entry(Path::new("/nowhere"), None).unwrap_err();
        assert_eq!(error.code(), afs_error::IO_QUOTA_NOT_SUPPORTED);
    }

    /// 本次修复的核心判据：卷有 `quota,project` 特性、但挂载没带 `prjquota`
    /// 时必须 fail-closed。
    ///
    /// 这种卷上 `FS_IOC_FSSETXATTR` 打标成功、`Q_SETQUOTA` 返回 0、
    /// `Q_GETQUOTA` 还能读回请求的限额（真机实证），所以门禁的"set + 读回
    /// 自证"全通过而内核根本不记账——写入完全不受限。唯一可用的判据是挂载
    /// 选项，因此这里必须给出 NOT_SUPPORTED，而不是放行。
    #[test]
    fn block_device_entry_requires_the_prjquota_mount_option() {
        let unmounted_quota = MountEntry {
            mount_point: PathBuf::from("/data"),
            device: PathBuf::from("/dev/vdb1"),
            // /proc/mounts 在未启用配额时只有 rw,relatime。
            options: vec!["rw,relatime".into(), "rw".into()],
        };
        let error =
            block_device_entry(Path::new("/data/ownerfs"), Some(&unmounted_quota)).unwrap_err();
        assert_eq!(
            error.code(),
            afs_error::IO_QUOTA_NOT_SUPPORTED,
            "a volume with the quota feature but without prjquota must fail closed: {error}"
        );
        assert!(
            error.to_string().contains("prjquota"),
            "the error must name the missing mount option: {error}"
        );
    }

    /// 摘账判定矩阵：唯一正向证据是目录号等于本代次派生值；有权威记录
    /// （Ours）时外部号说明归属被人改过，必须失败关闭；无记录（Maybe）
    /// 时外部号原样不动，删除继续。
    #[test]
    fn release_plan_separates_foreign_ids_from_tampered_ones() {
        use ReleaseClaim::{Maybe, Ours};
        let ours = 100_313u32;
        let foreign = 197_431u32;
        // 目录号就是本代次派生值：有没有记录都回收。
        assert_eq!(plan_release(ours, true, ours, Ours), ReleasePlan::Release);
        assert_eq!(plan_release(ours, true, ours, Maybe), ReleasePlan::Release);
        // 外部号：无记录 → 原样不动；有记录 → 我们的号被改了，失败关闭。
        assert_eq!(plan_release(foreign, true, ours, Maybe), ReleasePlan::Leave);
        assert_eq!(
            plan_release(foreign, true, ours, Ours),
            ReleasePlan::Conflict
        );
        // 未打标：有记录说明归属剥过、账目可能还在 → 只清账。
        assert_eq!(plan_release(0, false, ours, Ours), ReleasePlan::ClearLimit);
        assert_eq!(plan_release(0, false, ours, Maybe), ReleasePlan::Leave);
        // 只有继承位、没有号：本实现的半打标状态，有记录时连位一起剥；
        // 没有记录则不动外部目录。
        assert_eq!(plan_release(0, true, ours, Ours), ReleasePlan::Release);
        assert_eq!(plan_release(0, true, ours, Maybe), ReleasePlan::Leave);
    }

    /// 普通临时目录没有 project 打标：无记录时摘账什么都不做，也不能失败
    /// ——默认部署（配额关闭）下每个 workspace 的删除都会走到这里。
    #[test]
    fn release_quota_leaves_an_unlabelled_directory_alone() {
        let temp = tempfile::tempdir().unwrap();
        assert_eq!(
            release_quota(temp.path(), 100_000, ReleaseClaim::Maybe).unwrap(),
            ReleaseOutcome::Unlabelled
        );
        // 有记录时只补清账目；本机没有 prjquota，清账失败只告警，不影响删除。
        assert_eq!(
            release_quota(temp.path(), 100_000, ReleaseClaim::Ours).unwrap(),
            ReleaseOutcome::LimitCleared
        );
        assert!(temp.path().exists());
    }
}
