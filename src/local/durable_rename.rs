// 持久改名（durable rename）的原生目录能力。
//
// 接收一个共同目录和两个单级原生名字。目录资源从识别文件系统开始持续持有到
// 改名完成，平台层只向编排提供只读身份和操作出口。公开调用与资源保持由本地
// 文件命名空间负责。对应的行为验证入口为 tests/local_rename_durable.rs。

use std::ffi::OsStr;
use std::fs::File;
use std::io;
use std::path::{Path, PathBuf};

use pi_result::{ClassifyErrorKind, ErrorKind, InteropResultExt};
use pi_result::error_stack::Report;

use crate::file_identity::StableFileIdentity;
use crate::rename::{DurableRenameFailure, RenameCommitEvidence};

#[cfg(target_os = "linux")]
use linux as platform;
#[cfg(windows)]
use windows as platform;

// Linux 目录描述符承载相对查找和同步，Windows 目录句柄用于确认实际卷与导出
// 绝对路径。两边的路径和身份都来自本次取得的实际目录。
pub(super) struct Directory {
    #[cfg_attr(windows, allow(dead_code, reason = "the open handle keeps the folder alive"))]
    file: File,
    path: PathBuf,
    identity: StableFileIdentity,
    #[cfg(windows)]
    case_sensitive: bool,
}

pub(super) fn validate_names(
    source_name: &OsStr,
    destination_name: &OsStr,
) -> pi_result::Result<()> {
    if source_name == destination_name
        || !platform::valid_leaf(source_name)
        || !platform::valid_leaf(destination_name)
    {
        return Err(Report::new(ErrorKind::InvalidInput));
    }
    Ok(())
}

impl Directory {
    pub(super) fn open(directory: &Path) -> pi_result::Result<Self> {
        if directory.as_os_str().is_empty() {
            return Err(Report::new(ErrorKind::InvalidInput));
        }
        let path = std::path::absolute(directory).into_classified_error()?;
        platform::open(path)
    }

    pub(super) fn identity(&self) -> &StableFileIdentity {
        &self.identity
    }

    pub(super) fn path(&self) -> &Path {
        &self.path
    }

    #[cfg(windows)]
    pub(super) fn case_sensitive(&self) -> bool {
        self.case_sensitive
    }

    pub(super) fn verify_identity(&self) -> pi_result::Result<()> {
        if platform::path_identity(&self.path)? != self.identity {
            return Err(Report::new(ErrorKind::Conflict));
        }
        Ok(())
    }

    // Linux 从同一目录描述符完成改名及同步。NTFS 的写穿源句柄提交
    // 使用同一目录导出的卷绝对路径。提交点后的错误保留已掌握的证据。
    pub(super) fn rename(
        &self,
        source_name: &OsStr,
        destination_name: &OsStr,
    ) -> pi_result::RawResult<(), DurableRenameFailure> {
        platform::rename(self, source_name, destination_name)
    }
}

// 平台拒绝和原生 I/O 错误均保留原来的提交证据。原生错误继续保留具体原因。
fn rejected(kind: ErrorKind) -> DurableRenameFailure {
    DurableRenameFailure::new(Report::new(kind), RenameCommitEvidence::NotRenamedByOperation)
}

fn io_failure(error: io::Error, evidence: RenameCommitEvidence) -> DurableRenameFailure {
    let report = Err::<(), _>(error)
        .into_error_by(|error| match error.kind() {
            io::ErrorKind::Unsupported | io::ErrorKind::CrossesDevices => ErrorKind::Unsupported,
            io::ErrorKind::NotADirectory => ErrorKind::InvalidInput,
            _ => error.classify_error_kind(),
        })
        .expect_err("an explicit I/O error cannot become success");
    DurableRenameFailure::new(report, evidence)
}

#[cfg(target_os = "linux")]
mod linux {
    use std::io::{BufRead, BufReader};
    use std::os::fd::AsRawFd;
    use std::os::unix::ffi::OsStrExt;

    use rustix::fs::{self, AtFlags, FileType, Mode, OFlags, RenameFlags};
    use rustix::io::Errno;

    use super::*;
    use crate::file_identity_query::identity_from_metadata;

    pub(super) fn valid_leaf(name: &OsStr) -> bool {
        let bytes = name.as_bytes();
        !matches!(bytes, b"" | b"." | b"..")
            && !bytes.iter().any(|&byte| matches!(byte, b'/' | 0))
    }

    pub(super) fn open(path: PathBuf) -> pi_result::Result<Directory> {
        let file = File::from(fs::open(
            &path,
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC,
            Mode::empty(),
        )
        .map_err(io::Error::from)
        .into_error_by(|error| match error.kind() {
            io::ErrorKind::NotADirectory => ErrorKind::InvalidInput,
            _ => error.classify_error_kind(),
        })?);
        let identity = identity_from_metadata(&file.metadata().into_classified_error()?)?;
        require_supported_mount(&file)?;
        Ok(Directory { file, path, identity })
    }

    pub(super) fn path_identity(path: &Path) -> pi_result::Result<StableFileIdentity> {
        identity_from_metadata(&std::fs::metadata(path).into_classified_error()?)
    }

    fn mount_error_kind(error: &io::Error) -> ErrorKind {
        match error.kind() {
            io::ErrorKind::NotFound | io::ErrorKind::Unsupported => ErrorKind::Unsupported,
            _ => error.classify_error_kind(),
        }
    }

    // 获取实际打开的挂载编号（mount ID），避免按路径文字或设备号猜测。
    fn mount_id(file: &File) -> pi_result::Result<Vec<u8>> {
        let file = File::open(format!("/proc/self/fdinfo/{}", file.as_raw_fd()))
            .into_error_by(mount_error_kind)?;
        for line in BufReader::new(file).split(b'\n') {
            let line = line.into_error_by(mount_error_kind)?;
            if let Some(value) = line.strip_prefix(b"mnt_id:") {
                let id = value.trim_ascii();
                if !id.is_empty() && id.iter().all(u8::is_ascii_digit) {
                    return Ok(id.to_vec());
                }
                break;
            }
        }
        Err(Report::new(ErrorKind::Unsupported))
    }

    fn require_supported_mount(directory: &File) -> pi_result::Result<()> {
        let id = mount_id(directory)?;
        let mountinfo = File::open("/proc/self/mountinfo").into_error_by(mount_error_kind)?;
        for line in BufReader::new(mountinfo).split(b'\n') {
            let line = line.into_error_by(mount_error_kind)?;
            // 内核在路径字段内转义空白。按原始字节读行也能处理非 UTF-8 挂载点。
            let mut fields = line.split(|&byte| byte == b' ');
            if fields.next() != Some(id.as_slice()) {
                continue;
            }
            let Some(mount_options) = fields.nth(4) else { break };
            if fields.by_ref().find(|field| *field == b"-").is_none()
                || fields.next() != Some(b"ext4")
            {
                break;
            }
            let Some(super_options) = fields.nth(1) else { break };
            let mut options = [mount_options, super_options]
                .into_iter()
                .flat_map(|options| options.split(|&byte| byte == b','));
            if options.any(|option| {
                matches!(option, b"nobarrier" | b"barrier=0" | b"noload" | b"norecovery")
            }) {
                break;
            }
            return Ok(());
        }
        Err(Report::new(ErrorKind::Unsupported))
    }

    pub(super) fn rename(
        directory: &Directory,
        source_name: &OsStr,
        destination_name: &OsStr,
    ) -> pi_result::RawResult<(), DurableRenameFailure> {
        let source = fs::statat(&directory.file, source_name, AtFlags::SYMLINK_NOFOLLOW)
            .map_err(|error| io_failure(error.into(), RenameCommitEvidence::NotRenamedByOperation))?;
        if FileType::from_raw_mode(source.st_mode) != FileType::RegularFile {
            return Err(rejected(ErrorKind::Unsupported));
        }
        match fs::statat(&directory.file, destination_name, AtFlags::SYMLINK_NOFOLLOW) {
            Ok(_) => return Err(rejected(ErrorKind::AlreadyExists)),
            Err(Errno::NOENT) => {}
            Err(error) => {
                return Err(io_failure(error.into(), RenameCommitEvidence::NotRenamedByOperation));
            }
        }

        // 目标检查无法裁决随后发生的竞争。不替换条件由原子改名请求执行。
        let renamed = fs::renameat_with(
            &directory.file,
            source_name,
            &directory.file,
            destination_name,
            RenameFlags::NOREPLACE,
        );
        confirm_rename(&directory.file, renamed)
    }

    // 进入本函数时原生请求已经返回。目录访问检查发生在文件系统改名之前，
    // EACCES 属于明确拒绝。其他无法确定提交点的原生错误保留未知证据。
    fn confirm_rename(file: &File, renamed: rustix::io::Result<()>)
        -> pi_result::RawResult<(), DurableRenameFailure>
    {
        renamed.map_err(|error| {
            let evidence = match error {
                Errno::ACCESS | Errno::EXIST | Errno::NOENT
                | Errno::NOSYS | Errno::OPNOTSUPP | Errno::XDEV => {
                    RenameCommitEvidence::NotRenamedByOperation
                }
                _ => RenameCommitEvidence::Unknown,
            };
            io_failure(error.into(), evidence)
        })?;

        // 改名已提交。即使随后同步失败，也得交回改名发生过的证据。
        fs::fsync(file).map_err(|error| io_failure(error.into(), RenameCommitEvidence::RenamedByOperation))
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        // 只改变目录描述符权限。真实改名可成功，但在 O_PATH 描述符上同步会失败。
        fn test_real_rename_retains_committed_evidence_when_directory_sync_fails() {
            let temporary = tempfile::tempdir().expect("real ext4 directory");
            let path = temporary.path();
            let source = OsStr::new("source");
            let target = OsStr::new("target");
            std::fs::write(path.join(source), b"payload").unwrap();
            let mut directory = Directory::open(path).expect("supported directory");
            directory.file = File::from(fs::open(
                path, OFlags::PATH | OFlags::DIRECTORY | OFlags::CLOEXEC, Mode::empty(),
            ).expect("native descriptor that allows lookup without sync"));

            let failure = directory.rename(source, target).expect_err("native directory sync fails");
            let (report, evidence) = failure.into_parts();
            assert_eq!(evidence, RenameCommitEvidence::RenamedByOperation);
            assert_eq!(report.downcast_ref::<io::Error>().unwrap().raw_os_error(), Some(libc::EBADF));
            assert!(!path.join(source).exists());
            assert_eq!(std::fs::read(path.join(target)).unwrap(), b"payload");
        }

        #[test]
        // 在原生完成边界输入不确定的系统错误，核对生产映射保留诊断与未知证据。
        fn test_ambiguous_native_completion_retains_unknown_evidence() {
            let temporary = tempfile::tempdir().expect("real ext4 directory");
            let directory = Directory::open(temporary.path()).expect("supported directory");
            let failure = confirm_rename(&directory.file, Err(Errno::IO))
                .expect_err("an I/O failure does not certify that rename was rejected");
            assert_eq!(failure.commit_evidence(), &RenameCommitEvidence::Unknown);
            assert_eq!(failure.error().downcast_ref::<io::Error>().unwrap().raw_os_error(), Some(libc::EIO));
        }
    }
}

#[cfg(windows)]
mod windows {
    use std::ffi::OsString;
    use std::fs::OpenOptions;
    use std::mem::size_of;
    use std::os::windows::ffi::{OsStrExt, OsStringExt};
    use std::os::windows::fs::{MetadataExt, OpenOptionsExt};
    use std::os::windows::io::{AsHandle, AsRawHandle};
    use std::ptr;

    use windows_sys::Win32::Foundation::{
        ERROR_ALREADY_EXISTS, ERROR_FILE_EXISTS, ERROR_INVALID_FUNCTION, ERROR_INVALID_PARAMETER,
        ERROR_NOT_SAME_DEVICE, ERROR_NOT_SUPPORTED, ERROR_PATH_NOT_FOUND,
    };
    use windows_sys::Win32::Storage::FileSystem::{
        DELETE, FILE_ATTRIBUTE_REPARSE_POINT, FILE_CASE_SENSITIVE_INFO, FILE_FLAG_BACKUP_SEMANTICS,
        FILE_FLAG_NO_BUFFERING, FILE_FLAG_OPEN_REPARSE_POINT, FILE_FLAG_WRITE_THROUGH,
        FILE_READ_ATTRIBUTES, FILE_RENAME_INFO, FILE_TRAVERSE, FileCaseSensitiveInfo, FileRenameInfo,
        GetFileInformationByHandleEx, GetFinalPathNameByHandleW, GetVolumeInformationByHandleW,
        SetFileInformationByHandle, VOLUME_NAME_GUID,
    };
    use windows_sys::Win32::System::SystemServices::FILE_CS_FLAG_CASE_SENSITIVE_DIR;

    use super::*;
    use crate::file_identity_query::identity_from_handle;

    fn equals_ascii(units: &[u16], ascii: &[u8]) -> bool {
        units.len() == ascii.len()
            && units.iter().zip(ascii).all(|(&unit, byte)| {
                u8::try_from(unit).is_ok_and(|unit| unit.eq_ignore_ascii_case(byte))
            })
    }

    pub(super) fn valid_leaf(name: &OsStr) -> bool {
        let units = name.encode_wide().collect::<Vec<_>>();
        if units.is_empty() || matches!(units.last(), Some(0x20 | 0x2e))
            || units.iter().any(|&unit| {
                unit < 0x20 || u8::try_from(unit).is_ok_and(|byte| b"<>:\"/\\|?*".contains(&byte))
            })
        {
            return false;
        }

        // Windows 设备名即使带扩展名也保留。扩展名前的空格不能绕开检查。
        let stem = units.split(|&unit| unit == u16::from(b'.')).next().unwrap_or_default();
        let stem_length = stem.iter().rposition(|&unit| unit != u16::from(b' '))
            .map_or(0, |position| position + 1);
        let stem = &stem[..stem_length];
        let reserved = ["CON", "PRN", "AUX", "NUL", "CONIN$", "CONOUT$"]
            .iter().any(|device| equals_ascii(stem, device.as_bytes()));
        let serial_device = if let [prefix @ .., suffix] = stem {
            matches!(suffix, 0x31..=0x39 | 0x00b9 | 0x00b2 | 0x00b3)
                && (equals_ascii(prefix, b"COM") || equals_ascii(prefix, b"LPT"))
        } else {
            false
        };
        !reserved && !serial_device
    }

    fn open_directory(path: &Path) -> pi_result::Result<File> {
        let file = OpenOptions::new()
            .access_mode(FILE_READ_ATTRIBUTES | FILE_TRAVERSE)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
            .open(path)
            .into_classified_error()?;
        if !file.metadata().into_classified_error()?.is_dir() {
            return Err(Report::new(ErrorKind::InvalidInput));
        }
        Ok(file)
    }

    pub(super) fn open(path: PathBuf) -> pi_result::Result<Directory> {
        let file = open_directory(&path)?;
        let path = local_ntfs_path(&file)?;
        let identity = identity_from_handle(file.as_handle())?;
        let case_sensitive = directory_case_sensitive(&file)?;
        Ok(Directory { file, path, identity, case_sensitive })
    }

    pub(super) fn path_identity(path: &Path) -> pi_result::Result<StableFileIdentity> {
        let file = open_directory(path)?;
        identity_from_handle(file.as_handle())
    }

    fn capability_error_kind(error: &io::Error) -> ErrorKind {
        match error.raw_os_error().map(|code| code as u32) {
            Some(ERROR_INVALID_FUNCTION | ERROR_NOT_SUPPORTED | ERROR_INVALID_PARAMETER) => {
                ErrorKind::Unsupported
            }
            _ => error.classify_error_kind(),
        }
    }

    fn local_ntfs_path(file: &File) -> pi_result::Result<PathBuf> {
        let mut filesystem = [0_u16; 32];
        // SAFETY: 文件由调用者持有，系统只向正确对齐的文件系统名称缓冲区写入。
        // 其它输出参数均是允许为空且不读取的可选结果。
        let succeeded = unsafe {
            GetVolumeInformationByHandleW(
                file.as_raw_handle(), ptr::null_mut(), 0, ptr::null_mut(),
                ptr::null_mut(), ptr::null_mut(), filesystem.as_mut_ptr(), filesystem.len() as u32,
            )
        };
        if succeeded == 0 {
            return Err(io::Error::last_os_error()).into_error_by(capability_error_kind);
        }
        let ntfs = [b'N' as u16, b'T' as u16, b'F' as u16, b'S' as u16, 0];
        if !filesystem.starts_with(&ntfs) {
            return Err(Report::new(ErrorKind::Unsupported));
        }

        // 卷 GUID（volume GUID）把路径固定到实际本地卷。远端路径没有这种卷名。
        let mut units = vec![0_u16; 260];
        loop {
            // SAFETY: 目录保持打开。输出长度与可写 UTF-16 缓冲区一致，系统不保留该指针。
            let length = unsafe {
                GetFinalPathNameByHandleW(
                    file.as_raw_handle(), units.as_mut_ptr(), units.len() as u32, VOLUME_NAME_GUID,
                )
            };
            if length == 0 {
                return Err(io::Error::last_os_error()).into_error_by(|error| {
                    // 已持有目录时，找不到卷路径表示缺少本地卷绑定证据。
                    if error.raw_os_error() == Some(ERROR_PATH_NOT_FOUND as i32) {
                        ErrorKind::Unsupported
                    } else {
                        capability_error_kind(error)
                    }
                });
            }
            if (length as usize) < units.len() {
                units.truncate(length as usize);
                let prefix = r"\\?\Volume{".encode_utf16();
                if !units.iter().copied().take(prefix.clone().count()).eq(prefix) {
                    return Err(Report::new(ErrorKind::Unsupported));
                }
                return Ok(PathBuf::from(OsString::from_wide(&units)));
            }
            // 原生路径长度上限以 UTF-16 单元计算。更长的返回值不能作为路径证据。
            if length > 32_768 {
                return Err(Report::new(ErrorKind::Unsupported));
            }
            units.resize(length as usize + 1, 0);
        }
    }

    fn directory_case_sensitive(file: &File) -> pi_result::Result<bool> {
        let mut information = FILE_CASE_SENSITIVE_INFO::default();
        // SAFETY: 目录存活，输出结构可写、对齐且大小与查询类型一致。
        let succeeded = unsafe {
            GetFileInformationByHandleEx(
                file.as_raw_handle(), FileCaseSensitiveInfo,
                (&mut information as *mut FILE_CASE_SENSITIVE_INFO).cast(),
                size_of::<FILE_CASE_SENSITIVE_INFO>() as u32,
            )
        };
        if succeeded != 0 {
            return Ok(information.Flags & FILE_CS_FLAG_CASE_SENSITIVE_DIR != 0);
        }
        let error = io::Error::last_os_error();
        match error.raw_os_error().map(|code| code as u32) {
            // 与既有条目预约采用同一兼容规则。这些系统不支持逐目录大小写设置。
            Some(ERROR_INVALID_FUNCTION | ERROR_NOT_SUPPORTED | ERROR_INVALID_PARAMETER) => Ok(false),
            _ => Err(error).into_classified_error(),
        }
    }

    fn is_regular_file(metadata: &std::fs::Metadata) -> bool {
        metadata.is_file() && (metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT) == 0
    }

    pub(super) fn rename(
        directory: &Directory,
        source_name: &OsStr,
        destination_name: &OsStr,
    ) -> pi_result::RawResult<(), DurableRenameFailure> {
        let source = directory.path.join(source_name);
        let destination = directory.path.join(destination_name);
        let uncommitted = |error| io_failure(error, RenameCommitEvidence::NotRenamedByOperation);

        // 无需以目录可用的权限打开非普通源。取得源句柄后再核对实际操作的对象。
        if !is_regular_file(&std::fs::symlink_metadata(&source).map_err(uncommitted)?) {
            return Err(rejected(ErrorKind::Unsupported));
        }
        let source_file = OpenOptions::new()
            .access_mode(DELETE | FILE_READ_ATTRIBUTES)
            .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT | FILE_FLAG_WRITE_THROUGH | FILE_FLAG_NO_BUFFERING)
            .open(source)
            .map_err(uncommitted)?;
        if !is_regular_file(&source_file.metadata().map_err(uncommitted)?) {
            return Err(rejected(ErrorKind::Unsupported));
        }

        // 同文件的现有硬链接（hard link）也是碰撞。Windows 的改名标志单独无法
        // 拒绝所有这种别名。已确认的调用约定禁止在检查和请求之间新建同文件别名。
        match std::fs::symlink_metadata(&destination) {
            Ok(_) => return Err(rejected(ErrorKind::AlreadyExists)),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(uncommitted(error)),
        }
        submit_rename(&source_file, &destination)
    }

    // 写穿源句柄（write-through source handle）保持存活。只有系统成功返回才确认。
    fn submit_rename(file: &File, destination: &Path) -> pi_result::RawResult<(), DurableRenameFailure> {
        let name = destination.as_os_str().encode_wide().collect::<Vec<_>>();
        let invalid = || rejected(ErrorKind::InvalidInput);
        let name_bytes = name.len().checked_mul(size_of::<u16>())
            .and_then(|size| u32::try_from(size).ok()).ok_or_else(invalid)?;
        let size = size_of::<FILE_RENAME_INFO>()
            .checked_add(name_bytes as usize).ok_or_else(invalid)?;
        let info_bytes = u32::try_from(size).map_err(|_| invalid())?;
        let mut buffer = vec![0_usize; size.div_ceil(size_of::<usize>())];
        let info = buffer.as_mut_ptr().cast::<FILE_RENAME_INFO>();

        // SAFETY: 按 usize 对齐的缓冲区覆盖完整头部和 UTF-16 名称。名称和头部
        // 写入范围均在分配内，指针只用于本次同步请求。尺寸已检查可用 u32 表示。
        // 源句柄在调用期间存活。空 RootDirectory 与卷绝对目标路径成对使用。
        let succeeded = unsafe {
            (*info).Anonymous.ReplaceIfExists = false;
            (*info).RootDirectory = ptr::null_mut();
            (*info).FileNameLength = name_bytes;
            ptr::copy_nonoverlapping(name.as_ptr(), ptr::addr_of_mut!((*info).FileName).cast(), name.len());
            SetFileInformationByHandle(file.as_raw_handle(), FileRenameInfo, info.cast(), info_bytes)
        };
        if succeeded != 0 {
            return Ok(());
        }
        let error = io::Error::last_os_error();
        // 目标冲突在名称切换前裁决。其他不明失败可能发生在写穿确认期间。
        let evidence = match error.raw_os_error().map(|code| code as u32) {
            Some(ERROR_FILE_EXISTS | ERROR_ALREADY_EXISTS | ERROR_NOT_SAME_DEVICE) => {
                RenameCommitEvidence::NotRenamedByOperation
            }
            _ => RenameCommitEvidence::Unknown,
        };
        Err(io_failure(error, evidence))
    }
}
