//! 同目录持久改名（durable rename）的真实文件系统测试。
//!
//! 用例经公开入口发布真实文件，并独立观察名称和内容。异常重启后的恢复另行验证。
//! Linux 的临时目录需要位于符合支持条件的 ext4，`/dev/shm` 用于 tmpfs 拒绝用例。
//! Linux 权限用例以无法绕过目录权限检查的普通用户运行。
//! Windows 的临时目录需要位于本地 NTFS。

#![cfg(any(target_os = "linux", windows))]

use std::ffi::OsStr;
use std::path::{Path, PathBuf};

use futures_lite::future::block_on;
use pi_async_fs::{
    DurableRenameFailure, FileAccessMode, FileFlushMode, FileIo, FileNamespace,
    LocalFileNamespace, RenameCommitEvidence,
};
use pi_result::ErrorKind;

// 通过公开文件接口准备已刷新的内容，开始发布前释放原文件资源。
fn write_synced(namespace: &LocalFileNamespace, path: &PathBuf, contents: &[u8]) {
    block_on(async {
        let mut file = namespace.create_new(path, FileAccessMode::Append)
            .await
            .expect("create source file");
        file.append(contents).await.expect("append source content");
        file.flush(FileFlushMode::DataAndMetadata)
            .await
            .expect("sync source file");
    });
}

// 同时检查错误分类和名称尚未由本次操作移动的证据。
fn assert_rejected(failure: DurableRenameFailure, kind: ErrorKind) {
    assert_eq!(failure.error().current_context(), &kind);
    assert_eq!(failure.commit_evidence(), &RenameCommitEvidence::NotRenamedByOperation);
}

#[test]
// 同步内容后发布，核对旧名消失、新名完整且与原文件仍为同一对象。
fn test_publishes_synced_content_under_the_new_name() {
    let temporary = tempfile::tempdir().expect("real test directory");
    let namespace = LocalFileNamespace::new();
    let source = temporary.path().join("C.tmp");
    let target = temporary.path().join("C.log");
    let witness = temporary.path().join("same-object");
    write_synced(&namespace, &source, b"sealed payload");
    std::fs::hard_link(&source, &witness).expect("keep an independent identity witness");

    block_on(namespace.rename_durable(temporary.path(), OsStr::new("C.tmp"), OsStr::new("C.log")))
        .expect("publish the synced file");

    assert_eq!(std::fs::symlink_metadata(&source).unwrap_err().kind(), std::io::ErrorKind::NotFound);
    assert_eq!(std::fs::read(&target).expect("published content"), b"sealed payload");
    // 经原别名观察新名写入，独立证明保留文件身份，而非复制了内容。
    std::fs::write(&target, b"identity check after publication").expect("write through new name");
    assert_eq!(std::fs::read(&witness).expect("same file through alias"), b"identity check after publication");
}

#[test]
// 普通文件、目录和同对象硬链接若已占用目标名，失败后两个名称的绑定均保持。
fn test_rejects_existing_targets_and_keeps_both_names() {
    let temporary = tempfile::tempdir().expect("real test directory");
    let root = temporary.path();
    let namespace = LocalFileNamespace::new();
    let source = root.join("source");
    write_synced(&namespace, &source, b"source payload");
    std::fs::write(root.join("occupied"), b"unrelated payload").expect("occupied target");
    std::fs::create_dir(root.join("directory")).expect("directory target");
    std::fs::hard_link(&source, root.join("alias")).expect("existing hard-link target");

    for target in ["occupied", "directory", "alias"] {
        let failure = block_on(namespace.rename_durable(root, OsStr::new("source"), OsStr::new(target)))
            .expect_err("every existing directory entry wins");
        assert_rejected(failure, ErrorKind::AlreadyExists);
        assert_eq!(std::fs::read(&source).unwrap(), b"source payload");
    }
    assert_eq!(std::fs::read(root.join("occupied")).unwrap(), b"unrelated payload");
    assert!(root.join("directory").is_dir());
    assert_eq!(std::fs::read(root.join("alias")).unwrap(), b"source payload");
}

#[test]
// 两个名称逐项检查，不允许空值、路径越界或 NUL，更不能把同名当作成功。
fn test_rejects_invalid_directory_and_leaf_inputs_before_publication() {
    let temporary = tempfile::tempdir().expect("real test directory");
    let root = temporary.path();
    let namespace = LocalFileNamespace::new();
    let source = OsStr::new("source");
    let target = OsStr::new("target");
    write_synced(&namespace, &root.join(source), b"source payload");

    for invalid in ["", ".", "..", "a/b", "/absolute", "bad\0name"] {
        let invalid = OsStr::new(invalid);
        for (from, to) in [(invalid, target), (source, invalid)] {
            let failure = block_on(namespace.rename_durable(root, from, to)).expect_err("invalid leaf");
            assert_rejected(failure, ErrorKind::InvalidInput);
        }
    }
    let same = block_on(namespace.rename_durable(root, source, source)).expect_err("same leaf");
    assert_rejected(same, ErrorKind::InvalidInput);
    let empty = block_on(namespace.rename_durable(Path::new(""), source, target))
        .expect_err("empty shared directory");
    assert_rejected(empty, ErrorKind::InvalidInput);
    let file = block_on(namespace.rename_durable(&root.join(source), source, target))
        .expect_err("directory parameter is a regular file");
    assert_rejected(file, ErrorKind::InvalidInput);
    let missing = block_on(namespace.rename_durable(&root.join("missing"), source, target))
        .expect_err("missing shared directory");
    assert_rejected(missing, ErrorKind::NotFound);
    assert_eq!(std::fs::read(root.join(source)).unwrap(), b"source payload");
    assert_eq!(std::fs::read_dir(root).unwrap().count(), 1);
}

#[test]
// 丢弃从未轮询的 Future 不影响文件。实际轮询观察缺失或后来出现的源。
fn test_is_lazy_and_observes_source_on_first_poll() {
    let temporary = tempfile::tempdir().expect("real test directory");
    let root = temporary.path();
    let namespace = LocalFileNamespace::new();
    let source = OsStr::new("source");
    let target = OsStr::new("target");

    let absent = block_on(namespace.rename_durable(root, source, target)).expect_err("missing source");
    let (report, evidence) = absent.into_parts();
    assert_eq!(report.current_context(), &ErrorKind::NotFound);
    assert_eq!(evidence, RenameCommitEvidence::NotRenamedByOperation);
    assert_eq!(report.downcast_ref::<std::io::Error>().unwrap().kind(), std::io::ErrorKind::NotFound);

    let pending = namespace.rename_durable(root, source, target);
    write_synced(&namespace, &root.join(source), b"prepared after constructing the future");
    drop(namespace.rename_durable(root, source, target));
    assert!(root.join(source).exists());
    assert!(!root.join(target).exists());
    block_on(pending).expect("publish file seen at first poll");
    assert_eq!(std::fs::read(root.join(target)).unwrap(), b"prepared after constructing the future");
}

#[test]
// 对同一空目标的两项真实发布只有一个能完成，失败方的内容仍由其原名取得。
fn test_concurrent_sources_produce_one_complete_winner() {
    let temporary = tempfile::tempdir().expect("real test directory");
    let root = temporary.path();
    let namespace = LocalFileNamespace::new();
    let first = OsStr::new("first");
    let second = OsStr::new("second");
    let target = OsStr::new("target");
    write_synced(&namespace, &root.join(first), b"first payload");
    write_synced(&namespace, &root.join(second), b"second payload");

    let (first_result, second_result) = block_on(futures_lite::future::zip(
        namespace.rename_durable(root, first, target),
        namespace.rename_durable(root, second, target),
    ));
    let (winner, loser, failure, winner_bytes, loser_bytes) = match (first_result, second_result) {
        (Ok(()), Err(failure)) => (first, second, failure, b"first payload".as_slice(), b"second payload".as_slice()),
        (Err(failure), Ok(())) => (second, first, failure, b"second payload".as_slice(), b"first payload".as_slice()),
        outcomes => panic!("exactly one publication must succeed: {outcomes:?}"),
    };
    assert!(matches!(failure.error().current_context(), ErrorKind::AlreadyExists | ErrorKind::Conflict));
    assert_eq!(failure.commit_evidence(), &RenameCommitEvidence::NotRenamedByOperation);
    assert!(!root.join(winner).exists());
    assert_eq!(std::fs::read(root.join(target)).unwrap(), winner_bytes);
    assert_eq!(std::fs::read(root.join(loser)).unwrap(), loser_bytes);
}

#[test]
// 同目录持久改名只处理普通文件。目录本身和其中的内容保持原样。
fn test_rejects_directory_source_without_changing_it() {
    let temporary = tempfile::tempdir().expect("real test directory");
    let root = temporary.path();
    std::fs::create_dir(root.join("source")).expect("directory as source");
    std::fs::write(root.join("source/child"), b"preserved").expect("directory child");
    let namespace = LocalFileNamespace::new();
    let failure = block_on(namespace.rename_durable(root, OsStr::new("source"), OsStr::new("target")))
        .expect_err("directory source is unsupported");
    assert_rejected(failure, ErrorKind::Unsupported);
    assert_eq!(std::fs::read(root.join("source/child")).unwrap(), b"preserved");
    assert!(!root.join("target").exists());
}

#[cfg(target_os = "linux")]
#[test]
// 目录可查但不可写时，真实改名因权限失败。原始 EACCES 和未改名证据均须保留。
fn test_linux_directory_write_permission_denial_proves_rename_did_not_commit() {
    use std::os::unix::fs::PermissionsExt;

    let temporary = tempfile::tempdir().expect("real ext4 test directory");
    let root = temporary.path();
    let namespace = LocalFileNamespace::new();
    let source = root.join("source");
    write_synced(&namespace, &source, b"preserved source");
    let original = std::fs::metadata(root).unwrap().permissions();
    std::fs::set_permissions(root, std::fs::Permissions::from_mode(0o500)).unwrap();
    let result = block_on(namespace.rename_durable(root, OsStr::new("source"), OsStr::new("target")));
    // 在断言之前恢复原权限，临时目录随后仍可清理。
    std::fs::set_permissions(root, original).unwrap();
    let failure = result.expect_err("the test requires a process without directory permission override");
    assert_eq!(failure.error().downcast_ref::<std::io::Error>().unwrap().raw_os_error(), Some(libc::EACCES));
    assert_rejected(failure, ErrorKind::PermissionDenied);
    assert_eq!(std::fs::read(source).unwrap(), b"preserved source");
    assert!(!root.join("target").exists());
}

#[cfg(target_os = "linux")]
#[test]
// 原生非 UTF-8 名称可以完整发布。符号链接源及挂载类型不满足时在改名前失败。
fn test_linux_keeps_native_bytes_and_rejects_symlink_sources_and_tmpfs() {
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::fs::symlink;

    let temporary = tempfile::tempdir().expect("real test directory");
    let root = temporary.path();
    let namespace = LocalFileNamespace::new();
    let source = OsStr::from_bytes(b"source-\xff");
    let target = OsStr::from_bytes(b"target-\xfe");
    write_synced(&namespace, &root.join(source), b"native name payload");
    symlink(source, root.join("link")).expect("source symlink");
    let failure = block_on(namespace.rename_durable(root, OsStr::new("link"), target))
        .expect_err("source symlink is unsupported");
    assert_rejected(failure, ErrorKind::Unsupported);
    assert_eq!(std::fs::read_link(root.join("link")).unwrap(), Path::new(source));
    assert!(!root.join(target).exists());
    block_on(namespace.rename_durable(root, source, target)).expect("opaque native names are valid");
    assert_eq!(std::fs::read(root.join(target)).unwrap(), b"native name payload");

    // 仅准备一个极小的真实 tmpfs 夹具，测试结束后立即清理。
    let unsupported = tempfile::tempdir_in("/dev/shm").expect("test needs a real tmpfs mount at /dev/shm");
    let from = unsupported.path().join("A");
    std::fs::write(&from, b"tmpfs").expect("prepare tmpfs source");
    let failure = block_on(namespace.rename_durable(unsupported.path(), OsStr::new("A"), OsStr::new("B")))
        .expect_err("tmpfs is outside the supported filesystem scope");
    assert_rejected(failure, ErrorKind::Unsupported);
    assert_eq!(std::fs::read(from).unwrap(), b"tmpfs");
    assert!(!unsupported.path().join("B").exists());
}

#[cfg(windows)]
#[test]
// NTFS 常规目录中的大小写别名必须保留，设备、数据流和归一化别名均拒绝。
fn test_windows_rejects_case_alias_and_ambiguous_native_names() {
    let temporary = tempfile::tempdir().expect("real test directory");
    let root = temporary.path();
    let namespace = LocalFileNamespace::new();
    let source = OsStr::new("C.tmp");
    write_synced(&namespace, &root.join(source), b"preserved");
    let alias = block_on(namespace.rename_durable(root, source, OsStr::new("c.TMP")))
        .expect_err("case alias already names the source");
    assert_eq!(alias.commit_evidence(), &RenameCommitEvidence::NotRenamedByOperation);

    for name in ["C:drive", "data:stream", "a\\b", "NUL.txt", "lpt².txt", "con .log", "child.", "child "] {
        let invalid = block_on(namespace.rename_durable(root, source, OsStr::new(name)))
            .expect_err("ambiguous Windows name");
        assert_rejected(invalid, ErrorKind::InvalidInput);
    }
    assert_eq!(std::fs::read(root.join(source)).unwrap(), b"preserved");
    assert_eq!(std::fs::read_dir(root).unwrap().next().unwrap().unwrap().file_name(), source);

    let target = OsStr::new("合并.log");
    block_on(namespace.rename_durable(root, source, target)).expect("valid native Unicode name");
    assert_eq!(std::fs::read(root.join(target)).unwrap(), b"preserved");
}
