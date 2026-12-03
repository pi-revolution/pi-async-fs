//! 验证持久改名（durable rename）在容量达到上限和取消等待时的真实结果。
//!
//! 本测试单独运行于一个进程，因为它会配置进程级阻塞容量和工作目录。
//! Linux 的临时目录需要位于符合支持条件的 ext4，Windows 则需要本地 NTFS。

#![cfg(any(target_os = "linux", windows))]

use std::ffi::OsStr;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::mpsc;
use std::time::Duration;

use futures_lite::future::{block_on, poll_once};
use pi_async_fs::{LocalFileNamespace, RenameCommitEvidence, set_local_blocking_capacity};
use pi_result::ErrorKind;

// 测试只在自己的进程修改工作目录。发生断言失败时也先退出它，再清理目录。
struct RestoreCurrentDirectory(PathBuf);

impl Drop for RestoreCurrentDirectory {
    fn drop(&mut self) {
        std::env::set_current_dir(&self.0).expect("restore test process current directory");
    }
}

#[test]
// 用独立工作项占住一个线程，精确区分未准入、排队、取消等待和真实完成。
fn test_cancelled_wait_keeps_queued_publication_and_its_capacity_until_completion() {
    let temporary = tempfile::tempdir().expect("real test directory");
    let root = temporary.path();
    let first = OsStr::new("first.tmp");
    let first_target = OsStr::new("first.log");
    let second = OsStr::new("second.tmp");
    let second_target = OsStr::new("second.log");

    // 夹具只准备内容。实际改名、容量与取消逻辑都来自生产接口。
    for (leaf, bytes) in [(first, b"first".as_slice()), (second, b"second".as_slice())] {
        let path = root.join(leaf);
        std::fs::write(&path, bytes).unwrap();
        std::fs::OpenOptions::new().write(true).open(path).unwrap().sync_all().unwrap();
    }
    let single = NonZeroUsize::new(1).unwrap();
    set_local_blocking_capacity(single).expect("one admitted library operation");
    blocking::set_max_blocking_threads(single);
    let (started_sender, started_receiver) = mpsc::sync_channel(1);
    let (release_sender, release_receiver) = mpsc::sync_channel(1);
    let parking_work = blocking::unblock(move || {
        started_sender.send(()).unwrap();
        release_receiver.recv_timeout(Duration::from_secs(10)).expect("release the parked worker");
    });
    started_receiver.recv_timeout(Duration::from_secs(10)).expect("park the only worker");

    let namespace = LocalFileNamespace::new();
    let mut first_wait = Box::pin(namespace.rename_durable(root, first, first_target));
    assert!(block_on(poll_once(first_wait.as_mut())).is_none());
    drop(first_wait);
    let rejected = block_on(poll_once(namespace.rename_durable(root, second, second_target)))
        .expect("saturation returns without waiting for a worker")
        .expect_err("cancelled waiter must not release queued operation capacity");
    assert_eq!(rejected.error().current_context(), &ErrorKind::ResourceExhausted);
    assert_eq!(rejected.commit_evidence(), &RenameCommitEvidence::NotRenamedByOperation);
    assert!(root.join(first).exists());
    assert!(root.join(second).exists());
    assert!(!root.join(first_target).exists());
    assert!(!root.join(second_target).exists());

    release_sender.send(()).unwrap();
    block_on(parking_work);
    // 以下同步标记在同一单线程队列排在已提交的改名之后。
    block_on(blocking::unblock(|| {}));
    assert!(!root.join(first).exists());
    assert_eq!(std::fs::read(root.join(first_target)).unwrap(), b"first");
    assert_eq!(std::fs::read(root.join(second)).unwrap(), b"second");
    assert!(!root.join(second_target).exists());

    let _restore = RestoreCurrentDirectory(std::env::current_dir().unwrap());
    std::env::set_current_dir(root).unwrap();
    block_on(namespace.rename_durable(Path::new("."), second, second_target))
        .expect("capacity is available after the completion, even without the first waiter");
    assert_eq!(std::fs::read(root.join(second_target)).unwrap(), b"second");
    assert!(!root.join(second).exists());
}
