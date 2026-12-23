//! R52: FUSE failure grading. Pins both the log grade per `op × errno` and the
//! errno handed to the kernel, which must stay exactly as before grading.

use super::reply::{FuseOp, errno_in, fuse_failure_grade, reply_errno};
use crate::error::FailureGrade::{self, Debug, Error as Fault, Warn};
use afs_error::{
    Error, ErrorCode, ErrorKind, IO_ALREADY_EXISTS, IO_CAPACITY, IO_CROSS_DEVICE,
    IO_DIRECTORY_NOT_EMPTY, IO_INTERRUPTED, IO_IS_DIRECTORY, IO_NAME_TOO_LONG, IO_NO_DATA,
    IO_NOT_DIRECTORY, IO_NOT_FOUND, IO_NOT_SUPPORTED, IO_OPERATION_NOT_PERMITTED, IO_OTHER,
    IO_PERMISSION_DENIED, IO_TIMEOUT, IO_TOO_MANY_SYMLINKS, IO_WOULD_BLOCK,
    NODE_OWNER_STALE_HANDLE, NODE_TRANSFER_CORRUPT_DATA, NODE_VFS_NOT_FOUND,
};

const ALL_OPS: [FuseOp; 28] = [
    FuseOp::Lookup,
    FuseOp::Getattr,
    FuseOp::Statfs,
    FuseOp::Setattr,
    FuseOp::Readlink,
    FuseOp::Mkdir,
    FuseOp::Unlink,
    FuseOp::Rmdir,
    FuseOp::Symlink,
    FuseOp::Rename,
    FuseOp::Link,
    FuseOp::Open,
    FuseOp::Read,
    FuseOp::Write,
    FuseOp::CopyFileRange,
    FuseOp::Flush,
    FuseOp::Release,
    FuseOp::Fsync,
    FuseOp::Opendir,
    FuseOp::Readdir,
    FuseOp::Releasedir,
    FuseOp::Fsyncdir,
    FuseOp::Create,
    FuseOp::Mknod,
    FuseOp::Getxattr,
    FuseOp::Listxattr,
    FuseOp::Setxattr,
    FuseOp::Removexattr,
];

fn coded(code: ErrorCode) -> Error {
    Error::coded(code, "graded")
}

fn kind(kind: ErrorKind) -> Error {
    Error::new(IO_OTHER, kind, "graded")
}

/// `(op, error, errno before R52, grade)`. The errno column is the snapshot of
/// the pre-R52 `reply::errno` (log + `crate::error::errno`).
fn cases() -> Vec<(FuseOp, Error, i32, FailureGrade)> {
    use FuseOp::*;
    vec![
        // ENOENT answers a namespace question.
        (Lookup, coded(NODE_VFS_NOT_FOUND), libc::ENOENT, Debug),
        (Getattr, coded(IO_NOT_FOUND), libc::ENOENT, Debug),
        (Setattr, coded(IO_NOT_FOUND), libc::ENOENT, Debug),
        (Readlink, coded(IO_NOT_FOUND), libc::ENOENT, Debug),
        (Unlink, coded(IO_NOT_FOUND), libc::ENOENT, Debug),
        (Rmdir, coded(IO_NOT_FOUND), libc::ENOENT, Debug),
        (Rename, coded(IO_NOT_FOUND), libc::ENOENT, Debug),
        (Link, coded(IO_NOT_FOUND), libc::ENOENT, Debug),
        (Open, coded(IO_NOT_FOUND), libc::ENOENT, Debug),
        (Opendir, coded(IO_NOT_FOUND), libc::ENOENT, Debug),
        (Mknod, coded(IO_NOT_FOUND), libc::ENOENT, Debug),
        (Getxattr, coded(IO_NOT_FOUND), libc::ENOENT, Debug),
        // ENOENT on a data or handle operation is lost data, not an answer.
        (Read, coded(NODE_VFS_NOT_FOUND), libc::ENOENT, Fault),
        (Write, coded(IO_NOT_FOUND), libc::ENOENT, Fault),
        (CopyFileRange, coded(IO_NOT_FOUND), libc::ENOENT, Fault),
        (
            CopyFileRange,
            coded(IO_NOT_SUPPORTED),
            libc::EOPNOTSUPP,
            Debug,
        ),
        (CopyFileRange, coded(IO_CROSS_DEVICE), libc::EXDEV, Debug),
        (Flush, coded(IO_NOT_FOUND), libc::ENOENT, Fault),
        (Fsync, coded(IO_NOT_FOUND), libc::ENOENT, Fault),
        (Release, coded(IO_NOT_FOUND), libc::ENOENT, Fault),
        (Readdir, coded(IO_NOT_FOUND), libc::ENOENT, Fault),
        (Statfs, coded(IO_NOT_FOUND), libc::ENOENT, Fault),
        (Mkdir, coded(IO_NOT_FOUND), libc::ENOENT, Fault),
        (Create, coded(IO_NOT_FOUND), libc::ENOENT, Fault),
        // EEXIST on name-creating operations.
        (Mkdir, coded(IO_ALREADY_EXISTS), libc::EEXIST, Debug),
        (Create, coded(IO_ALREADY_EXISTS), libc::EEXIST, Debug),
        (Mknod, coded(IO_ALREADY_EXISTS), libc::EEXIST, Debug),
        (Symlink, coded(IO_ALREADY_EXISTS), libc::EEXIST, Debug),
        (Link, coded(IO_ALREADY_EXISTS), libc::EEXIST, Debug),
        (Rename, coded(IO_ALREADY_EXISTS), libc::EEXIST, Debug),
        // R89: XATTR_CREATE on an existing name is the caller's answer.
        (Setxattr, coded(IO_ALREADY_EXISTS), libc::EEXIST, Debug),
        (Unlink, coded(IO_ALREADY_EXISTS), libc::EEXIST, Fault),
        (Write, coded(IO_ALREADY_EXISTS), libc::EEXIST, Fault),
        // ENOTEMPTY.
        (Rmdir, coded(IO_DIRECTORY_NOT_EMPTY), libc::ENOTEMPTY, Debug),
        (
            Rename,
            coded(IO_DIRECTORY_NOT_EMPTY),
            libc::ENOTEMPTY,
            Debug,
        ),
        (
            Unlink,
            coded(IO_DIRECTORY_NOT_EMPTY),
            libc::ENOTEMPTY,
            Fault,
        ),
        // Path-shape answers on namespace operations.
        (Lookup, coded(IO_NOT_DIRECTORY), libc::ENOTDIR, Debug),
        (Rmdir, coded(IO_NOT_DIRECTORY), libc::ENOTDIR, Debug),
        (Unlink, coded(IO_IS_DIRECTORY), libc::EISDIR, Debug),
        (Open, coded(IO_IS_DIRECTORY), libc::EISDIR, Debug),
        (Create, coded(IO_NAME_TOO_LONG), libc::ENAMETOOLONG, Debug),
        (Lookup, coded(IO_TOO_MANY_SYMLINKS), libc::ELOOP, Debug),
        (Rename, coded(IO_CROSS_DEVICE), libc::EXDEV, Debug),
        (Read, coded(IO_IS_DIRECTORY), libc::EISDIR, Fault),
        (Write, coded(IO_CROSS_DEVICE), libc::EXDEV, Fault),
        // xattr answers (J6: EOPNOTSUPP only changes the log level).
        (Getxattr, coded(IO_NO_DATA), libc::ENODATA, Debug),
        (Removexattr, coded(IO_NO_DATA), libc::ENODATA, Debug),
        // R89: XATTR_REPLACE on an absent name is the caller's answer.
        (Setxattr, coded(IO_NO_DATA), libc::ENODATA, Debug),
        (Listxattr, coded(IO_NO_DATA), libc::ENODATA, Fault),
        (Getxattr, coded(IO_NOT_SUPPORTED), libc::EOPNOTSUPP, Debug),
        (Listxattr, coded(IO_NOT_SUPPORTED), libc::EOPNOTSUPP, Debug),
        (Setxattr, coded(IO_NOT_SUPPORTED), libc::EOPNOTSUPP, Debug),
        (
            Removexattr,
            coded(IO_NOT_SUPPORTED),
            libc::EOPNOTSUPP,
            Debug,
        ),
        (Read, coded(IO_NOT_SUPPORTED), libc::EOPNOTSUPP, Fault),
        (Getxattr, kind(ErrorKind::OutOfRange), libc::ERANGE, Debug),
        (Listxattr, kind(ErrorKind::OutOfRange), libc::ERANGE, Debug),
        (Write, kind(ErrorKind::OutOfRange), libc::ERANGE, Fault),
        // EINTR anywhere.
        (Read, coded(IO_INTERRUPTED), libc::EINTR, Debug),
        (Lookup, kind(ErrorKind::Cancelled), libc::EINTR, Debug),
        // J5: permission answers warn; an authentication fault stays ERROR.
        (Lookup, coded(IO_PERMISSION_DENIED), libc::EACCES, Warn),
        (Read, coded(IO_PERMISSION_DENIED), libc::EACCES, Warn),
        (
            Setattr,
            coded(IO_OPERATION_NOT_PERMITTED),
            libc::EPERM,
            Warn,
        ),
        (Unlink, coded(IO_OPERATION_NOT_PERMITTED), libc::EPERM, Warn),
        (
            Lookup,
            kind(ErrorKind::Unauthenticated),
            libc::EACCES,
            Fault,
        ),
        // Stale OwnerFs access warns.
        (Getattr, coded(NODE_OWNER_STALE_HANDLE), libc::ESTALE, Warn),
        // Faults stay ERROR.
        (Lookup, coded(IO_OTHER), libc::EIO, Fault),
        (Read, coded(NODE_TRANSFER_CORRUPT_DATA), libc::EIO, Fault),
        (Write, coded(IO_CAPACITY), libc::ENOSPC, Fault),
        (Fsync, coded(IO_TIMEOUT), libc::ETIMEDOUT, Fault),
        (Write, coded(IO_WOULD_BLOCK), libc::EAGAIN, Fault),
        (
            Getattr,
            kind(ErrorKind::Unavailable),
            libc::EHOSTUNREACH,
            Fault,
        ),
        (
            Lookup,
            kind(ErrorKind::InvalidArgument),
            libc::EINVAL,
            Fault,
        ),
        // R89: an argument the caller chose (a time before 1970, a rename
        // into its own subtree) is answered, not a fault.
        (
            Setattr,
            kind(ErrorKind::InvalidArgument),
            libc::EINVAL,
            Debug,
        ),
        (
            Rename,
            kind(ErrorKind::InvalidArgument),
            libc::EINVAL,
            Debug,
        ),
        (Write, kind(ErrorKind::InvalidArgument), libc::EINVAL, Fault),
        (
            Mkdir,
            kind(ErrorKind::FailedPrecondition),
            libc::EBUSY,
            Fault,
        ),
        (Open, kind(ErrorKind::Unimplemented), libc::ENOSYS, Fault),
    ]
}

#[test]
fn fuse_failure_grade_table_keeps_errno() {
    for (op, error, errno, grade) in cases() {
        assert_eq!(
            crate::error::errno(&error),
            errno,
            "errno snapshot {op:?} {error:?}"
        );
        assert_eq!(
            errno_in(op)(error.clone()),
            errno,
            "errno_in {op:?} {error:?}"
        );
        assert_eq!(
            fuse_failure_grade(op, errno, &error),
            grade,
            "grade {op:?} {error:?}"
        );
    }
}

#[test]
fn errno_in_matches_edge_mapping_for_every_op() {
    let errors: Vec<Error> = cases().into_iter().map(|(_, error, _, _)| error).collect();
    for op in ALL_OPS {
        for error in &errors {
            assert_eq!(
                errno_in(op)(error.clone()),
                reply_errno(op, error),
                "{op:?} {error:?}"
            );
            let edge = crate::error::errno(error);
            if edge != libc::ENOSYS || !op.enosys_latches_supported_operation() {
                assert_eq!(reply_errno(op, error), edge, "{op:?} {error:?}");
            }
        }
    }
}

#[test]
fn unsupported_transfer_on_create_and_open_does_not_trigger_kernel_fallback() {
    let error = coded(afs_error::NODE_TRANSFER_UNSUPPORTED);
    assert_eq!(crate::error::errno(&error), libc::ENOSYS);
    for op in ALL_OPS {
        let expected = match op {
            FuseOp::Create | FuseOp::Open => libc::EOPNOTSUPP,
            FuseOp::Rename => libc::EINVAL,
            _ => libc::ENOSYS,
        };
        assert_eq!(errno_in(op)(error.clone()), expected, "{op:?}");
    }
}

/// R20: a callback whose operation is supported never answers ENOSYS for an
/// unsupported argument; the kernel would latch it for the whole mount.
#[test]
fn supported_operations_never_answer_enosys_for_unsupported_arguments() {
    let unsupported_flags = Error::coded(
        afs_error::NODE_VFS_UNIMPLEMENTED,
        "rename supports only default replace and RENAME_NOREPLACE",
    );
    assert_eq!(crate::error::errno(&unsupported_flags), libc::ENOSYS);
    assert_eq!(
        errno_in(FuseOp::Rename)(unsupported_flags.clone()),
        libc::EINVAL
    );
    let latching: Vec<_> = ALL_OPS
        .into_iter()
        .filter(|op| op.enosys_latches_supported_operation())
        .collect();
    assert_eq!(latching, [FuseOp::Rename]);
    // Every other callback keeps the edge mapping, including the recorded
    // OwnerFs remote xattr ENOSYS (whole operation unsupported there).
    for op in ALL_OPS.into_iter().filter(|op| *op != FuseOp::Rename) {
        assert_eq!(
            errno_in(op)(unsupported_flags.clone()),
            libc::ENOSYS,
            "{op:?}"
        );
    }
}

/// R89: an unsupported rename flag (RENAME_EXCHANGE, RENAME_WHITEOUT) is the
/// caller's argument. The backend reports Unimplemented; the reply is EINVAL
/// (R20) and the log is not an ERROR.
#[test]
fn unsupported_rename_flags_reply_einval_without_error_grade() {
    let error = kind(ErrorKind::Unimplemented);
    assert_eq!(crate::error::errno(&error), libc::ENOSYS);
    let errno = reply_errno(FuseOp::Rename, &error);
    assert_eq!(errno, libc::EINVAL);
    assert_eq!(errno_in(FuseOp::Rename)(error.clone()), libc::EINVAL);
    assert_eq!(fuse_failure_grade(FuseOp::Rename, errno, &error), Debug);
    // ENOSYS for an operation that is never supported keeps its fault grade.
    assert_eq!(
        fuse_failure_grade(FuseOp::Open, libc::ENOSYS, &error),
        Fault
    );
}

/// On a DFS mount `open(O_CREAT)` without `O_EXCL` must open a file another
/// Node created after this kernel's lookup. The kernel does not fall back
/// when FUSE_CREATE is answered EEXIST (fs/fuse/dir.c `fuse_atomic_open`), so
/// such a create is answered ESTALE: the VFS then walks the path again with a
/// fresh lookup and opens the file under its usual rules.
#[test]
fn a_dfs_create_that_lost_to_an_existing_name_is_retried_by_the_kernel_unless_exclusive() {
    use super::policy::{DfsFusePolicy, FuseMountPolicy};
    let dfs = DfsFusePolicy::new(std::time::Duration::ZERO);
    let plain = libc::O_CREAT | libc::O_WRONLY | libc::O_TRUNC;
    assert_eq!(dfs.create_failure_errno(plain, libc::EEXIST), libc::ESTALE);
    assert_eq!(
        dfs.create_failure_errno(plain | libc::O_EXCL, libc::EEXIST),
        libc::EEXIST,
        "an exclusive create reports the collision"
    );
    for errno in [libc::EACCES, libc::EBUSY, libc::ENOSPC, libc::ESTALE] {
        assert_eq!(dfs.create_failure_errno(plain, errno), errno);
        assert_eq!(dfs.create_failure_errno(plain | libc::O_EXCL, errno), errno);
    }
}

/// The rewrite belongs to the DFS mount policy alone: every other mount
/// (OwnerFs, the test mount) keeps answering what its backend answered.
#[test]
fn other_mounts_answer_a_create_collision_unchanged() {
    use super::policy::{DefaultFusePolicy, FuseMountPolicy};
    struct KeepsDefaults;
    impl FuseMountPolicy for KeepsDefaults {
        fn label(&self) -> &'static str {
            "ownerfs"
        }
    }
    let plain = libc::O_CREAT | libc::O_WRONLY;
    for policy in [&DefaultFusePolicy as &dyn FuseMountPolicy, &KeepsDefaults] {
        assert_eq!(
            policy.create_failure_errno(plain, libc::EEXIST),
            libc::EEXIST
        );
        assert_eq!(
            policy.create_failure_errno(plain | libc::O_EXCL, libc::EEXIST),
            libc::EEXIST
        );
    }
}
