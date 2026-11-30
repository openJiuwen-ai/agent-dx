//! Ordinary read/write open. A provisional reader exists before the view that
//! supplies either the live authority or the durable acquire conditions.
use super::*;

impl DfsService {
    pub async fn resolve_write_with_reader(
        &self,
        open: OpenFileRead,
        attempt_id: &str,
        operation: OperationId,
        lease_seconds: u64,
        namespace: &NamespaceId,
    ) -> Result<Option<(OpenedForRead, WriteLease)>> {
        require_id(&open.node_id, "caller_id")?;
        require_id(&open.session_id, "session_id")?;
        require_id(&open.inode_id.0, "inode_id")?;
        require_id(&operation.0, "operation_id")?;
        require_id(attempt_id, "attempt_id")?;
        require_id(&namespace.0, "namespace_id")?;
        if lease_seconds == 0 {
            return Err(invalid("reader acquire requires a positive lease duration"));
        }
        if !self.readers.is_reported(&open.node_id, &open.session_id) {
            return Err(Error::coded(
                afs_error::META_DFS_SESSION_NOT_REPORTED,
                "Node session has not reported its readers to this Meta",
            ));
        }
        for _ in 0..readers::OPEN_REGISTER_ATTEMPTS {
            let candidate = self
                .resolve_for_open(&self.store.read_view().await?, &open)?
                .ok_or_else(|| {
                    Error::coded(
                        afs_error::NODE_DFS_STALE_NAME,
                        "name changed during read/write open",
                    )
                })?;
            if candidate.attributes.nlink == 0 {
                return Ok(None);
            }
            let (attempt, view) = self
                .register_then_check(
                    || {
                        self.readers.begin(
                            &open.node_id,
                            &open.session_id,
                            open.reader,
                            &open.inode_id,
                            candidate.head_version.as_ref(),
                            open.share_read_cache,
                        )
                    },
                    || self.store.read_view(),
                )
                .await;
            let view = view?;
            let Some(attempt) = attempt else {
                return Ok(None);
            };
            let caller = view
                .lookup(&MetaKey::CurrentNodeSession {
                    node_id: open.node_id.clone(),
                })?
                .entity;
            gc::live_caller(caller.as_slice(), &open.node_id, &open.session_id)?;
            let dentry = if let Some((ns, parent, name)) = &open.name {
                if ns != namespace {
                    return Err(invalid("read/write open name is in another namespace"));
                }
                let key = DentryKey {
                    namespace_id: ns.clone(),
                    parent_inode_id: parent.clone(),
                    name: name.clone(),
                };
                match view.lookup(&MetaKey::DfsDentry(key))?.entity {
                    Some(MetaEntity::DfsDentry(d)) if d.inode_id == open.inode_id => Some(d),
                    _ => {
                        return Err(Error::coded(
                            afs_error::NODE_DFS_STALE_NAME,
                            "name changed during read/write open",
                        ));
                    }
                }
            } else {
                None
            };
            let Some(MetaEntity::DfsInode(inode)) = view
                .lookup(&MetaKey::DfsInode(open.inode_id.clone()))?
                .entity
            else {
                return Err(not_found("cannot open a collected inode"));
            };
            if inode.namespace_id != *namespace || inode.inode_id != open.inode_id {
                return Err(invalid("read/write open inode or namespace mismatch"));
            }
            if inode.attributes.nlink == 0 {
                return Ok(None);
            }
            if candidate.head_version != inode.head_version {
                continue;
            }
            if matches!(inode.kind, InodeKind::Special(_)) {
                return Err(Error::coded(
                    afs_error::IO_NOT_SUPPORTED,
                    "DFS special inode has no ordinary data path",
                ));
            }
            if inode.kind != InodeKind::Regular
                || inode
                    .xattrs
                    .contains_key(crate::dfs::LAZY_FILE_DESCRIPTOR_XATTR)
            {
                return Err(invalid("writable open requires a mutable regular file"));
            }
            let previous = match view
                .lookup(&MetaKey::DfsWriteLease(open.inode_id.clone()))?
                .entity
            {
                Some(MetaEntity::DfsWriteLease(lease))
                    if lease.inode_id == open.inode_id
                        && lease.lease_epoch != 0
                        && !lease.owner_node_id.is_empty()
                        && !lease.owner_session_id.is_empty() =>
                {
                    Some(lease)
                }
                None => None,
                _ => return Err(invalid("invalid stored write authority")),
            };
            let request = RequestKey::new(open.node_id.clone(), operation.0.clone());
            let recorded = view
                .read(MetaRead::RequestOutcome(request.clone()))
                .await?
                .request_outcome;
            if let Some(stored) = &recorded
                && !(stored.operation == StoreOperation::DfsAcquireWriteLease
                    && matches!(&stored.result, OperationResult::DfsWriteLease(l) if l.inode_id == open.inode_id
                        && l.owner_node_id == open.node_id && l.owner_session_id == open.session_id))
            {
                return Err(invalid(
                    "write acquire operation id belongs to another operation",
                ));
            }
            let now = now_unix_ms();
            let live = previous
                .as_ref()
                .filter(|lease| lease.expires_at_unix_ms > now);
            let reusable = live.filter(|lease| {
                recorded.is_some()
                    || lease.owner_node_id != open.node_id
                    || lease.owner_session_id != open.session_id
                    || !lease.needs_sync_renewal_at(now)
            });
            let lease = if let Some(current) = reusable {
                current.clone()
            } else {
                // A lost reply must not extend twice or create another epoch.
                if recorded.is_some() {
                    return Ok(None);
                }
                let expiry = lease_expiry(lease_seconds)?;
                let lease = match live {
                    // The same owner is within Node's synchronous renewal
                    // window. Extend its current epoch in this checked CAS.
                    Some(current) => WriteLease {
                        expires_at_unix_ms: current.expires_at_unix_ms.max(expiry),
                        ..current.clone()
                    },
                    None => WriteLease {
                        inode_id: inode.inode_id.clone(),
                        owner_node_id: open.node_id.clone(),
                        owner_session_id: open.session_id.clone(),
                        lease_epoch: previous
                            .as_ref()
                            .map_or(0, |lease| lease.lease_epoch)
                            .checked_add(1)
                            .ok_or_else(|| conflict("lease epoch exhausted"))?,
                        expires_at_unix_ms: expiry,
                    },
                };
                let mut conditions = vec![
                    TxnCondition::EntityEquals(MetaEntity::DfsInode(inode.clone())),
                    TxnCondition::NodeSessionCurrent {
                        node_id: open.node_id.clone(),
                        session_id: open.session_id.clone(),
                    },
                ];
                if let Some(dentry) = dentry {
                    conditions.push(TxnCondition::EntityEquals(MetaEntity::DfsDentry(dentry)));
                }
                #[cfg(test)]
                {
                    let hook = self.rw_acquire_hook.lock().unwrap().clone();
                    if let Some(hook) = hook {
                        hook().await;
                    }
                }
                if !matches!(
                    self.commit_acquired_lease(request, lease.clone(), previous, conditions)
                        .await?,
                    TxnOutcome::Committed { .. }
                ) {
                    continue;
                }
                lease
            };
            if !attempt.confirm() {
                return Ok(None);
            }
            return Ok(Some((
                OpenedForRead {
                    inode: Some(inode),
                    registered: true,
                    meta_term: self.store.writer_term(),
                    writer_elsewhere: lease.owner_node_id != open.node_id
                        || lease.owner_session_id != open.session_id,
                },
                lease,
            )));
        }
        Ok(None)
    }
    #[cfg(test)]
    pub(super) fn set_rw_acquire_hook(&self, hook: Option<readers::BetweenInsertAndView>) {
        *self.rw_acquire_hook.lock().unwrap() = hook;
    }
}
