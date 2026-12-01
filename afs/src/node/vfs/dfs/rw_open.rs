//! Reader protection passed to the writable handle only after both admission
//! and resolution of the matching write authority.
use super::*;
use crate::node::gc::GcPin;

pub(super) struct ResolvedWriteOpen {
    pub inode: InodeRecord,
    pub lease: WriteLease,
    pub pin: Option<Arc<GcPin>>,
}

pub(super) fn validate_open_kind(inode: &InodeRecord, flags: i32) -> Result<()> {
    if matches!(inode.kind, InodeKind::Special(_)) {
        return Err(Error::coded(
            afs_error::IO_NOT_SUPPORTED,
            "DFS special inode data path is handled by kernel/local device semantics",
        ));
    }
    if lazy_fill::sealed(inode)
        && (flags & libc::O_ACCMODE != libc::O_RDONLY || flags & libc::O_TRUNC != 0)
    {
        return Err(invalid("immutable-origin files only allow read opens"));
    }
    Ok(())
}

impl DistributedFs {
    pub(super) fn resolve_open_for_write(
        &self,
        id: &InodeId,
        pid: u32,
        name: Option<(&InodeId, &[u8])>,
        flags: i32,
    ) -> Result<ResolvedWriteOpen> {
        if flags & libc::O_ACCMODE == libc::O_RDWR
            && let Some(term) = self.meta.write_reader_capability()
            && let Some(result) = self.combined_open(id, pid, name, term)?
        {
            return Ok(result);
        }
        let (preflight, old_pin, _) = self.open_preflight_for_name(id, pid, name)?;
        let preflight = self.validate_inode(preflight)?;
        // The kernel authorized this open with its last attribute reply; check
        // before the authority is resolved.
        self.attr_cache.check_permission_basis(&preflight)?;
        validate_open_kind(&preflight, flags)?;
        let (inode, lease) = self.meta.resolve_write_authority(id)?;
        let inode = self.validate_inode(inode)?;
        validate_open_kind(&inode, flags)?;
        let pin = if inode.attributes.nlink > 0
            && old_pin
                .as_ref()
                .is_some_and(|p| p.opened() == Some((&inode.inode_id, inode.head_version.as_ref())))
        {
            old_pin
        } else {
            // Keep the old pin alive until the final authority's version is admitted.
            self.gc
                .references
                .as_ref()
                .map(|refs| {
                    if flags & libc::O_ACCMODE == libc::O_RDWR
                        && (inode.attributes.nlink == 0
                            || preflight.head_version != inode.head_version)
                    {
                        refs.pin_durable_open(&inode.inode_id, inode.head_version.as_ref())
                    } else {
                        refs.pin(&inode.inode_id, inode.head_version.as_ref())
                    }
                })
                .transpose()?
        };
        Ok(ResolvedWriteOpen { inode, lease, pin })
    }

    fn combined_open(
        &self,
        id: &InodeId,
        pid: u32,
        name: Option<(&InodeId, &[u8])>,
        term: u64,
    ) -> Result<Option<ResolvedWriteOpen>> {
        let Some(references) = &self.gc.references else {
            return Ok(None);
        };
        #[cfg(feature = "diagnostics")]
        if crate::node::fault::experiment::reader_pin_off() {
            return Ok(None);
        }
        let Some(reader) = references.begin_reader()? else {
            return Ok(None);
        };
        let share = self.gc.share_read_cache;
        let answer = self.meta.resolve_write_with_reader(reader, id, name, share);
        let (opened, lease) = match answer {
            Ok(Some((opened, lease)))
                if opened.registered
                    && opened.meta_term == term
                    && self.meta.write_reader_capability() == Some(term) =>
            {
                (opened, lease)
            }
            Ok(_) => {
                references.finish_reader(reader, None)?;
                return Ok(None);
            }
            Err(error) => {
                references.finish_reader(reader, None)?;
                if error.code() == afs_error::META_DFS_SESSION_NOT_REPORTED {
                    references.report_readers()?;
                    return Ok(None);
                }
                if error.code() == afs_error::NODE_DFS_STALE_NAME
                    && let Some((parent, name)) = name
                {
                    self.recent_names.mark_stale(id, parent, name, pid);
                }
                self.invalidate_native_inode_views_on_error(id, &error);
                return Err(error);
            }
        };
        let inode = opened.inode.filter(|i| {
            i.attributes.nlink > 0
                && &i.inode_id == id
                && i.namespace_id == self.identity.namespace_id
                && lease.inode_id == *id
        });
        let pin = references.finish_shared_reader(
            reader,
            inode
                .as_ref()
                .map(|i| (term, &i.inode_id, i.head_version.as_ref())),
            share,
        )?;
        let (Some(inode), Some(pin)) = (inode, pin) else {
            return Ok(None);
        };
        validate_open_kind(&inode, libc::O_RDWR)?;
        // The one Meta reply is also the first fresh record of this open.
        self.attr_cache.check_permission_basis(&inode)?;
        Ok(Some(ResolvedWriteOpen {
            inode,
            lease,
            pin: Some(pin),
        }))
    }
}
