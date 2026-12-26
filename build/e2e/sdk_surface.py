"""Machine-readable ownership of the public Environment SDK E2E surface."""

_FILESYSTEM_OPERATIONS = (
    'read',
    'write',
    'list',
    'search',
    'exists',
    'remove',
    'rename',
    'make_dir',
    'get_info',
    'copy_from_local',
    'copy_to_local',
    'stream_file',
)
SURFACE = {
    'Environment': {
        'create': 'firecracker',
        'get_snapshot': 'firecracker',
        'list_snapshots': 'firecracker',
        'delete_snapshot': 'firecracker',
        'ensure_volume': 'standalone',
        'get_volume': 'standalone',
        'list_volumes': 'standalone',
        'delete_volume': 'standalone',
        'from_id': 'standalone',
        'list': 'standalone',
        'files': 'standalone',
        'commands': 'standalone',
        'shells': 'standalone',
        'pty': 'standalone',
        'id': 'standalone',
        'newly_created': 'standalone',
        'environment_id': 'standalone',
        'get_port_url': 'standalone',
        'get_port_auth_headers': 'standalone',
        'get_tunnel_url': 'standalone',
        'wait_entrypoint': 'firecracker',
        'entrypoint_exit_info': 'firecracker',
        'is_running': 'standalone',
        'get_info': 'standalone',
        'create_snapshot': 'firecracker',
        'pause': 'firecracker',
        'resume': 'firecracker',
        'reload': 'firecracker',
        'update_network_policy': 'firecracker',
        'close': 'standalone',
        'kill': 'standalone',
        'delete': 'standalone',
    },
    'CommandHandle': {
        name: 'standalone'
        for name in (
            'id', 'environment_id', 'poll', 'wait', 'wait_async', 'wait_for_final_result', 'kill',
            'send_stdin', 'close_stdin',
        )
    },
    'Commands': {name: 'standalone' for name in ('run', 'get', 'list', 'kill', 'send_stdin', 'close_stdin')},
    'Filesystem': {name: 'standalone' for name in _FILESYSTEM_OPERATIONS},
    'PtySession': {
        name: 'standalone'
        for name in ('session_id', 'exit_code', 'done', 'send_stdin', 'close_stdin', 'resize', 'wait', 'close')
    },
    'Pty': {'create': 'standalone'},
    'Shells': {'create': 'standalone', 'close': 'standalone'},
    'Shell': {name: 'standalone' for name in ('session_id', 'run', 'kill', 'close')},
    '<module>': {'resources': 'standalone'},
}

# Every supported public operation has at least one real end-to-end case owner.
# These IDs are emitted by the Standalone or Firecracker acceptance drivers and
# make the surface audit independently reviewable from the ten scenario groups.
OPERATION_CASES = {
    'Environment.create': ('snapshot clones inherit geometry and preserve process memory',),
    'Environment.get_snapshot': ('snapshot remains queryable after source deletion',),
    'Environment.list_snapshots': ('snapshot remains queryable after source deletion',),
    'Environment.delete_snapshot': ('snapshot deletion accepted for artifact collection',),
    'Environment.ensure_volume': ('volume.catalog-crud-and-replay',),
    'Environment.get_volume': ('volume.catalog-crud-and-replay',),
    'Environment.list_volumes': ('volume.catalog-crud-and-replay',),
    'Environment.delete_volume': ('volume.catalog-crud-and-replay',),
    'Environment.from_id': ('environment.create-query-reattach',),
    'Environment.list': ('environment.create-query-reattach',),
    'Environment.files': ('filesystem.text-crud',),
    'Environment.commands': ('command.stdin-handle-recovery',),
    'Environment.shells': ('shell.state-env-cwd-and-exit',),
    'Environment.pty': ('pty.output-resize',),
    'Environment.id': ('environment.create-query-reattach',),
    'Environment.newly_created': ('environment.create-query-reattach',),
    'Environment.environment_id': ('environment.create-query-reattach',),
    'Environment.get_port_url': ('port-forward.tls-token-route', 'port-forward.per-instance-tls-route'),
    'Environment.get_port_auth_headers': ('port-forward.tls-token-route',),
    'Environment.get_tunnel_url': ('reverse-tunnel.sdk-upstream-roundtrip',),
    'Environment.wait_entrypoint': ('inherited image entrypoint reports structured exit status',),
    'Environment.entrypoint_exit_info': ('inherited image entrypoint reports structured exit status',),
    'Environment.is_running': ('lifecycle.context-manager-deletes',),
    'Environment.get_info': ('environment.create-query-reattach',),
    'Environment.create_snapshot': ('reusable snapshot preserves running source',),
    'Environment.pause': ('pause with persisted recovery point',),
    'Environment.resume': ('resume preserves process memory, PID and binary file',),
    'Environment.reload': ('reload restores the latest recovery point without a cold start',),
    'Environment.update_network_policy': (
        'runtime network policy replacement blocks egress and preserves EXECD control',
    ),
    'Environment.close': ('lifecycle.attached-close-preserves-instance',),
    'Environment.kill': ('lifecycle.attached-close-preserves-instance',),
    'Environment.delete': ('lifecycle.detached-close-reattach-delete',),
    'CommandHandle.id': ('command.stdin-handle-recovery',),
    'CommandHandle.environment_id': ('command.stdin-handle-recovery',),
    'CommandHandle.poll': ('command.collection-stdin-async-wait',),
    'CommandHandle.wait': ('command.stdin-handle-recovery',),
    'CommandHandle.wait_async': ('command.collection-stdin-async-wait',),
    'CommandHandle.wait_for_final_result': ('command.stdin-handle-recovery',),
    'CommandHandle.kill': ('command.not-found-and-wait-timeout',),
    'CommandHandle.send_stdin': ('command.stdin-handle-recovery',),
    'CommandHandle.close_stdin': ('command.stdin-handle-recovery',),
    'Commands.run': ('command.idempotent-replay-and-conflict',),
    'Commands.get': ('command.stdin-handle-recovery',),
    'Commands.list': ('command.stdin-handle-recovery',),
    'Commands.kill': ('command.collection-kill',),
    'Commands.send_stdin': ('command.collection-stdin-async-wait',),
    'Commands.close_stdin': ('command.collection-stdin-async-wait',),
    'Filesystem.stream_file': ('filesystem.binary-read-write',),
    'Filesystem.read': ('filesystem.binary-read-write',),
    'Filesystem.write': ('filesystem.binary-read-write',),
    'Filesystem.list': ('filesystem.directory-copy-and-depth',),
    'Filesystem.search': ('filesystem.native-search',),
    'Filesystem.exists': ('filesystem.text-crud',),
    'Filesystem.remove': ('filesystem.text-crud',),
    'Filesystem.rename': ('filesystem.text-crud',),
    'Filesystem.make_dir': ('filesystem.text-crud',),
    'Filesystem.get_info': ('filesystem.text-crud',),
    'Filesystem.copy_from_local': ('filesystem.directory-copy-and-depth',),
    'Filesystem.copy_to_local': ('filesystem.directory-copy-and-depth',),
    'PtySession.session_id': ('pty.stdin-eof-and-session-state',),
    'PtySession.exit_code': ('pty.output-resize',),
    'PtySession.done': ('pty.output-resize',),
    'PtySession.send_stdin': ('pty.stdin-eof-and-session-state',),
    'PtySession.close_stdin': ('pty.stdin-eof-and-session-state',),
    'PtySession.resize': ('pty.output-resize',),
    'PtySession.wait': ('pty.output-resize',),
    'PtySession.close': ('pty.output-resize',),
    'Pty.create': ('pty.output-resize',),
    'Shells.create': ('shell.state-env-cwd-and-exit',),
    'Shells.close': ('shell.terminal-exit-does-not-hang',),
    'Shell.session_id': ('shell.state-env-cwd-and-exit',),
    'Shell.run': ('shell.state-env-cwd-and-exit',),
    'Shell.kill': ('shell.state-env-cwd-and-exit',),
    'Shell.close': ('shell.terminal-exit-does-not-hang',),
    '<module>.resources': ('resources.current-capacity',),
}


def counts():
    values = [status for members in SURFACE.values() for status in members.values()]
    return {
        'public_operations': len(values),
        'standalone': values.count('standalone'),
        'firecracker': values.count('firecracker'),
        'unsupported': values.count('unsupported'),
    }


def supported_operations():
    supported = set()
    for owner, members in SURFACE.items():
        for name, status in members.items():
            if status != 'unsupported':
                supported.add(f'{owner}.{name}')
    return supported
