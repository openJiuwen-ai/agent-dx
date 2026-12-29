//! Loading and ABI checks for the optional HIXL native module.
use std::ffi::{c_char, c_void};
use std::io::ErrorKind;
use std::path::PathBuf;
use std::sync::OnceLock;

use libloading::os::unix::{Library, RTLD_LOCAL, RTLD_NOW};

use super::{HixlError, HixlErrorKind, HixlPhase, NativeCallError, StartupFallback};

const MODULE_NAME: &str = "libafs_hixl.so";
const ABI_VERSION: u32 = 1;

#[repr(C)]
#[derive(Clone, Copy, Debug, Default)]
pub struct Window {
    pub slot_id: u64,
    pub generation: u64,
    pub address: u64,
    pub length: u64,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Default)]
pub struct BatchWindow {
    pub slot_id: u64,
    pub remote_address: u64,
    pub length: u64,
}

// Keep each symbol name with its signature. These declarations mirror native/hixl.h.
macro_rules! bridge_api {
    (
        $api:ident $(with $field:ident: $extension:ident)*;
        $(fn $name:ident($($arg:ident: $ty:ty),* $(,)?) $(-> $ret:ty)?;)*
    ) => {
        pub(super) struct $api {
            $(pub(super) $field: Option<$extension>,)*
            $(pub(super) $name: unsafe extern "C" fn($($arg: $ty),*) $(-> $ret)?,)*
        }

        impl $api {
            fn resolve(library: &Library) -> Result<Self, libloading::Error> {
                // SAFETY: the module is supplied by the deployment, and its
                // ABI version was checked. The loader retains it for process life.
                unsafe {
                    Ok(Self {
                        $($name: *library.get(stringify!($name).as_bytes())?,)*
                        $($field: $extension::resolve(library).ok(),)*
                    })
                }
            }
        }
    };
}

// Mirrors afs_hixl_capabilities_t. Read as bounded byte arrays, not unbounded C strings.
#[repr(C)]
pub(super) struct Capabilities {
    linux_kernel: [u8; 128],
    hdk: [u8; 128],
    cann_runtime: [u8; 128],
    hixl: [u8; 128],
    pub(super) reserved: [u8; 128],
    soc: [u8; 128],
    auto_connect: u32,
    client_server_comm: u32,
    allocator: u32,
}

impl Default for Capabilities {
    fn default() -> Self {
        Self {
            linux_kernel: [0; 128],
            hdk: [0; 128],
            cann_runtime: [0; 128],
            hixl: [0; 128],
            reserved: [0; 128],
            soc: [0; 128],
            auto_connect: 0,
            client_server_comm: 0,
            allocator: 0,
        }
    }
}

impl From<&Capabilities> for super::HixlCapabilities {
    fn from(raw: &Capabilities) -> Self {
        fn text(field: &[u8]) -> Option<String> {
            let end = field.iter().position(|byte| *byte == 0)?;
            let value = std::str::from_utf8(&field[..end]).ok()?;
            (!value.is_empty() && value.bytes().all(|byte| byte.is_ascii_graphic()))
                .then(|| value.to_owned())
        }
        let reported = |code| match code {
            1 => Some(true),
            2 => Some(false), // SDK reported zero, including unrecognized feature IDs.
            _ => None,
        };
        Self {
            linux_kernel: text(&raw.linux_kernel),
            hdk: text(&raw.hdk),
            cann_runtime: text(&raw.cann_runtime),
            hixl: text(&raw.hixl),
            soc: text(&raw.soc),
            auto_connect: reported(raw.auto_connect),
            client_server_comm: reported(raw.client_server_comm),
            allocator: match raw.allocator {
                1 => Some("adxl"),
                2 => Some("acl_vmm"),
                _ => None,
            },
        }
    }
}

#[repr(C)]
pub(super) struct FabricOptions {
    enable_aicpu_unfold: u32,
    task_streams: u32,
    max_capacity_tb: u32,
    start_address_tb: u32,
    max_transfer_count_per_batch: u32,
}

impl From<super::FabricMemOptions> for FabricOptions {
    fn from(options: super::FabricMemOptions) -> Self {
        let encode = |value: Option<u16>| value.map_or(u32::MAX, u32::from);
        Self {
            enable_aicpu_unfold: options.unfold.map_or(u32::MAX, |mode| {
                u32::from(mode == super::FabricMemUnfold::Aicpu)
            }),
            task_streams: encode(options.task_streams),
            max_capacity_tb: encode(options.max_capacity_tb),
            start_address_tb: encode(options.start_address_tb),
            max_transfer_count_per_batch: encode(options.max_transfer_count_per_batch),
        }
    }
}

// Optional ABI 1 allocator for FUSE-compatible receive pages. Never infer this
// capability from a transport name or pass ACL driver mappings to FUSE.
bridge_api! { ReplyReceiveApi;
    fn afs_hixl_start_reply_receives_v1(
        device_id: i32,
        engine_id: *const c_char,
        device_listen_port: u32,
        window_bytes: usize,
        receive_slots: usize,
        export_slots: usize,
        transport: u32,
        buffer_pool_count: usize,
        buffer_pool_size_mib: usize,
        fabric_options: *const FabricOptions,
        link_priority: u32,
        out_capabilities: *mut Capabilities,
        out_hccs_domain_id: *mut u64,
        out: *mut *mut c_void,
        error: *mut c_char,
        error_len: usize,
    ) -> u32;
}

// Optional ABI 1 extension. Fixed modes still work with modules without this symbol.
bridge_api! { AutoDirectApi;
    fn afs_hixl_start_auto_direct_v1(
        device_id: i32,
        engine_id: *const c_char,
        roce_listen_port: u32,
        window_bytes: usize,
        receive_slots: usize,
        export_slots: usize,
        reply_receives: u32,
        out_transport: *mut u32,
        out_capabilities: *mut Capabilities,
        out_hccs_domain_id: *mut u64,
        out: *mut *mut c_void,
        error: *mut c_char,
        error_len: usize,
    ) -> u32;
}

bridge_api! { Api with async_read: AsyncReadApi with reply_receives: ReplyReceiveApi with auto_direct: AutoDirectApi;
    fn afs_hixl_start_v1(
        device_id: i32,
        engine_id: *const c_char,
        device_listen_port: u32,
        window_bytes: usize,
        receive_slots: usize,
        export_slots: usize,
        transport: u32,
        buffer_pool_count: usize,
        buffer_pool_size_mib: usize,
        fabric_options: *const FabricOptions,
        link_priority: u32,
        out_capabilities: *mut Capabilities,
        out_hccs_domain_id: *mut u64,
        out: *mut *mut c_void,
        error: *mut c_char,
        error_len: usize,
    ) -> u32;
    fn afs_hixl_connect(
        runtime: *mut c_void,
        peer: *const c_char,
        timeout_ms: u32,
        error: *mut c_char,
        error_len: usize,
    ) -> u32;
    fn afs_hixl_disconnect(
        runtime: *mut c_void,
        peer: *const c_char,
        timeout_ms: u32,
        error: *mut c_char,
        error_len: usize,
    ) -> u32;
    fn afs_hixl_reserve_export(
        runtime: *mut c_void,
        slot_id: u64,
        generation: u64,
        len: usize,
        out: *mut Window,
        error: *mut c_char,
        error_len: usize,
    ) -> u32;
    fn afs_hixl_release_export(
        runtime: *mut c_void,
        slot_id: u64,
        generation: u64,
        error: *mut c_char,
        error_len: usize,
    ) -> u32;
    fn afs_hixl_read_sync_batch(
        runtime: *mut c_void,
        peer: *const c_char,
        windows: *const BatchWindow,
        count: usize,
        slot_addresses: *mut u64,
        timeout_ms: u32,
        dispatch_started: *mut u32,
        sdk_transfer_ns: *mut u64,
        error: *mut c_char,
        error_len: usize,
    ) -> u32;
    fn afs_hixl_write_batch(
        runtime: *mut c_void,
        peer: *const c_char,
        windows: *const BatchWindow,
        count: usize,
        bytes: *const u8,
        len: usize,
        timeout_ms: u32,
        dispatch_started: *mut u32,
        error: *mut c_char,
        error_len: usize,
    ) -> u32;
    fn afs_hixl_release_receives(
        runtime: *mut c_void,
        slot_ids: *const u64,
        count: usize,
        error: *mut c_char,
        error_len: usize,
    ) -> u32;
    fn afs_hixl_shutdown(runtime: *mut c_void, error: *mut c_char, error_len: usize)
    -> u32;
    fn afs_hixl_destroy(runtime: *mut c_void);
}

// ABI 1 requires neither symbol. An incomplete pair cannot safely submit a request.
bridge_api! { AsyncReadApi;
    fn afs_hixl_submit_read(
        runtime: *mut c_void,
        peer: *const c_char,
        windows: *const BatchWindow,
        count: usize,
        timeout_ms: u32,
        request_id: *mut u64,
        dispatch_started: *mut u32,
        error: *mut c_char,
        error_len: usize,
    ) -> u32;
    fn afs_hixl_poll_read(
        runtime: *mut c_void,
        request_id: u64,
        addresses: *mut u64,
        count: usize,
        complete: *mut u32,
        sdk_transfer_ns: *mut u64,
        error: *mut c_char,
        error_len: usize,
    ) -> u32;
}

impl Api {
    pub(super) fn supports_async_read(&self) -> bool {
        self.async_read.is_some()
    }

    pub(super) fn async_read(&self) -> Result<&AsyncReadApi, NativeCallError> {
        self.async_read.as_ref().ok_or_else(|| NativeCallError {
            message: "async READ requires both afs_hixl_submit_read and afs_hixl_poll_read".into(),
            status: None,
            accepted: false,
        })
    }
}

struct LoadedModule {
    // Never unload: rejected startup or shutdown can retain native runtimes,
    // and CANN may still run C/C++ exit handlers after the Node stops.
    _library: Library,
    api: Result<Api, HixlError>,
}

static MODULE: OnceLock<Result<LoadedModule, HixlError>> = OnceLock::new();

pub(super) fn api() -> Result<&'static Api, HixlError> {
    MODULE
        .get_or_init(|| load(module_path()?))
        .as_ref()
        .and_then(|module| module.api.as_ref())
        .map_err(Clone::clone)
}

fn module_path() -> Result<PathBuf, HixlError> {
    if let Some(path) = std::env::var_os("AFS_HIXL_MODULE") {
        let path = PathBuf::from(path);
        if !path.is_absolute() {
            return Err(load_error("AFS_HIXL_MODULE must be an absolute path", None));
        }
        return Ok(path);
    }
    std::env::current_exe()
        .map(|path| path.with_file_name(MODULE_NAME))
        .map_err(|error| load_error(format!("cannot locate HIXL module: {error}"), None))
}

fn load(path: PathBuf) -> Result<LoadedModule, HixlError> {
    let label = path.display();
    let metadata = path.metadata().map_err(|error| {
        load_error(
            format!("HIXL module {label}: {error}"),
            (error.kind() == ErrorKind::NotFound).then_some(StartupFallback::ModuleMissing),
        )
    })?;
    if !metadata.is_file() {
        return Err(load_error(
            format!("HIXL module {label} is not a file"),
            None,
        ));
    }
    // SAFETY: the absolute path selects deployment-provided code. Resolve every
    // relocation before returning an API or starting any HIXL runtime.
    let library =
        unsafe { Library::open(Some(&path), RTLD_NOW | RTLD_LOCAL) }.map_err(|error| {
            let message = error.to_string();
            // glibc does not return a separate errno for a missing ELF dependency.
            // A missing file is unsupported; corrupt ELF, undefined symbols, and
            // version mismatches are deployment errors even in auto mode.
            let missing =
                message.ends_with(": cannot open shared object file: No such file or directory");
            load_error(
                format!("cannot load HIXL module {label}: {message}"),
                missing.then_some(StartupFallback::DependencyMissing),
            )
        })?;
    let api = resolve(&library)
        .map_err(|message| load_error(format!("HIXL module {label}: {message}"), None));
    Ok(LoadedModule {
        _library: library,
        api,
    })
}

fn resolve(library: &Library) -> Result<Api, String> {
    // SAFETY: the deployment module must expose the stable ABI probe with this
    // signature. Check its result before interpreting any operational symbols.
    let version_probe =
        unsafe { library.get::<unsafe extern "C" fn() -> u32>(b"afs_hixl_module_abi_version") }
            .map_err(|error| format!("missing ABI version probe: {error}"))?;
    // SAFETY: calling the probe does not initialize the transport or hardware.
    let version = unsafe { version_probe() };
    if version != ABI_VERSION {
        return Err(format!(
            "ABI version {version} is incompatible with required version {ABI_VERSION}"
        ));
    }
    Api::resolve(library).map_err(|error| format!("incomplete ABI {ABI_VERSION}: {error}"))
}

fn load_error(message: impl Into<String>, unavailable: Option<StartupFallback>) -> HixlError {
    match unavailable {
        Some(reason) => HixlError::unavailable(HixlPhase::Initialize, reason, message),
        None => HixlError::new(
            HixlPhase::Initialize,
            HixlErrorKind::NativeFailure,
            None,
            message,
        ),
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;
    use std::fs;
    use std::path::Path;
    use std::process::Command;

    #[test]
    fn probe_distinguishes_a_zero_report_from_a_failed_query() {
        let mut raw = Capabilities::default();
        assert_eq!(
            super::super::HixlCapabilities::from(&raw),
            Default::default()
        );
        raw.hixl[..5].copy_from_slice(b"9.2.0");
        raw.soc.fill(b'x'); // No terminator: never read past the field.
        raw.hdk[..4].copy_from_slice(b"25\n5");
        raw.auto_connect = 1;
        raw.client_server_comm = 2;
        raw.allocator = 2;
        let snapshot = super::super::HixlCapabilities::from(&raw);
        assert_eq!(snapshot.hixl.as_deref(), Some("9.2.0"));
        assert_eq!(snapshot.hdk, None);
        assert_eq!(snapshot.soc, None);
        assert_eq!(snapshot.auto_connect, Some(true));
        assert_eq!(snapshot.client_server_comm, Some(false));
        assert_eq!(snapshot.allocator, Some("acl_vmm"));
        raw.allocator = 1;
        assert_eq!(
            super::super::HixlCapabilities::from(&raw).allocator,
            Some("adxl")
        );
    }

    #[test]
    fn fabric_wire_options_preserve_explicit_zero_and_omit_unset_fields() {
        let options = FabricOptions::from(super::super::FabricMemOptions {
            unfold: Some(super::super::FabricMemUnfold::Host),
            start_address_tb: Some(0),
            ..Default::default()
        });
        assert_eq!(options.enable_aicpu_unfold, 0);
        assert_eq!(options.start_address_tb, 0);
        assert_eq!(options.task_streams, u32::MAX);
        assert_eq!(options.max_capacity_tb, u32::MAX);
        assert_eq!(options.max_transfer_count_per_batch, u32::MAX);
    }

    // Only the version, auto-start and cleanup entry points are called.
    const BASE_MODULE: &str = concat!(
        "unsigned afs_hixl_module_abi_version(void) { return 1; }\n",
        "void afs_hixl_start_v1(void) {} void afs_hixl_connect(void) {}\n",
        "void afs_hixl_disconnect(void) {} void afs_hixl_reserve_export(void) {}\n",
        "void afs_hixl_release_export(void) {} void afs_hixl_read_sync_batch(void) {}\n",
        "void afs_hixl_write_batch(void) {} void afs_hixl_release_receives(void) {}\n",
        "unsigned afs_hixl_shutdown(void *h, char *err, __SIZE_TYPE__ n) { return 0; }\n",
        "void afs_hixl_destroy(void *h) {}\n",
    );

    #[test]
    fn auto_direct_abi_requires_the_extension_and_a_concrete_direct_result() {
        use crate::hixl::{ReadTransport, RealNative, RuntimeCore, RuntimeOptions};
        let temp = tempfile::tempdir().unwrap();
        let _guard = super::super::RETAINED_START_TEST.lock().unwrap();
        let extension = r#"
            #include <stddef.h>
            #include <stdint.h>
            unsigned afs_hixl_start_auto_direct_v1(int32_t device, const char *engine,
                uint32_t port, size_t window, size_t receives, size_t exports, uint32_t reply,
                uint32_t *transport, void *caps, uint64_t *domain, void **out, char *err, size_t n) {
                static int runtime;
                if (port != 17920 || window != 4194304 || receives != 2 || exports != 3 || reply != 1)
                    return 103900;
                *transport = device;
                *domain = 0;
                *out = &runtime;
                return 0;
            }
        "#;
        for present in [false, true] {
            let path = temp.path().join(format!("auto-{present}.so"));
            let source = BASE_MODULE.to_owned() + if present { extension } else { "" };
            compile(&path, &source, &[]);
            // Match the loader's process lifetime, including quarantined handles.
            let loaded = Box::leak(Box::new(load(path).unwrap()));
            let api = loaded.api.as_ref().unwrap();
            for (code, expected) in [
                (1, Some(ReadTransport::Roce)),
                (4, Some(ReadTransport::UbCtp)),
                (3, None),
            ] {
                let options = RuntimeOptions {
                    device_id: code,
                    transport: ReadTransport::AutoDirect,
                    reader_shared_slots: true,
                    device_listen_port: Some(17920),
                    receive_slots: 2,
                    export_slots: 3,
                    ..RuntimeOptions::default()
                };
                let result = RuntimeCore::new_with_generation(
                    |opts| RealNative::start_with_api(opts, api),
                    options,
                    42,
                );
                if let Some(transport) = expected.filter(|_| present) {
                    let mut core = result.unwrap();
                    assert_eq!(core.info().transport, transport);
                    assert_eq!(core.info().hccs_domain_id, (code == 4).then_some(0));
                    assert_eq!(
                        core.options.device_listen_port,
                        (code == 1).then_some(17920)
                    );
                    core.shutdown().unwrap();
                } else {
                    let Err(error) = result else {
                        panic!("unexpected auto startup")
                    };
                    assert_eq!(error.startup_fallback, None);
                    assert_eq!(
                        error.kind,
                        if present {
                            HixlErrorKind::ShutdownIncomplete
                        } else {
                            HixlErrorKind::NativeFailure
                        }
                    );
                }
            }
        }
    }

    #[test]
    fn async_read_requires_both_symbols_without_changing_abi_one() {
        let temp = tempfile::tempdir().unwrap();
        for (submit, poll) in [(false, false), (true, false), (false, true), (true, true)] {
            let module = temp.path().join(format!("read-{submit}-{poll}.so"));
            let mut source = BASE_MODULE.to_owned();
            if submit {
                source.push_str("void afs_hixl_submit_read(void) {}\n");
            }
            if poll {
                source.push_str("void afs_hixl_poll_read(void) {}\n");
            }
            compile(&module, &source, &[]);
            let loaded = load(module).unwrap_or_else(|error| panic!("{}", error.message));
            let api = loaded.api.as_ref().unwrap();
            assert_eq!(api.supports_async_read(), submit && poll);
            assert!(api.reply_receives.is_none());
            assert!(api.auto_direct.is_none());
            if !(submit && poll) {
                let error = api.async_read().err().unwrap();
                assert!(!error.accepted);
                assert!(error.message.contains("async READ"));
            }
        }
    }

    #[test]
    fn rejects_pre_release_module_with_the_same_version_number() {
        let temp = tempfile::tempdir().unwrap();
        let module = temp.path().join(MODULE_NAME);
        compile(
            &module,
            "unsigned afs_hixl_abi_version(void) { return 1; }",
            &[],
        );
        let loaded = load(module).unwrap_or_else(|error| panic!("{}", error.message));
        let error = loaded.api.err().unwrap();
        assert_eq!(error.startup_fallback, None);
        assert!(error.message.contains("missing ABI version probe"));
    }

    #[test]
    fn only_missing_module_or_dependency_is_unsupported() {
        let temp = tempfile::tempdir().unwrap();
        let module = temp.path().join(MODULE_NAME);
        let missing = load(module.clone()).err().unwrap();
        assert_eq!(
            missing.startup_fallback,
            Some(StartupFallback::ModuleMissing)
        );
        assert!(missing.message.contains(MODULE_NAME));

        fs::write(&module, "not a shared library").unwrap();
        let invalid = load(module.clone()).err().unwrap();
        assert_eq!(invalid.startup_fallback, None);

        let wrong_abi = temp.path().join("wrong-abi.so");
        compile(
            &wrong_abi,
            "unsigned afs_hixl_module_abi_version(void) { return 0; }",
            &[],
        );
        let incompatible = load(wrong_abi).unwrap_or_else(|error| panic!("{}", error.message));
        let error = incompatible.api.err().unwrap();
        assert_eq!(error.startup_fallback, None);
        assert!(
            error
                .message
                .contains("ABI version 0 is incompatible with required version 1")
        );

        // A matching number alone cannot validate the startup function's signature.
        let stale = temp.path().join("stale-start.so");
        compile(
            &stale,
            concat!(
                "unsigned afs_hixl_module_abi_version(void) { return 1; }",
                "unsigned afs_hixl_start(void) { return 0; }",
            ),
            &[],
        );
        let stale = load(stale).unwrap_or_else(|error| panic!("{}", error.message));
        let error = stale.api.err().unwrap();
        assert_eq!(error.startup_fallback, None);
        assert!(error.message.contains("afs_hixl_start_v1"));

        let library = temp.path().join("libafs_test_hixl_dependency.so");
        compile(&library, "unsigned dependency(void) { return 1; }", &[]);
        compile(
            &module,
            concat!(
                "extern unsigned dependency(void);\n",
                "unsigned afs_hixl_module_abi_version(void) { return dependency(); }",
            ),
            &[library.as_os_str()],
        );
        fs::remove_file(library).unwrap();
        let missing_dependency = load(module).err().unwrap();
        assert_eq!(
            missing_dependency.startup_fallback,
            Some(StartupFallback::DependencyMissing)
        );
        assert!(
            missing_dependency
                .message
                .contains("libafs_test_hixl_dependency.so")
        );
    }

    fn compile(output: &Path, source: &str, link: &[&std::ffi::OsStr]) {
        let source_path = output.with_extension("c");
        fs::write(&source_path, source).unwrap();
        let result = Command::new("cc")
            .args(["-shared", "-fPIC", "-Wl,-z,defs"])
            .arg(source_path)
            .args(link)
            .arg("-o")
            .arg(output)
            .output()
            .unwrap();
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
    }
}
