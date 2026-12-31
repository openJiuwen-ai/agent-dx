/*
 * AFS HIXL rH2H thin C ABI.
 *
 * Rust owns the lifecycle state machine and invokes this ABI only from its
 * dedicated ACL owner thread. The native side owns Host buffers and their
 * optional HIXL registrations. No C++ object or STL type crosses the boundary.
 */
#ifndef AFS_HIXL_H
#define AFS_HIXL_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef struct afs_hixl_window {
    uint64_t slot_id;
    uint64_t generation;
    uint64_t address;
    uint64_t length;
} afs_hixl_window_t;

/* One remote range and its local receive or staging slot. Each batch must use
 * distinct free slots. Returned addresses follow descriptor order. */
typedef struct afs_hixl_batch_window {
    uint64_t slot_id;
    uint64_t remote_address;
    uint64_t length;
} afs_hixl_batch_window_t;

#define AFS_HIXL_MAX_BATCH_WINDOWS 64U

/* Bridge status for a permanently retained Fabric, UB CTP or async READ generation. No operation,
 * including shutdown, may retry SDK work on this generation. */
#define AFS_HIXL_QUARANTINED UINT32_MAX

#define AFS_HIXL_TRANSPORT_ROCE 1U
#define AFS_HIXL_TRANSPORT_HCCS 2U
#define AFS_HIXL_TRANSPORT_HCCS_FABRIC 3U
#define AFS_HIXL_TRANSPORT_UB_CTP 4U
#define AFS_HIXL_LINK_DEFAULT 0U
#define AFS_HIXL_LINK_PEER2NET 1U
#define AFS_HIXL_LINK_PEER2PEER 2U

/* Increment when changing an exported signature, shared layout or mode contract. */
#define AFS_HIXL_ABI_VERSION 1U
/* A distinct probe keeps incompatible pre-release modules from matching ABI 1. */
uint32_t afs_hixl_module_abi_version(void);

#define AFS_HIXL_CAP_UNKNOWN 0U
#define AFS_HIXL_CAP_SUPPORTED 1U
/* A successful zero also covers feature IDs unknown to this SDK. Diagnostic only. */
#define AFS_HIXL_CAP_REPORTED_ZERO 2U

/* ABI 1: reserved[0] identifies the failed startup operation. Zero on success;
 * unrecognized values are unknown. ACL status bits may overlap HIXL statuses.
 * NO_VISIBLE_DEVICE is synthetic UNSUPPORTED, not an ACL error. */
#define AFS_HIXL_STEP_UNKNOWN 0U
#define AFS_HIXL_STEP_ACL_INIT 1U
#define AFS_HIXL_STEP_DEVICE_COUNT 2U
#define AFS_HIXL_STEP_NO_VISIBLE_DEVICE 3U
#define AFS_HIXL_STEP_SET_DEVICE 4U
#define AFS_HIXL_STEP_CREATE_CONTEXT 5U
#define AFS_HIXL_STEP_SET_CONTEXT 6U
#define AFS_HIXL_STEP_VERSION_UNSUPPORTED 7U
#define AFS_HIXL_STEP_UNSUPPORTED_SOC 8U
#define AFS_HIXL_STEP_DOMAIN_LOOKUP 9U
#define AFS_HIXL_STEP_ENGINE_INITIALIZE 10U
#define AFS_HIXL_STEP_ALLOCATION_REGISTRATION 11U
#define AFS_HIXL_STEP_FABRIC_PROVIDER 12U

/* Per-lane startup snapshot. Empty string / 0 means unknown.
 * Allocator: 1 = ADXL, 2 = external ACL VMM, 0 = not a Fabric lane. */
typedef struct afs_hixl_capability_snapshot {
    char linux_kernel[128];
    char hdk[128];
    char cann_runtime[128];
    char hixl[128];
    uint8_t reserved[128]; /* Keep the ABI v1 output size and field offsets stable. */
    char soc[128];
    uint32_t auto_connect;
    uint32_t client_server_comm;
    uint32_t allocator;
} afs_hixl_capabilities_t;

/* All fields use UNSET for omission. Unfold is 0 for Host, 1 for AICPU. */
#define AFS_HIXL_FABRIC_OPTION_UNSET UINT32_MAX
typedef struct afs_hixl_fabric_options {
    uint32_t enable_aicpu_unfold;
    uint32_t task_streams;
    uint32_t max_capacity_tb;
    uint32_t start_address_tb;
    uint32_t max_transfer_count_per_batch;
} afs_hixl_fabric_options_t;

/* UB CTP requires zero listener and zero pool dimensions.
 * Only UB CTP accepts a non-default link priority.
 * On success, out_hccs_domain_id holds the ACL super-pod ID for HCCS and UB CTP.
 * Pool dimensions are both zero for direct RoCE and HCCS FabricMem, or both
 * positive for relay. HCCS FabricMem requires device_listen_port = 0.
 * FabricMem rounds each receive and export allocation and registration up to
 * a multiple of 1 GiB. Padding is never exposed as additional slots.
 * Both entry points use unregistered ordinary Host pages for all RoCE and
 * HCCS BufferPool receive and export slots. Ordinary pages use 2 MiB virtual
 * address alignment without requiring huge pages.
 * AFS passes 4 MiB per slot. Both ABI entry points validate window_bytes.
 * UB CTP may register up to eight such slots together within each pool.
 * Returned addresses still identify independent, non-overlapping slots.
 * fabric_options must be NULL outside FabricMem. NULL keeps all SDK defaults.
 * RoCE relay requires HCCL_INTRA_ROCE_ENABLE=1,
 * HCCL_INTRA_PCIE_ENABLE=0 and HCCL_INTER_HCCS_DISABLE=TRUE before SDK startup.
 * On failure, a non-null out_runtime marks retained resources after incomplete
 * cleanup. It is quarantined and must never permit an unsupported fallback. */
uint32_t afs_hixl_start_v1(int32_t device_id,
                           const char *engine_id,
                           uint32_t device_listen_port,
                           size_t window_bytes,
                           size_t receive_slots,
                           size_t export_slots,
                           uint32_t transport,
                           size_t buffer_pool_count,
                           size_t buffer_pool_size_mib,
                           const afs_hixl_fabric_options_t *fabric_options,
                           uint32_t link_priority,
                           afs_hixl_capabilities_t *out_capabilities,
                           uint64_t *out_hccs_domain_id,
                           void **out_runtime,
                           char *error,
                           size_t error_len);

/* Optional ABI 1 direct Host startup. Selects Device RoCE on Ascend910B and
 * supported A3 devices, or UB CTP on Ascend950 (ignores roce_listen_port).
 * reply_receives: 0 for ACL Host receives, 1 for ordinary Host reply pages.
 * Required out_transport reports the selected transport only on success, 0
 * on failure. The same retained-runtime quarantine rules as start_v1 apply. */
uint32_t afs_hixl_start_auto_direct_v1(int32_t device_id,
                                       const char *engine_id,
                                       uint32_t roce_listen_port,
                                       size_t window_bytes,
                                       size_t receive_slots,
                                       size_t export_slots,
                                       uint32_t reply_receives,
                                       uint32_t *out_transport,
                                       afs_hixl_capabilities_t *out_capabilities,
                                       uint64_t *out_hccs_domain_id,
                                       void **out_runtime,
                                       char *error,
                                       size_t error_len);

/* Optional ABI 1 entry point. Supports both BufferPool relays, not FabricMem.
 * Direct RoCE and UB CTP register ordinary Host pages for receives here;
 * afs_hixl_start_v1 uses registered ACL Host receives for those direct transports.
 * Both entry points use registered ACL Host exports for direct RoCE and UB CTP. */
uint32_t afs_hixl_start_reply_receives_v1(int32_t device_id,
                                          const char *engine_id,
                                          uint32_t device_listen_port,
                                          size_t window_bytes,
                                          size_t receive_slots,
                                          size_t export_slots,
                                          uint32_t transport,
                                          size_t buffer_pool_count,
                                          size_t buffer_pool_size_mib,
                                          const afs_hixl_fabric_options_t *fabric_options,
                                          uint32_t link_priority,
                                          afs_hixl_capabilities_t *out_capabilities,
                                          uint64_t *out_hccs_domain_id,
                                          void **out_runtime,
                                          char *error,
                                          size_t error_len);

/* AFS_HIXL_QUARANTINED means the Fabric or UB CTP connection outcome was uncertain or
 * the generation was already quarantined. Other failures do not carry this
 * meaning. */
uint32_t afs_hixl_connect(void *runtime,
                          const char *peer,
                          uint32_t timeout_ms,
                          char *error,
                          size_t error_len);

/* UB CTP only. An absent peer is already closed. Pending READs on this peer
 * return RESOURCE_EXHAUSTED without entering the SDK. Any SDK failure retains
 * the peer and generation and returns AFS_HIXL_QUARANTINED. */
uint32_t afs_hixl_disconnect(void *runtime,
                             const char *peer,
                             uint32_t timeout_ms,
                             char *error,
                             size_t error_len);

/* Pins a free export slot without copying into it and returns its address.
 * The caller owns the first `len` bytes until afs_hixl_release_export; the slot
 * stays allocated for that whole time because shutdown refuses a pinned slot. */
uint32_t afs_hixl_reserve_export(void *runtime,
                                 uint64_t slot_id,
                                 uint64_t generation,
                                 size_t len,
                                 afs_hixl_window_t *out,
                                 char *error,
                                 size_t error_len);

uint32_t afs_hixl_release_export(void *runtime,
                                 uint64_t slot_id,
                                 uint64_t generation,
                                 char *error,
                                 size_t error_len);

/* All windows are submitted through one TransferSync call.
 * On success every slot stays pinned and `slot_addresses` receives one address
 * per window, in window order, for the caller to copy from before it calls
 * afs_hixl_release_receives.  dispatch_started distinguishes pre-entry
 * rejection from an uncertain native outcome; failure after entry retains Host
 * windows, any relay HBM pools, and the engine. */
uint32_t afs_hixl_read_sync_batch(void *runtime,
                                  const char *peer,
                                  const afs_hixl_batch_window_t *windows,
                                  size_t count,
                                  uint64_t *slot_addresses,
                                  uint32_t timeout_ms,
                                  uint32_t *dispatch_started,
                                  uint64_t *sdk_transfer_ns,
                                  char *error,
                                  size_t error_len);

/* Optional ABI 1 extension for async READ on the same owner thread. Direct
 * RoCE, UB CTP and HCCS FabricMem are supported; BufferPool relay is refused.
 * Submit copies the descriptors and owns the SDK request. A successful submit
 * returns a nonzero runtime-local ID; dispatch_started is set at SDK entry
 * even on failure. timeout_ms is one deadline including submit and polling.
 * Poll requires the submitted count. SUCCESS with complete == 0 leaves
 * addresses untouched. SUCCESS with complete == 1 consumes the ID and returns
 * addresses in descriptor order, pinned until afs_hixl_release_receives.
 * An uncertain SDK outcome (including timeout while waiting) retains the
 * request and quarantines the runtime. No cancel or cleanup is permitted. */
uint32_t afs_hixl_submit_read(void *runtime,
                              const char *peer,
                              const afs_hixl_batch_window_t *windows,
                              size_t count,
                              uint32_t timeout_ms,
                              uint64_t *request_id,
                              uint32_t *dispatch_started,
                              char *error,
                              size_t error_len);

uint32_t afs_hixl_poll_read(void *runtime,
                            uint64_t request_id,
                            uint64_t *addresses,
                            size_t count,
                            uint32_t *complete,
                            uint64_t *sdk_transfer_ns,
                            char *error,
                            size_t error_len);

/* Copies `bytes` into native Host slots, submits one WRITE and waits for
 * completion. Rust payload storage is never used by DMA. On failure after
 * dispatch_started is set, the slots and engine are retained. */
uint32_t afs_hixl_write_batch(void *runtime,
                              const char *peer,
                              const afs_hixl_batch_window_t *windows,
                              size_t count,
                              const uint8_t *bytes,
                              size_t len,
                              uint32_t timeout_ms,
                              uint32_t *dispatch_started,
                              char *error,
                              size_t error_len);

/* Frees receive slots a completed READ left pinned.  Every slot must be pinned;
 * the call validates the whole array before changing any slot. */
uint32_t afs_hixl_release_receives(void *runtime,
                                   const uint64_t *slot_ids,
                                   size_t count,
                                   char *error,
                                   size_t error_len);

/* AFS_HIXL_QUARANTINED permanently blocks cleanup. Other failures may
 * be retried after pending work drains or a retryable cleanup error clears. */
uint32_t afs_hixl_shutdown(void *runtime, char *error, size_t error_len);

/* Only call after afs_hixl_shutdown succeeds.  An uncertain runtime must be
 * retained and never passed to this function. */
void afs_hixl_destroy(void *runtime);

#ifdef __cplusplus
}
#endif

#endif
