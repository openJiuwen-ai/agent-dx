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

/* One active FabricMem export reservation and its remote WRITE destination. */
typedef struct afs_hixl_export_write {
    uint64_t slot_id;
    uint64_t generation;
    uint64_t remote_address;
    size_t length;
} afs_hixl_export_write_t;

#define AFS_HIXL_MAX_BATCH_WINDOWS 64U

/* Bridge status for a permanently retained runtime generation. No operation,
 * including shutdown, may retry SDK work on this generation. */
#define AFS_HIXL_QUARANTINED UINT32_MAX

#define AFS_HIXL_TRANSPORT_ROCE 1U
#define AFS_HIXL_TRANSPORT_HCCS 2U
#define AFS_HIXL_TRANSPORT_HCCS_FABRIC 3U

/* Increment when changing an exported signature, shared layout or mode contract. */
#define AFS_HIXL_ABI_VERSION 3U
uint32_t afs_hixl_abi_version(void);

/* All fields use UNSET for omission. Unfold is 0 for Host, 1 for AICPU. */
#define AFS_HIXL_FABRIC_OPTION_UNSET UINT32_MAX
typedef struct afs_hixl_fabric_options {
    uint32_t enable_aicpu_unfold;
    uint32_t task_streams;
    uint32_t max_capacity_tb;
    uint32_t start_address_tb;
    uint32_t max_transfer_count_per_batch;
} afs_hixl_fabric_options_t;

/* Pool dimensions are both zero for direct RoCE and HCCS FabricMem, or both
 * positive for relay. HCCS FabricMem requires device_listen_port = 0.
 * fabric_options must be NULL outside FabricMem. NULL keeps all SDK defaults.
 * RoCE relay requires HCCL_INTRA_ROCE_ENABLE=1,
 * HCCL_INTRA_PCIE_ENABLE=0 and HCCL_INTER_HCCS_DISABLE=TRUE before SDK startup.
 * On failure, a non-null out_runtime marks retained resources after incomplete
 * cleanup. It is quarantined and must never permit an unsupported fallback. */
uint32_t afs_hixl_start(int32_t device_id,
                        const char *engine_id,
                        uint32_t device_listen_port,
                        size_t window_bytes,
                        size_t receive_slots,
                        size_t export_slots,
                        uint32_t transport,
                        size_t buffer_pool_count,
                        size_t buffer_pool_size_mib,
                        const afs_hixl_fabric_options_t *fabric_options,
                        uint64_t *out_hccs_domain_id,
                        void **out_runtime,
                        char *error,
                        size_t error_len);

/* AFS_HIXL_QUARANTINED means the Fabric connection outcome was uncertain or
 * the generation was already quarantined. Other failures do not carry this
 * meaning. */
uint32_t afs_hixl_connect(void *runtime,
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

/* Optional ABI 3 extension for async READ on the same owner thread. Direct
 * RoCE and HCCS FabricMem are supported; BufferPool relay is refused.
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

/* Optional ABI 3 extension for async WRITE on the ACL owner thread. Direct
 * RoCE and HCCS FabricMem are supported; BufferPool relay is refused.
 * Submit copies the descriptors and payload into native storage.
 * Successful submits return nonzero IDs and may be polled in any order.
 * Pending writes own their staging slots; distinct requests need distinct
 * slots. The caller must keep each remote destination valid through completion.
 * dispatch_started is set at SDK entry, even on failure. timeout_ms covers
 * submit and polling. An uncertain SDK outcome quarantines the generation,
 * retaining all pending requests and their resources without retry or cleanup.
 * Poll success with complete == 0 leaves the request pending. complete == 1
 * consumes the ID and frees its staging slots. */
uint32_t afs_hixl_submit_write(void *runtime,
                               const char *peer,
                               const afs_hixl_batch_window_t *windows,
                               size_t count,
                               const uint8_t *bytes,
                               size_t len,
                               uint32_t timeout_ms,
                               uint64_t *request_id,
                               uint32_t *dispatch_started,
                               char *error,
                               size_t error_len);

uint32_t afs_hixl_poll_write(void *runtime,
                             uint64_t request_id,
                             uint32_t *complete,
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

/* Synchronously writes from an active registered FabricMem export. The caller
 * holds exclusive ownership of the source through the call. `window` supplies
 * the remote address and length; its slot_id is ignored. Success means the
 * whole range completed and leaves the source pinned. A pre-dispatch error
 * leaves ownership unchanged. A post-entry error fences the runtime and retains
 * the source and engine; the caller must quarantine rather than release. */
uint32_t afs_hixl_write_export(void *runtime,
                               const char *peer,
                               uint64_t slot_id,
                               uint64_t generation,
                               const afs_hixl_batch_window_t *window,
                               uint32_t timeout_ms,
                               uint32_t *dispatch_started,
                               char *error,
                               size_t error_len);

/* Optional ABI 3 extension. Writes directly from active registered exports in
 * one synchronous SDK call. Sources must be distinct and exclusively held;
 * remote destinations must be nonoverlapping and valid through completion.
 * Success leaves sources pinned. A pre-dispatch error leaves ownership unchanged.
 * A post-entry error fences the runtime and retains all sources and the engine;
 * the caller must quarantine rather than release. */
uint32_t afs_hixl_write_exports(void *runtime,
                                const char *peer,
                                const afs_hixl_export_write_t *windows,
                                size_t count,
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

/* AFS_HIXL_QUARANTINED permanently blocks runtime cleanup. Other failures may
 * be retried after pending work drains or a retryable cleanup error clears. */
uint32_t afs_hixl_shutdown(void *runtime, char *error, size_t error_len);

/* Only call after afs_hixl_shutdown succeeds.  An uncertain runtime must be
 * retained and never passed to this function. */
void afs_hixl_destroy(void *runtime);

#ifdef __cplusplus
}
#endif

#endif
