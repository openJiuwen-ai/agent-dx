/*
 * AFS HIXL rH2H bridge.  This file is deliberately small: the AFS control
 * plane owns authorization and this layer owns only ACL/HIXL resources.
 */
#include "hixl.h"
#include "hixl_capabilities.h"
#include "hixl_fabric.h"
#include "hixl_numa.h"

#include <acl/acl_rt.h>
#include <hixl/hixl.h>
#include <hixl/hixl_types.h>

#include <algorithm>
#include <cerrno>
#include <charconv>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <cstdlib>
#include <exception>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <new>
#include <set>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>
#ifdef AFS_HIXL_TEST_FAULT_INJECTION
#include <thread>
#endif

namespace {

constexpr uint32_t kSuccess = hixl::SUCCESS;
constexpr uint32_t kParamInvalid = hixl::PARAM_INVALID;
constexpr uint32_t kTimeout = hixl::TIMEOUT;
constexpr uint32_t kNotConnected = hixl::NOT_CONNECTED;
constexpr uint32_t kFailed = hixl::FAILED;
constexpr uint32_t kUnsupported = hixl::UNSUPPORTED;
constexpr uint32_t kResourceExhausted = hixl::RESOURCE_EXHAUSTED;
// Align ordinary Host slots without requesting huge pages. On A5 UB CTP
// the device mapping preserves the host address offset within 2 MiB.
constexpr size_t kHostPageAlignment = 2U * 1024U * 1024U;
constexpr size_t kMaxWindowBytes = 4U * 1024U * 1024U;
constexpr size_t kMaxPoolBytes = 512U * 1024U * 1024U;
// Mirrors MAX_HOST_SLOTS_PER_POOL in the Rust runtime.
constexpr size_t kMaxHostSlotsPerPool = 4096;
// Preserve the existing per-lane admission limit even when UB batches registrations.
constexpr size_t kMaxDirectRegistrations = 4000;

constexpr uint32_t kUnset = AFS_HIXL_FABRIC_OPTION_UNSET;

bool valid_fabric_options(const afs_hixl_fabric_options_t &options) {
    const auto in_range = [](uint32_t value, uint32_t min, uint32_t max) {
        return value == kUnset || (value >= min && value <= max);
    };
    return in_range(options.enable_aicpu_unfold, 0, 1) &&
           in_range(options.task_streams, 1, 8) &&
           (options.task_streams == kUnset || options.task_streams == 1 || options.enable_aicpu_unfold == 0) &&
           in_range(options.max_capacity_tb, 1, 1024) &&
           in_range(options.start_address_tb, 0, 1024) &&
           in_range(options.max_transfer_count_per_batch, 1, 1920);
}

std::string fabric_config_json(const afs_hixl_fabric_options_t &options) {
    std::string json = "{";
    const auto append = [&](const char *key, uint32_t value, bool boolean = false) {
        if (value == kUnset) {
            return;
        }
        if (json.size() > 1) {
            json += ',';
        }
        json += '"';
        json += key;
        json += "\":";
        json += boolean ? (value == 0 ? "false" : "true") : std::to_string(value);
    };
    append("fabric_memory.enable_aicpu_unfold", options.enable_aicpu_unfold, true);
    append("fabric_memory.task_stream_num", options.task_streams);
    append("fabric_memory.max_capacity", options.max_capacity_tb);
    append("fabric_memory.start_address", options.start_address_tb);
    append("transfer_config.max_transfer_count_per_batch", options.max_transfer_count_per_batch);
    return json.size() == 1 ? std::string{} : json + '}';
}

struct FabricSlab {
    void *base = nullptr;
    size_t extent = 0;
    hixl::MemHandle handle = nullptr;
    bool registered = false;
};

struct HostSlot {
    // Only the head of a UB allocation owns its storage and SDK handle.
    bool borrowed = false;
    bool posix_allocated = false;
    void *address = nullptr;
    size_t length = 0;
    hixl::MemHandle handle = nullptr;
    bool registered = false;
    bool in_use = false;
    bool async_pending = false;
    bool quarantined = false;
};

struct BatchPlan {
    std::vector<size_t> slot_ids;
    std::vector<hixl::TransferOpDesc> descriptors;
};

using AsyncClock = std::chrono::steady_clock;

struct PendingRead {
    PendingRead(BatchPlan &&batch, const char *peer, AsyncClock::time_point expires)
        : plan(std::move(batch)), remote(peer), deadline(expires) {}

    BatchPlan plan;
    hixl::AscendString remote;
    hixl::TransferArgs args{};
    hixl::TransferReq req{};
    AsyncClock::time_point deadline;
    AsyncClock::time_point sdk_start;
};

struct Runtime {
    // Keep the provider loaded until after the engine object is destroyed.
    afs_hixl_fabric::Provider fabric_provider;
    hixl::Hixl engine;
    int32_t device_id = -1;
    aclrtContext context = nullptr;
    bool context_created = false;
    bool acl_process_lease = false;
    bool acl_device_lease = false;
    bool engine_initialized = false;
    bool poisoned = false;
    bool clean = false;
    bool relay = false;
    bool fabric = false;
    bool ub_ctp = false;
    bool shutting_down = false;
    FabricSlab fabric_receive;
    FabricSlab fabric_export;
    uint64_t hccs_domain_id = 0;
    size_t window_bytes = 0;
    std::vector<HostSlot> receive;
    std::vector<HostSlot> exports;
    // Map nodes keep SDK inputs and the request handle stable until completion.
    std::map<uint64_t, PendingRead> pending_reads;
    uint64_t next_read_id = 1;
    std::set<std::string> peers;
};

struct SharedAclState {
    std::mutex mutex;
    size_t process_leases = 0;
    bool owns_process_init = false;
    bool visibility_confirmed = false;
    std::map<int32_t, size_t> device_leases;
};

SharedAclState &shared_acl_state() {
    static SharedAclState state;
    return state;
}

int write_error(char *out, size_t capacity, const char *message) {
    if (out != nullptr && capacity != 0) {
        const size_t length = std::strlen(message);
        const size_t copied = std::min(length, capacity - 1);
        std::memcpy(out, message, copied);
        out[copied] = '\0';
    }
    return -1;
}

// Only a prerelease of the floor itself falls below 9.2.0. A vendor patch
// (9.2.0.P257) or a prerelease of a later version (9.3.0-beta.1) is newer.
bool meets_sdk_floor(int32_t device_id, const char *package, const char *version) {
    const char *cursor = version;
    const char *end = version + std::strlen(version);
    auto component = [&](unsigned &value) {
        const auto parsed = std::from_chars(cursor, end, value);
        cursor = parsed.ptr;
        return parsed.ec == std::errc{};
    };
    unsigned major = 0, minor = 0, patch = 0;
    if (component(major) && cursor != end && *cursor++ == '.' && component(minor) &&
        (cursor == end || *cursor == '.' || *cursor == '-' || *cursor == '+')) {
        if (major != 9) { return major > 9; }
        if (minor != 2) { return minor > 2; }
        if (cursor == end || *cursor != '.') { return true; }
        ++cursor;
        if (component(patch)) { return patch > 0 || cursor == end || *cursor != '-'; }
    }
    // Startup may fail before Node can publish a lane snapshot.
    std::fprintf(stderr, "AFS_HIXL_VERSION warning: device=%d package=%s version %s%s\n",
                 device_id, package, *version ? "unparseable: " : "unavailable", version);
    return true;
}

uint32_t acl_status(aclError status, char *error, size_t error_len, const char *operation) {
    if (status == ACL_SUCCESS) {
        return kSuccess;
    }
    std::string message(operation);
    message.append(" failed with ACL status ");
    message.append(std::to_string(static_cast<uint32_t>(status)));
    write_error(error, error_len, message.c_str());
    return static_cast<uint32_t>(status);
}

uint64_t elapsed_nanoseconds(std::chrono::steady_clock::time_point start,
                             std::chrono::steady_clock::time_point end) {
    const auto elapsed = std::chrono::duration_cast<std::chrono::nanoseconds>(end - start).count();
    return elapsed > 0 ? static_cast<uint64_t>(elapsed) : 0;
}

uint32_t acquire_acl_leases(Runtime *runtime, uint8_t &step, char *error, size_t error_len) {
    SharedAclState &state = shared_acl_state();
    std::lock_guard<std::mutex> lock(state.mutex);
    if (!runtime->acl_process_lease) {
        if (state.process_leases == 0) {
            const aclError init_status = aclInit(nullptr);
            if (init_status == ACL_SUCCESS) {
                state.owns_process_init = true;
            } else if (init_status == ACL_ERROR_REPEAT_INITIALIZE) {
                state.owns_process_init = false;
            } else {
                step = AFS_HIXL_STEP_ACL_INIT;
                return acl_status(init_status, error, error_len, "aclInit");
            }
        }
        if (state.process_leases == std::numeric_limits<size_t>::max()) {
            write_error(error, error_len, "ACL process lease count exhausted");
            return kResourceExhausted;
        }
        ++state.process_leases;
        runtime->acl_process_lease = true;
        // Hold the process lease through rollback, including a failed visibility
        // probe. Share one successful probe across lanes, never a device choice.
        if (state.process_leases == 1) {
            uint32_t count = 0;
            const aclError status = aclrtGetDeviceCount(&count);
            if (status != ACL_SUCCESS) {
                step = AFS_HIXL_STEP_DEVICE_COUNT;
                return acl_status(status, error, error_len, "aclrtGetDeviceCount");
            }
            if (count == 0) {
                step = AFS_HIXL_STEP_NO_VISIBLE_DEVICE;
                write_error(error, error_len, "aclrtGetDeviceCount reported no visible devices");
                return kUnsupported;
            }
            state.visibility_confirmed = true;
        } else if (!state.visibility_confirmed) {
            // A failed first probe still owns a lease until cleanup completes.
            write_error(error, error_len, "ACL visibility probe rollback incomplete");
            return kFailed;
        }
    }
    if (!runtime->acl_device_lease) {
        auto [device, inserted] = state.device_leases.try_emplace(runtime->device_id, 0);
        if (device->second == std::numeric_limits<size_t>::max()) {
            if (inserted) {
                state.device_leases.erase(device);
            }
            write_error(error, error_len, "ACL device lease count exhausted");
            return kResourceExhausted;
        }
        aclError status = aclrtSetDevice(runtime->device_id);
        if (status != ACL_SUCCESS) {
            if (inserted) {
                state.device_leases.erase(device);
            }
            step = AFS_HIXL_STEP_SET_DEVICE;
            return acl_status(status, error, error_len, "aclrtSetDevice");
        }
        ++device->second;
        runtime->acl_device_lease = true;
    }
    return kSuccess;
}

uint32_t release_acl_leases(Runtime *runtime, char *error, size_t error_len) {
    SharedAclState &state = shared_acl_state();
    std::lock_guard<std::mutex> lock(state.mutex);
    if (runtime->acl_device_lease) {
        auto device = state.device_leases.find(runtime->device_id);
        if (device == state.device_leases.end() || device->second == 0) {
            write_error(error, error_len, "ACL device lease is missing during release");
            return kFailed;
        }
        if (device->second == 1) {
            const aclError status = aclrtResetDevice(runtime->device_id);
            if (status != ACL_SUCCESS) {
                return acl_status(status, error, error_len, "aclrtResetDevice");
            }
            state.device_leases.erase(device);
        } else {
            --device->second;
        }
        runtime->acl_device_lease = false;
    }
    if (runtime->acl_process_lease) {
        if (state.process_leases == 0) {
            write_error(error, error_len, "ACL process lease is missing during release");
            return kFailed;
        }
        if (state.process_leases == 1 && state.owns_process_init) {
            const aclError status = aclFinalize();
            if (status != ACL_SUCCESS) {
                return acl_status(status, error, error_len, "aclFinalize");
            }
            state.owns_process_init = false;
        }
        --state.process_leases;
        runtime->acl_process_lease = false;
        if (state.process_leases == 0) {
            state.visibility_confirmed = false;
            state.owns_process_init = false;
        }
    }
    return kSuccess;
}

uint32_t check_runtime(Runtime *runtime, char *error, size_t error_len) {
    if (runtime == nullptr || runtime->clean) {
        write_error(error, error_len, "invalid or finalized HIXL runtime");
        return kParamInvalid;
    }
    if (runtime->poisoned) {
        write_error(error, error_len, "HIXL runtime generation is quarantined");
        return kFailed;
    }
    if (runtime->shutting_down) {
        write_error(error, error_len, "HIXL runtime shutdown has started");
        return kFailed;
    }
    return kSuccess;
}

uint32_t cleanup_fabric_slabs(Runtime *runtime, char *error, size_t error_len) {
    const auto slabs = {&runtime->fabric_receive, &runtime->fabric_export};
    for (auto *slab : slabs) {
        if (slab->registered) {
            const auto status = runtime->engine.DeregisterMem(slab->handle);
            if (status != kSuccess) {
                if (status == kTimeout) {
                    runtime->poisoned = true;
                    write_error(error, error_len, "HIXL FabricMem slab deregistration timed out; outcome unknown");
                    return AFS_HIXL_QUARANTINED;
                }
                write_error(error, error_len, "HIXL FabricMem slab deregistration failed");
                return status;
            }
            slab->registered = false;
            slab->handle = nullptr;
        }
    }
    for (auto *slab : slabs) {
        if (slab->base != nullptr) {
            const auto status = runtime->fabric_provider.free(slab->base, error, error_len);
            if (status != kSuccess) {
                if (status == afs_hixl_fabric::kOwnershipUnknown || status == kTimeout) {
                    runtime->poisoned = true;
                    return AFS_HIXL_QUARANTINED;
                }
                return status;
            }
            slab->base = nullptr;
        }
    }
    return kSuccess;
}

// Direct slots must be deregistered first. Fabric slots borrow their slab and never enter here.
aclError free_host_slot(HostSlot &slot) {
    if (slot.borrowed || slot.address == nullptr) { return ACL_SUCCESS; }
    if (slot.posix_allocated) {
        std::free(slot.address);
    } else {
        const auto status = aclrtFreeHost(slot.address);
        if (status != ACL_SUCCESS) { return status; }
    }
    slot.address = nullptr;
    return ACL_SUCCESS;
}

bool finalize_and_release_ub_storage(Runtime *runtime) {
    if (runtime->engine_initialized) {
        runtime->engine.Finalize();
        runtime->engine_initialized = false;
    }
    // UB server channels can still reference either pool until Finalize joins them.
    // Keep the same ordering during partial startup rollback and normal shutdown.
    if (runtime->ub_ctp) {
        for (auto *pool : {&runtime->receive, &runtime->exports}) {
            for (auto &slot : *pool) {
                if (free_host_slot(slot) != ACL_SUCCESS) { return false; }
            }
        }
    }
    return true;
}

bool startup_cleanup(Runtime *runtime) noexcept try {
    if (runtime == nullptr) {
        return true;
    }
    if (runtime->poisoned) {
        return false;
    }
    if (runtime->fabric) {
        // Fabric slots borrow addresses; only the slab owns the allocation.
        if (cleanup_fabric_slabs(runtime, nullptr, 0) != kSuccess) {
            return false;
        }
    } else {
        bool clean = true;
        for (auto *pool : {&runtime->receive, &runtime->exports}) {
            for (HostSlot &slot : *pool) {
                if (slot.registered && runtime->engine_initialized) {
                    const hixl::Status status = runtime->engine.DeregisterMem(slot.handle);
                    if (status != kSuccess) {
                        if (runtime->ub_ctp) { return false; }
                        clean = false;
                        continue;
                    }
                    slot.registered = false;
                    slot.handle = nullptr;
                }
                if (!runtime->ub_ctp && !slot.registered && free_host_slot(slot) != ACL_SUCCESS) {
                    clean = false;
                }
            }
        }
        if (!clean) {
            return false;
        }
    }
    if (!finalize_and_release_ub_storage(runtime)) { return false; }
    if (runtime->context_created) {
        if (aclrtDestroyContext(runtime->context) != ACL_SUCCESS) {
            return false;
        }
        runtime->context = nullptr;
        runtime->context_created = false;
    }
    if (release_acl_leases(runtime, nullptr, 0) != kSuccess) {
        return false;
    }
    return true;
} catch (...) {
    return false;
}

void cleanup_failed_start(std::unique_ptr<Runtime> &holder, void **out_runtime) noexcept {
    if (holder != nullptr && !startup_cleanup(holder.get())) {
        holder->poisoned = true;
        *out_runtime = holder.release();
    }
}

uint32_t initialize_acl(Runtime *runtime, uint8_t &step, char *error, size_t error_len) {
    uint32_t status = acquire_acl_leases(runtime, step, error, error_len);
    if (status != kSuccess) {
        return status;
    }
    const aclError context_status = aclrtCreateContext(&runtime->context, runtime->device_id);
    if (context_status != ACL_SUCCESS) {
        step = AFS_HIXL_STEP_CREATE_CONTEXT;
        return acl_status(context_status, error, error_len, "aclrtCreateContext");
    }
    runtime->context_created = true;
    const aclError current_status = aclrtSetCurrentContext(runtime->context);
    if (current_status != ACL_SUCCESS) { step = AFS_HIXL_STEP_SET_CONTEXT; }
    return acl_status(current_status, error, error_len, "aclrtSetCurrentContext");
}

uint32_t register_fabric_slab(Runtime *runtime,
                              FabricSlab &slab,
                              std::vector<HostSlot> &slots,
                              char *error,
                              size_t error_len) try {
    // Start has already checked the combined logical size before resizing the pools.
    const size_t logical_bytes = slots.size() * runtime->window_bytes;
    constexpr size_t alignment = afs_hixl_fabric::kAllocationAlignment;
    const size_t remainder = logical_bytes % alignment;
    const size_t padding = remainder == 0 ? 0 : alignment - remainder;
    if (logical_bytes > std::numeric_limits<size_t>::max() - padding) {
        write_error(error, error_len, "HIXL FabricMem slab size overflows after alignment");
        return kParamInvalid;
    }
    slab.extent = logical_bytes + padding;
    auto status = runtime->fabric_provider.allocate(slab.extent, &slab.base, error, error_len);
    if (status != kSuccess) {
        // A failed call leaving an output does not prove it owns a valid allocation.
        runtime->poisoned = slab.base != nullptr || status == afs_hixl_fabric::kOwnershipUnknown ||
                            status == kTimeout;
        return status;
    }
    const auto base = reinterpret_cast<uintptr_t>(slab.base);
    if (base == 0 || slab.extent > std::numeric_limits<uintptr_t>::max() - base) {
        runtime->poisoned = true;
        write_error(error, error_len, "HIXL FabricMem allocation did not return a valid address range");
        return kFailed;
    }
    std::memset(slab.base, 0, slab.extent);
    // ADXL tracks the allocation by its original base. Registering individual
    // slots can require an external-memory API absent from older drivers.
    const hixl::MemDesc descriptor{base, slab.extent};
    status = runtime->engine.RegisterMem(descriptor, hixl::MEM_HOST, slab.handle);
    if (status != kSuccess) {
        // A null handle does not prove that legacy ADXL still owns the backing.
        runtime->poisoned = slab.handle != nullptr || status == kTimeout ||
                            !runtime->fabric_provider.can_free_after_null_registration_failure();
        write_error(error, error_len, runtime->poisoned
            ? "HIXL RegisterMem(MEM_HOST) failed; FabricMem ownership unproven"
            : "HIXL RegisterMem(MEM_HOST) for FabricMem slab failed");
        return status;
    }
    if (slab.handle == nullptr) {
        runtime->poisoned = true;
        write_error(error, error_len, "HIXL FabricMem slab registration did not return a handle");
        return kFailed;
    }
    slab.registered = true;
    for (size_t index = 0; index < slots.size(); ++index) {
        slots[index].address = static_cast<unsigned char *>(slab.base) + index * runtime->window_bytes;
        slots[index].length = runtime->window_bytes;
    }
    return kSuccess;
} catch (...) {
    // An exception at either SDK entry point can leave hidden allocator or
    // registration state. Do not touch either slab in startup rollback.
    runtime->poisoned = true;
    throw;
}

uint32_t register_pool(Runtime *runtime,
                       std::vector<HostSlot> &pool,
                       bool for_export,
                       bool reply_receives,
                       afs_hixl_numa::HostNode numa_node,
                       char *error,
                       size_t error_len) {
    // Each UB registration has device-side setup and teardown costs. Bound
    // contiguous allocations to 32 MiB, keeping receive and export pools separate.
    // Other window sizes retain their original alignment and allocation contract.
    constexpr size_t kUbGroupSlots = 8;
    const size_t stride = runtime->ub_ctp && runtime->window_bytes == kMaxWindowBytes &&
                          pool.size() >= kUbGroupSlots ? kUbGroupSlots : 1;
    for (size_t first = 0; first < pool.size(); first += stride) {
        HostSlot &slot = pool[first];
        const size_t count = std::min(stride, pool.size() - first);
        // start validates the combined pool byte count before allocating either pool.
        const size_t allocation_bytes = count * runtime->window_bytes;
        afs_hixl_numa::ScopedPreference preference(numa_node.id);
        slot.posix_allocated = runtime->relay || (reply_receives && !for_export);
        aclError status = ACL_SUCCESS;
        int posix_result = 0;
        if (slot.posix_allocated) {
            posix_result = posix_memalign(&slot.address, kHostPageAlignment, allocation_bytes);
        } else {
            status = aclrtMallocHost(&slot.address, allocation_bytes);
            if (runtime->ub_ctp && status != ACL_SUCCESS && slot.address != nullptr) {
                runtime->poisoned = true;
            }
        }
        if (status == ACL_SUCCESS && posix_result == 0) {
            slot.length = runtime->window_bytes;
            // First-touch ordinary pages here even under inherited policy.
            // Exports must be initialized before Rust borrows them as a byte slice.
            if (slot.posix_allocated || for_export || preference.applied()) {
                std::memset(slot.address, 0, allocation_bytes);
            }
        }
        if (&slot == &pool.front() && !for_export) {
            std::fprintf(stderr, "AFS_HIXL_NUMA device=%d node=%d policy=%s source=%s\n", runtime->device_id,
                         numa_node.id, preference.applied() ? "preferred" : "inherited", numa_node.source);
        }
        if (!preference.restore()) {
            write_error(error, error_len, "failed to restore HIXL owner thread memory policy");
            return kFailed;
        }
        if (posix_result != 0) {
            write_error(error, error_len, "posix_memalign failed for HIXL Host slot");
            return posix_result == ENOMEM ? kResourceExhausted : kFailed;
        }
        if (status != ACL_SUCCESS) { return acl_status(status, error, error_len, "aclrtMallocHost"); }
        if (runtime->relay) {
            // Unregistered Host addresses select the SDK's BufferPool relay
            // path. Registering these would accidentally select direct H2H.
            continue;
        }
        // RegisterMem has no access-mode flags. The MEM_HOST registration
        // serves both remote READ exports and remote WRITE destinations.
        hixl::MemDesc descriptor{reinterpret_cast<uintptr_t>(slot.address), allocation_bytes};
        // A failed endpoint rollback can leave a device mapping even without a handle.
        runtime->poisoned = runtime->ub_ctp;
        const hixl::Status register_status =
            runtime->engine.RegisterMem(descriptor, hixl::MEM_HOST, slot.handle);
        if (register_status != kSuccess || (runtime->ub_ctp && slot.handle == nullptr)) {
            write_error(error, error_len, runtime->ub_ctp ? "UB CTP Host mapping uncertain; generation retained" :
                                                           "HIXL RegisterMem(MEM_HOST) failed");
            return register_status == kSuccess ? kFailed : register_status;
        }
        slot.registered = true;
        runtime->poisoned = false;
        // Publish disjoint, slot-sized views only after registration is certain.
        // in_use, async_pending and quarantine remain per logical slot.
        for (size_t i = 1; i < count; ++i) {
            HostSlot &view = pool[first + i];
            view.borrowed = true;
            view.address = static_cast<uint8_t *>(slot.address) + i * runtime->window_bytes;
            view.length = runtime->window_bytes;
        }
    }
    return kSuccess;
}

HostSlot *get_slot(std::vector<HostSlot> &pool, uint64_t slot_id, char *error, size_t error_len) {
    if (slot_id >= pool.size()) {
        write_error(error, error_len, "HIXL slot id is outside the fixed pool");
        return nullptr;
    }
    return &pool[static_cast<size_t>(slot_id)];
}

void quarantine_slots(Runtime *runtime, const std::vector<size_t> &slot_ids) {
    for (size_t slot_id : slot_ids) {
        if (slot_id < runtime->receive.size()) {
            HostSlot &slot = runtime->receive[slot_id];
            slot.in_use = true;
            slot.quarantined = true;
        }
    }
    runtime->poisoned = true;
}

uint32_t plan_batch(Runtime *runtime,
                    const afs_hixl_batch_window_t *windows,
                    size_t count,
                    BatchPlan &plan,
                    char *error,
                    size_t error_len) {
    if (windows == nullptr || count == 0 || count > AFS_HIXL_MAX_BATCH_WINDOWS ||
        count > runtime->receive.size()) {
        write_error(error, error_len, "invalid HIXL batch window count");
        return kParamInvalid;
    }
    std::set<size_t> used_slots;
    plan.slot_ids.reserve(count);
    plan.descriptors.reserve(count);
    for (size_t index = 0; index < count; ++index) {
        const afs_hixl_batch_window_t &window = windows[index];
        if (window.slot_id >= runtime->receive.size()) {
            write_error(error, error_len, "HIXL batch slot id is outside the fixed pool");
            return kParamInvalid;
        }
        const size_t slot_id = static_cast<size_t>(window.slot_id);
        HostSlot &slot = runtime->receive[slot_id];
        if (slot.in_use || slot.quarantined) {
            write_error(error, error_len, "HIXL batch receive slot is not free");
            return kResourceExhausted;
        }
        if (!used_slots.insert(slot_id).second) {
            write_error(error, error_len, "HIXL batch repeats a receive slot");
            return kParamInvalid;
        }
        if (window.length == 0 || window.length > runtime->window_bytes ||
            window.length > slot.length) {
            write_error(error, error_len, "HIXL batch window length is invalid");
            return kParamInvalid;
        }
        if (window.remote_address == 0 ||
            window.remote_address > std::numeric_limits<uintptr_t>::max() ||
            window.length > std::numeric_limits<uintptr_t>::max() - static_cast<uintptr_t>(window.remote_address)) {
            write_error(error, error_len, "HIXL batch remote range is invalid");
            return kParamInvalid;
        }
        plan.slot_ids.push_back(slot_id);
        plan.descriptors.push_back(hixl::TransferOpDesc{
            reinterpret_cast<uintptr_t>(slot.address), window.remote_address, window.length});
    }
    return kSuccess;
}

void reserve_batch(Runtime *runtime, const BatchPlan &plan) {
    for (size_t slot_id : plan.slot_ids) {
        runtime->receive[slot_id].in_use = true;
    }
}

void release_reservation(Runtime *runtime, const BatchPlan &plan) noexcept {
    for (size_t slot_id : plan.slot_ids) {
        runtime->receive[slot_id].in_use = false;
    }
}

// Test seam: the fake-boundary bridge test recompiles this file with
// AFS_HIXL_TEST_FAULT_INJECTION so it can fail or delay between Host slot
// reservation and the dispatch boundary. Production builds do not use this hook.
#ifdef AFS_HIXL_TEST_FAULT_INJECTION
void inject_before_dispatch_for_test() {
    if (std::getenv("AFS_HIXL_TEST_FAIL_BEFORE_DISPATCH") != nullptr) {
        throw std::bad_alloc();
    }
    if (std::getenv("AFS_HIXL_TEST_DELAY_BEFORE_DISPATCH") != nullptr) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
}
#endif

void pinned_addresses(const Runtime *runtime, const std::vector<size_t> &slot_ids, uint64_t *slot_addresses) {
    for (size_t index = 0; index < slot_ids.size(); ++index) {
        const HostSlot &slot = runtime->receive[slot_ids[index]];
        slot_addresses[index] = reinterpret_cast<uint64_t>(slot.address);
    }
}

uint32_t disconnect_ub_peer(Runtime *runtime, std::set<std::string>::iterator peer,
                            int32_t timeout_ms, char *error, size_t error_len) {
    // Keep the peer and all registrations on any non-success, including exceptions.
    runtime->poisoned = true;
    const auto status = runtime->engine.Disconnect(hixl::AscendString(peer->c_str()), timeout_ms);
    if (status != kSuccess) {
        write_error(error, error_len, "UB CTP Disconnect outcome unknown");
        return AFS_HIXL_QUARANTINED;
    }
    runtime->peers.erase(peer);
    runtime->poisoned = false;
    return kSuccess;
}

uint32_t disconnect_peers(Runtime *runtime, char *error, size_t error_len) {
    while (!runtime->peers.empty()) {
        const auto peer = runtime->peers.begin();
        if (runtime->ub_ctp) {
            const auto status = disconnect_ub_peer(runtime, peer, 1000, error, error_len);
            if (status != kSuccess) { return status; }
            continue;
        }
        const hixl::Status status = runtime->engine.Disconnect(hixl::AscendString(peer->c_str()), 1000);
        // NOT_CONNECTED confirms the SDK no longer has this local link.
        if (status != kSuccess && status != kNotConnected) {
            if (runtime->fabric && status == kTimeout) {
                runtime->poisoned = true;
                write_error(error, error_len, "HIXL FabricMem Disconnect timed out; outcome unknown");
                return AFS_HIXL_QUARANTINED;
            }
            write_error(error, error_len, "HIXL Disconnect did not prove a clean link close");
            return status;
        }
        runtime->peers.erase(peer);
    }
    return kSuccess;
}

bool is_a3_soc(const char *soc) {
    // These are the A3 SoCs recognized by the paired HIXL generation.
    static const std::set<std::string> a3_socs = {
        "Ascend910_9391", "Ascend910_9381", "Ascend910_9392", "Ascend910_9382",
        "Ascend910_9372", "Ascend910_9362"};
    return a3_socs.find(soc) != a3_socs.end();
}

bool is_910b_soc(const char *soc) {
    constexpr char family[] = "Ascend910B";
    constexpr size_t length = sizeof(family) - 1;
    return std::strncmp(soc, family, length) == 0 &&
           (soc[length] == '\0' || (soc[length] >= '0' && soc[length] <= '9'));
}

bool is_950_soc(const char *soc) {
    constexpr char family[] = "Ascend950";
    constexpr size_t length = sizeof(family) - 1;
    return std::strncmp(soc, family, length) == 0 && !(soc[length] >= '0' && soc[length] <= '9');
}

// LocalCommRes describes the resource format, not an AutoConnect or performance switch.
// The same policy applies after either fixed or automatic UB CTP selection.
// Only the tested SDK/driver combination qualifies. Package metadata can be absent
// on a minimal installation, but it must never contradict the loaded libraries.
bool use_ub_local_comm_res(const afs_hixl_capabilities_t &caps) {
    return caps.client_server_comm == AFS_HIXL_CAP_SUPPORTED &&
           std::strcmp(caps.soc, "Ascend950DT_9582") == 0 &&
           std::strcmp(caps.hdk, "25.1.rc3.2") == 0 &&
           std::strcmp(caps.cann_runtime, "9.3.0") == 0 &&
           (!caps.hixl[0] || std::strcmp(caps.hixl, "9.3.0") == 0 || std::strcmp(caps.hixl, "9.3.0.P257") == 0) &&
           afs_hixl_capabilities::verified_ub_libraries();
}

void configure_ub_ctp(std::map<hixl::AscendString, hixl::AscendString> &options,
                      const afs_hixl_capabilities_t &caps, uint32_t link_priority) {
    std::string json = R"({"comm_resource_config.protocol_desc":["ub_ctp:device"])";
    if (link_priority != AFS_HIXL_LINK_DEFAULT) {
        json += R"(,"comm_resource_config.link_priority":")";
        json += link_priority == AFS_HIXL_LINK_PEER2NET ? "PEER2NET" : "PEER2PEER";
        json += '"';
    }
    json += '}';
    options.emplace(hixl::AscendString(hixl::OPTION_GLOBAL_RESOURCE_CONFIG), hixl::AscendString(json.c_str()));
    if (use_ub_local_comm_res(caps)) {
        options.emplace(hixl::AscendString("LocalCommRes"), hixl::AscendString(R"({"version":"1.3"})"));
        std::fprintf(stderr, "AFS_HIXL_LOCAL_COMM_RES version=1.3 transport=ub_ctp\n");
    }
}

bool valid_ub_environment(char *error, size_t error_len) {
    const char *intra_roce = std::getenv("HCCL_INTRA_ROCE_ENABLE");
    if (intra_roce != nullptr && std::strcmp(intra_roce, "0") != 0) {
        write_error(error, error_len, "UB CTP conflicts with HCCL_INTRA_ROCE_ENABLE; unset it or set 0");
        return false;
    }
    return true;
}

}  // namespace

extern "C" uint32_t afs_hixl_module_abi_version(void) {
    return AFS_HIXL_ABI_VERSION;
}

static uint32_t start_hixl(uint32_t reply_receives,
                           int32_t device_id,
                           const char *engine_id,
                           uint32_t device_listen_port,
                           size_t window_bytes,
                           size_t receive_slots,
                           size_t export_slots,
                           uint32_t transport,
                           uint32_t *out_auto_transport,
                           size_t buffer_pool_count,
                           size_t buffer_pool_size_mib,
                           const afs_hixl_fabric_options_t *fabric_options,
                           uint32_t link_priority,
                           afs_hixl_capabilities_t *out_capabilities,
                           uint64_t *out_hccs_domain_id,
                           void **out_runtime,
                           char *error,
                           size_t error_len) {
    if (out_runtime != nullptr) {
        *out_runtime = nullptr;
    }
    if (out_capabilities != nullptr) {
        *out_capabilities = {};
    }
    if (out_hccs_domain_id != nullptr) {
        *out_hccs_domain_id = 0;
    }
    const bool auto_direct = out_auto_transport != nullptr;
    if (auto_direct) { *out_auto_transport = 0; }
    bool ub_ctp = transport == AFS_HIXL_TRANSPORT_UB_CTP;
    if ((ub_ctp && (device_listen_port != 0 || buffer_pool_count != 0 || link_priority > AFS_HIXL_LINK_PEER2PEER)) ||
        (!ub_ctp && link_priority != AFS_HIXL_LINK_DEFAULT)) {
        write_error(error, error_len, "invalid HIXL UB CTP pool, listener or link priority");
        return kParamInvalid;
    }
    const bool fabric = transport == AFS_HIXL_TRANSPORT_HCCS_FABRIC;
    const bool hccs = transport == AFS_HIXL_TRANSPORT_HCCS || fabric;
    const bool relay = buffer_pool_count != 0 && buffer_pool_size_mib != 0;
    if (out_capabilities == nullptr || out_runtime == nullptr || out_hccs_domain_id == nullptr ||
        device_id < 0 || engine_id == nullptr || engine_id[0] == '\0' ||
        reply_receives > 1 || device_listen_port > std::numeric_limits<uint16_t>::max() ||
        window_bytes == 0 || window_bytes > kMaxWindowBytes || receive_slots == 0 || export_slots == 0 ||
        receive_slots > kMaxHostSlotsPerPool || export_slots > kMaxHostSlotsPerPool ||
        receive_slots > std::numeric_limits<size_t>::max() - export_slots ||
        (receive_slots + export_slots) > std::numeric_limits<size_t>::max() / window_bytes ||
        (!auto_direct && transport != AFS_HIXL_TRANSPORT_ROCE && !hccs && !ub_ctp) ||
        (reply_receives && fabric) ||
        ((buffer_pool_count == 0) != (buffer_pool_size_mib == 0)) ||
        (transport == AFS_HIXL_TRANSPORT_HCCS && !relay) || (fabric && relay) ||
        (relay && (buffer_pool_count > 64 || buffer_pool_size_mib > 64 ||
                   buffer_pool_count * buffer_pool_size_mib > kMaxPoolBytes / (2U * 1024U * 1024U)))) {
        write_error(error, error_len, "invalid HIXL start arguments");
        return kParamInvalid;
    }
    if (fabric_options != nullptr && (!fabric || !valid_fabric_options(*fabric_options))) {
        write_error(error, error_len, "invalid HIXL FabricMem SDK overrides");
        return kParamInvalid;
    }
    if (fabric && device_listen_port != 0) {
        write_error(error, error_len, "HCCS FabricMem does not support device_listen_port");
        return kParamInvalid;
    }
    if (!fabric && !relay && receive_slots + export_slots > kMaxDirectRegistrations) {
        write_error(error, error_len, "HIXL direct Host pool exceeds 4000 SDK registrations");
        return kResourceExhausted;
    }
    if (ub_ctp) {
        if (!valid_ub_environment(error, error_len)) { return kParamInvalid; }
    } else if (hccs) {
        const char *inter_hccs_disable = std::getenv("HCCL_INTER_HCCS_DISABLE");
        if (inter_hccs_disable != nullptr && std::strcmp(inter_hccs_disable, "FALSE") != 0) {
            write_error(error, error_len, "HCCS requires HCCL_INTER_HCCS_DISABLE unset or FALSE");
            return kParamInvalid;
        }
        const char *intra_roce = std::getenv("HCCL_INTRA_ROCE_ENABLE");
        if (intra_roce != nullptr && std::strcmp(intra_roce, "0") != 0) {
            write_error(error, error_len, "HCCS conflicts with HCCL_INTRA_ROCE_ENABLE; unset it or set 0");
            return kParamInvalid;
        }
    } else if (relay) {
        // BufferPool uses HCCL communication domains. Select RoCE for both
        // intra-server and inter-server links before initializing the SDK.
        const char *intra_roce = std::getenv("HCCL_INTRA_ROCE_ENABLE");
        const char *intra_pcie = std::getenv("HCCL_INTRA_PCIE_ENABLE");
        const char *inter_hccs_disable = std::getenv("HCCL_INTER_HCCS_DISABLE");
        if (intra_roce == nullptr || std::strcmp(intra_roce, "1") != 0 ||
            intra_pcie == nullptr || std::strcmp(intra_pcie, "0") != 0 ||
            inter_hccs_disable == nullptr || std::strcmp(inter_hccs_disable, "TRUE") != 0) {
            write_error(error, error_len,
                        "RoCE BufferPool requires HCCL_INTRA_ROCE_ENABLE=1, "
                        "HCCL_INTRA_PCIE_ENABLE=0 and HCCL_INTER_HCCS_DISABLE=TRUE");
            return kParamInvalid;
        }
    }
    std::unique_ptr<Runtime> holder;
    try {
        holder = std::make_unique<Runtime>();
        auto *runtime = holder.get();
        runtime->device_id = device_id;
        runtime->relay = relay;
        runtime->fabric = fabric;
        runtime->window_bytes = window_bytes;
        runtime->receive.resize(receive_slots);
        runtime->exports.resize(export_slots);
        auto &caps = *out_capabilities;
        auto &step = caps.reserved[0];
        uint32_t status = initialize_acl(runtime, step, error, error_len);
        if (status != kSuccess) {
            cleanup_failed_start(holder, out_runtime);
            return status;
        }
        afs_hixl_capabilities::probe_versions(caps);
        const bool runtime_ok = meets_sdk_floor(device_id, "runtime", caps.cann_runtime);
        const bool hixl_ok = meets_sdk_floor(device_id, "hixl", caps.hixl);
        if (!runtime_ok || !hixl_ok) {
            step = AFS_HIXL_STEP_VERSION_UNSUPPORTED;
            if (error && error_len) {
                std::snprintf(error, error_len, "AFS requires %s >= 9.2.0; found %s",
                              runtime_ok ? "HIXL" : "CANN Runtime", runtime_ok ? caps.hixl : caps.cann_runtime);
            }
            cleanup_failed_start(holder, out_runtime);
            return kUnsupported;
        }
        afs_hixl_capabilities::probe_features(caps);
        const char *soc = aclrtGetSocName();
        if (soc && strnlen(soc, sizeof(caps.soc)) < sizeof(caps.soc)) {
            std::snprintf(caps.soc, sizeof(caps.soc), "%s", soc);
        }
        if ((auto_direct || ub_ctp || hccs) && caps.soc[0] == '\0') {
            write_error(error, error_len, "aclrtGetSocName did not return a valid device family");
            cleanup_failed_start(holder, out_runtime);
            return kFailed;
        }
        if (auto_direct) {
            // Select on the bound device, before creating an engine or registering Host memory.
            ub_ctp = is_950_soc(caps.soc);
            if (ub_ctp) {
                device_listen_port = 0;
                if (!valid_ub_environment(error, error_len)) {
                    cleanup_failed_start(holder, out_runtime);
                    return kParamInvalid;
                }
            } else if (!is_910b_soc(caps.soc) && !is_a3_soc(caps.soc)) {
                step = AFS_HIXL_STEP_UNSUPPORTED_SOC;
                write_error(error, error_len, "automatic HIXL direct transport requires Ascend910B, supported A3 or Ascend950");
                cleanup_failed_start(holder, out_runtime);
                return kUnsupported;
            }
        }
        runtime->ub_ctp = ub_ctp;
        if (ub_ctp) {
            std::fprintf(stderr, "AFS_HIXL_UB_CTP device=%d soc=%s\n", device_id,
                         soc != nullptr && *soc != '\0' ? soc : "unknown");
            if (!is_950_soc(caps.soc)) {
                step = AFS_HIXL_STEP_UNSUPPORTED_SOC;
                write_error(error, error_len, "UB CTP requires an Ascend950 series device");
                cleanup_failed_start(holder, out_runtime);
                return kUnsupported;
            }
        }
        if (hccs && !is_a3_soc(caps.soc)) {
            step = AFS_HIXL_STEP_UNSUPPORTED_SOC;
            write_error(error, error_len, "HCCS requires a supported A3 device");
            cleanup_failed_start(holder, out_runtime);
            return kUnsupported;
        }
        if (hccs || ub_ctp) {
            int64_t domain = -1;
            const aclError domain_status = aclrtGetDeviceInfo(static_cast<uint32_t>(device_id), ACL_DEV_ATTR_SUPER_POD_ID, &domain);
            if (domain_status != ACL_SUCCESS) {
                step = AFS_HIXL_STEP_DOMAIN_LOOKUP;
                status = acl_status(domain_status, error, error_len, "aclrtGetDeviceInfo");
                cleanup_failed_start(holder, out_runtime);
                return status;
            }
            // HIXL builds UB CTP net_instance_id as superpod_<uint32 ID>.
            if (domain < 0 || (ub_ctp && domain > std::numeric_limits<uint32_t>::max())) {
                step = AFS_HIXL_STEP_DOMAIN_LOOKUP;
                write_error(error, error_len, ub_ctp ? "UB CTP cannot verify the device super-pod identity" :
                                                       "HCCS cannot verify the device super-pod identity");
                cleanup_failed_start(holder, out_runtime);
                return kUnsupported;
            }
            runtime->hccs_domain_id = static_cast<uint64_t>(domain);
        }
        std::map<hixl::AscendString, hixl::AscendString> options;
        options.emplace(hixl::AscendString(hixl::OPTION_AUTO_CONNECT), hixl::AscendString("0"));
        if (fabric) {
            const void *register_entry = nullptr;
#if defined(__GNUC__) && !defined(__clang__)
            // GCC can extract the address of this nonvirtual member. The
            // relocation binds in the same scope as the actual RegisterMem call.
            using RegisterEntry = hixl::Status (*)(hixl::Hixl *, const hixl::MemDesc &,
                                                   hixl::MemType, hixl::MemHandle &);
            const auto register_method = &hixl::Hixl::RegisterMem;
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wpmf-conversions"
            const auto entry = reinterpret_cast<RegisterEntry>(register_method);
#pragma GCC diagnostic pop
            register_entry = reinterpret_cast<const void *>(entry);
#endif
            step = AFS_HIXL_STEP_FABRIC_PROVIDER;
            status = runtime->fabric_provider.open(error, error_len, register_entry);
            if (status != kSuccess) {
                cleanup_failed_start(holder, out_runtime);
                return status;
            }
            step = AFS_HIXL_STEP_UNKNOWN;
            caps.allocator = runtime->fabric_provider.uses_adxl() ? 1U : 2U;
            options.emplace(hixl::AscendString(hixl::OPTION_ENABLE_USE_FABRIC_MEM), hixl::AscendString("1"));
            if (fabric_options != nullptr) {
                const auto json = fabric_config_json(*fabric_options);
                if (!json.empty()) {
                    options.emplace(hixl::AscendString(hixl::OPTION_GLOBAL_RESOURCE_CONFIG),
                                    hixl::AscendString(json.c_str()));
                }
            }
        } else if (relay) {
            const std::string pool = std::to_string(buffer_pool_count) + ":" + std::to_string(buffer_pool_size_mib);
            options.emplace(hixl::AscendString(hixl::OPTION_BUFFER_POOL), hixl::AscendString(pool.c_str()));
            if (device_listen_port != 0) {
                const std::string global_resource =
                    "{\"comm_resource_config.listen_port\":\"" + std::to_string(device_listen_port) + "\"}";
                options.emplace(hixl::AscendString(hixl::OPTION_GLOBAL_RESOURCE_CONFIG),
                                hixl::AscendString(global_resource.c_str()));
            }
            // Nonzero BufferPool and no protocol_desc/LocalCommRes select the
            // communication-domain engine. protocol_desc would select HixlCS,
            // which implements direct transfer and cannot perform this relay.
        } else {
            options.emplace(hixl::AscendString(hixl::OPTION_BUFFER_POOL), hixl::AscendString("0:0"));
            if (ub_ctp) {
                configure_ub_ctp(options, caps, link_priority);
            } else if (device_listen_port == 0) {
                options.emplace(hixl::AscendString(hixl::OPTION_GLOBAL_RESOURCE_CONFIG),
                                hixl::AscendString("{\"comm_resource_config.protocol_desc\":[\"roce:device\"]}"));
            } else {
                const std::string global_resource =
                    "{\"comm_resource_config.protocol_desc\":[\"roce:device\"],\"comm_resource_config.listen_port\":\"" +
                    std::to_string(device_listen_port) + "\"}";
                options.emplace(hixl::AscendString(hixl::OPTION_GLOBAL_RESOURCE_CONFIG),
                                hixl::AscendString(global_resource.c_str()));
            }
        }
        const hixl::AscendString local_engine(engine_id);
        // For mapped windows, a throw from Initialize does not prove the engine is idle.
        runtime->poisoned = fabric || ub_ctp;
        step = AFS_HIXL_STEP_ENGINE_INITIALIZE;
        status = runtime->engine.Initialize(local_engine, options);
        // A timed-out initialization of a mapped transport may still own device resources.
        runtime->poisoned = (fabric && status == kTimeout) || (ub_ctp && status != kSuccess);
        if (status != kSuccess) {
            write_error(error, error_len, ub_ctp ? "HIXL ub_ctp:device Initialize failed" :
                fabric || relay ? "HIXL Initialize failed" :
                "HIXL roce:device Initialize failed; check CANN/HIXL CS kernel package and deployment");
            cleanup_failed_start(holder, out_runtime);
            return status;
        }
        runtime->engine_initialized = true;
        step = AFS_HIXL_STEP_ALLOCATION_REGISTRATION;
        if (fabric) {
            afs_hixl_numa::ScopedDeviceCpus cpus(runtime->fabric_provider.uses_adxl() ? device_id : -1);
            status = register_fabric_slab(runtime, runtime->fabric_receive, runtime->receive, error, error_len);
            if (status == kSuccess) {
                status = register_fabric_slab(runtime, runtime->fabric_export, runtime->exports, error, error_len);
            }
            if (!cpus.restore()) {
                write_error(error, error_len, "failed to restore HIXL owner thread CPU affinity");
                status = kFailed;
            }
            if (status == kSuccess) {
                std::fprintf(stderr, "AFS_HIXL_NUMA device=%d source=%s cpu_affinity=%s pci_node=%d "
                             "receive_bytes=%zu export_bytes=%zu\n", device_id,
                             runtime->fabric_provider.placement_source(), cpus.local() ? "local" : "inherited", cpus.node(),
                             runtime->fabric_receive.extent, runtime->fabric_export.extent);
            }
        } else {
            const auto numa_node = afs_hixl_numa::preferred_node(device_id);
            status = register_pool(runtime, runtime->receive, false, reply_receives, numa_node, error, error_len);
            if (status == kSuccess) {
                status = register_pool(runtime, runtime->exports, true, reply_receives, numa_node, error, error_len);
            }
        }
        if (status != kSuccess) {
            cleanup_failed_start(holder, out_runtime);
            return status;
        }
        step = AFS_HIXL_STEP_UNKNOWN;
        *out_runtime = runtime;
        *out_hccs_domain_id = runtime->hccs_domain_id;
        if (auto_direct) {
            *out_auto_transport = ub_ctp ? AFS_HIXL_TRANSPORT_UB_CTP : AFS_HIXL_TRANSPORT_ROCE;
        }
        holder.release();
        return kSuccess;
    } catch (const std::bad_alloc &) {
        cleanup_failed_start(holder, out_runtime);
        write_error(error, error_len, "allocation failed while starting HIXL");
        return kResourceExhausted;
    } catch (const std::length_error &exception) {
        cleanup_failed_start(holder, out_runtime);
        write_error(error, error_len, exception.what());
        return kResourceExhausted;
    } catch (const std::exception &exception) {
        cleanup_failed_start(holder, out_runtime);
        write_error(error, error_len, exception.what());
        return kFailed;
    } catch (...) {
        cleanup_failed_start(holder, out_runtime);
        write_error(error, error_len, "unknown exception while starting HIXL");
        return kFailed;
    }
}

extern "C" uint32_t afs_hixl_start_v1(int32_t device_id,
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
                                      size_t error_len) {
    return start_hixl(false, device_id, engine_id, device_listen_port, window_bytes, receive_slots, export_slots,
                      transport, nullptr, buffer_pool_count, buffer_pool_size_mib, fabric_options, link_priority,
                      out_capabilities, out_hccs_domain_id, out_runtime, error, error_len);
}

extern "C" uint32_t afs_hixl_start_reply_receives_v1(int32_t device_id,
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
                                                     size_t error_len) {
    return start_hixl(true, device_id, engine_id, device_listen_port, window_bytes, receive_slots, export_slots,
                      transport, nullptr, buffer_pool_count, buffer_pool_size_mib, fabric_options, link_priority,
                      out_capabilities, out_hccs_domain_id, out_runtime, error, error_len);
}

extern "C" uint32_t afs_hixl_start_auto_direct_v1(int32_t device_id,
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
                                                  size_t error_len) {
    // Transport 0 is invalid without the required auto-selection output.
    return start_hixl(reply_receives, device_id, engine_id, roce_listen_port, window_bytes, receive_slots,
                      export_slots, 0, out_transport, 0, 0, nullptr, AFS_HIXL_LINK_DEFAULT,
                      out_capabilities, out_hccs_domain_id, out_runtime, error, error_len);
}

extern "C" uint32_t afs_hixl_connect(void *opaque,
                                      const char *peer,
                                      uint32_t timeout_ms,
                                      char *error,
                                      size_t error_len) {
    auto *runtime = static_cast<Runtime *>(opaque);
    try {
        uint32_t status = check_runtime(runtime, error, error_len);
        if (runtime != nullptr && (runtime->fabric || runtime->ub_ctp) && runtime->poisoned) { return AFS_HIXL_QUARANTINED; }
        if (status != kSuccess || peer == nullptr || peer[0] == '\0' || timeout_ms == 0 ||
            timeout_ms > static_cast<uint32_t>(std::numeric_limits<int32_t>::max())) {
            if (status == kSuccess) {
                write_error(error, error_len, "invalid HIXL connect arguments");
                return kParamInvalid;
            }
            return status;
        }
        if (runtime->peers.find(peer) != runtime->peers.end()) {
            return kSuccess;
        }
        const hixl::AscendString remote(peer);
        // Once the SDK has been entered, only a recorded successful Connect
        // gives shutdown a peer it can safely disconnect. A failed call does
        // not prove that no link was established or slab mappings exchanged.
        runtime->poisoned = runtime->fabric || runtime->ub_ctp;
        status = runtime->engine.Connect(remote, static_cast<int32_t>(timeout_ms));
        if (status != kSuccess) {
            if (runtime->fabric || runtime->ub_ctp) {
                if (error != nullptr && error_len != 0) {
                    std::snprintf(error, error_len, "HIXL %s Connect outcome is uncertain (SDK status %llu)",
                                  runtime->ub_ctp ? "ub_ctp:device" : "FabricMem",
                                  static_cast<unsigned long long>(status));
                }
                return AFS_HIXL_QUARANTINED;
            }
            write_error(error, error_len, runtime->relay ? "HIXL Connect failed" :
                "HIXL roce:device Connect failed; check peer NPU link and device address family");
            return status;
        }
        runtime->peers.emplace(peer);
        runtime->poisoned = false;
        return kSuccess;
    } catch (const std::exception &exception) {
        write_error(error, error_len, exception.what());
    } catch (...) {
        write_error(error, error_len, "unknown exception while connecting HIXL");
    }
    return runtime != nullptr && (runtime->fabric || runtime->ub_ctp) && runtime->poisoned ? AFS_HIXL_QUARANTINED : kFailed;
}

extern "C" uint32_t afs_hixl_disconnect(void *opaque,
                                         const char *peer,
                                         uint32_t timeout_ms,
                                         char *error,
                                         size_t error_len) {
    auto *runtime = static_cast<Runtime *>(opaque);
    const auto status = check_runtime(runtime, error, error_len);
    if (status != kSuccess) {
        return runtime != nullptr && runtime->poisoned ? AFS_HIXL_QUARANTINED : status;
    }
    if (!runtime->ub_ctp) {
        write_error(error, error_len, "per-peer Disconnect requires UB CTP");
        return kUnsupported;
    }
    if (peer == nullptr || peer[0] == '\0' || timeout_ms == 0 ||
        timeout_ms > static_cast<uint32_t>(std::numeric_limits<int32_t>::max())) {
        write_error(error, error_len, "invalid HIXL disconnect arguments");
        return kParamInvalid;
    }
    try {
        const auto found = runtime->peers.find(peer);
        if (found == runtime->peers.end()) { return kSuccess; }
        const auto targets_peer = [&](const auto &entry) { return *found == entry.second.remote.GetString(); };
        if (std::any_of(runtime->pending_reads.begin(), runtime->pending_reads.end(), targets_peer)) {
            write_error(error, error_len, "UB CTP Disconnect requires drained peer READs");
            return kResourceExhausted;
        }
        return disconnect_ub_peer(runtime, found, static_cast<int32_t>(timeout_ms), error, error_len);
    } catch (...) {
        runtime->poisoned = true;
        write_error(error, error_len, "exception during UB CTP Disconnect; resources retained");
        return AFS_HIXL_QUARANTINED;
    }
}

static uint32_t pin_export_slot(Runtime *runtime,
                                uint64_t slot_id,
                                uint64_t generation,
                                size_t len,
                                afs_hixl_window_t *out,
                                HostSlot **pinned,
                                char *error,
                                size_t error_len) {
    if (out == nullptr || generation == 0 || len == 0 || len > runtime->window_bytes) {
        write_error(error, error_len, "invalid HIXL export arguments");
        return kParamInvalid;
    }
    HostSlot *slot = get_slot(runtime->exports, slot_id, error, error_len);
    if (slot == nullptr) {
        return kParamInvalid;
    }
    if (slot->in_use || slot->quarantined) {
        write_error(error, error_len, "HIXL export slot is not free");
        return kResourceExhausted;
    }
    slot->in_use = true;
    out->slot_id = slot_id;
    out->generation = generation;
    out->address = reinterpret_cast<uint64_t>(slot->address);
    out->length = len;
    *pinned = slot;
    return kSuccess;
}

extern "C" uint32_t afs_hixl_reserve_export(void *opaque,
                                             uint64_t slot_id,
                                             uint64_t generation,
                                             size_t len,
                                             afs_hixl_window_t *out,
                                             char *error,
                                             size_t error_len) {
    try {
        auto *runtime = static_cast<Runtime *>(opaque);
        uint32_t status = check_runtime(runtime, error, error_len);
        if (status != kSuccess) {
            return status;
        }
        HostSlot *slot = nullptr;
        return pin_export_slot(runtime, slot_id, generation, len, out, &slot, error, error_len);
    } catch (const std::exception &exception) {
        write_error(error, error_len, exception.what());
        return kFailed;
    } catch (...) {
        write_error(error, error_len, "unknown exception reserving HIXL export");
        return kFailed;
    }
}

extern "C" uint32_t afs_hixl_release_export(void *opaque,
                                             uint64_t slot_id,
                                             uint64_t generation,
                                             char *error,
                                             size_t error_len) {
    try {
        auto *runtime = static_cast<Runtime *>(opaque);
        uint32_t status = check_runtime(runtime, error, error_len);
        if (status != kSuccess) {
            return status;
        }
        if (generation == 0) {
            write_error(error, error_len, "invalid HIXL export generation");
            return kParamInvalid;
        }
        HostSlot *slot = get_slot(runtime->exports, slot_id, error, error_len);
        if (slot == nullptr) {
            return kParamInvalid;
        }
        if (!slot->in_use) {
            return kSuccess;
        }
        if (slot->quarantined) {
            write_error(error, error_len, "quarantined HIXL export cannot be reused");
            return kFailed;
        }
        slot->in_use = false;
        return kSuccess;
    } catch (const std::exception &exception) {
        write_error(error, error_len, exception.what());
        return kFailed;
    } catch (...) {
        write_error(error, error_len, "unknown exception releasing HIXL export");
        return kFailed;
    }
}

extern "C" uint32_t afs_hixl_read_sync_batch(void *opaque,
                                             const char *peer,
                                             const afs_hixl_batch_window_t *windows,
                                             size_t count,
                                             uint64_t *slot_addresses,
                                             uint32_t timeout_ms,
                                             uint32_t *dispatch_started,
                                             uint64_t *sdk_transfer_ns,
                                             char *error,
                                             size_t error_len) {
    auto *runtime = static_cast<Runtime *>(opaque);
    bool invoked = false;
    bool reserved = false;
    BatchPlan plan;
    if (dispatch_started == nullptr || sdk_transfer_ns == nullptr) {
        write_error(error, error_len, "missing HIXL batch read timing output");
        return kParamInvalid;
    }
    *dispatch_started = 0;
    *sdk_transfer_ns = 0;
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
    try {
        const uint32_t checked = check_runtime(runtime, error, error_len);
        if (checked != kSuccess) { return checked; }
        if (peer == nullptr || peer[0] == '\0' ||
            slot_addresses == nullptr ||
            timeout_ms == 0 || timeout_ms > static_cast<uint32_t>(std::numeric_limits<int32_t>::max())) {
            write_error(error, error_len, "invalid HIXL batch READ arguments");
            return kParamInvalid;
        }
        if (runtime->peers.find(peer) == runtime->peers.end()) {
            write_error(error, error_len, "HIXL READ peer is not connected");
            return kNotConnected;
        }
        const uint32_t planned = plan_batch(runtime, windows, count, plan, error, error_len);
        if (planned != kSuccess) { return planned; }
        const hixl::AscendString remote(peer);
        reserve_batch(runtime, plan);
        reserved = true;
#ifdef AFS_HIXL_TEST_FAULT_INJECTION
        inject_before_dispatch_for_test();
#endif
        const auto available = deadline - std::chrono::steady_clock::now();
        if (available <= std::chrono::steady_clock::duration::zero()) {
            release_reservation(runtime, plan);
            write_error(error, error_len, "HIXL batch READ expired before dispatch");
            return kTimeout;
        }
        const auto millis = std::chrono::ceil<std::chrono::milliseconds>(available).count();
        // A non-successful synchronous call is still an uncertain submission.
        // Do not finalize the engine/HBM pools or free any Host window.
        *dispatch_started = 1;
        invoked = true;
        const auto sdk_start = std::chrono::steady_clock::now();
        const auto status = runtime->engine.TransferSync(remote, hixl::READ,
                                                          plan.descriptors,
                                                          static_cast<int32_t>(millis));
        const auto sdk_end = std::chrono::steady_clock::now();
        if (status != kSuccess) {
            quarantine_slots(runtime, plan.slot_ids);
            write_error(error, error_len, "HIXL batch READ outcome is uncertain; Host windows and engine retained");
            return status;
        }
        *sdk_transfer_ns = elapsed_nanoseconds(sdk_start, sdk_end);
        pinned_addresses(runtime, plan.slot_ids, slot_addresses);
        return kSuccess;
    } catch (const std::exception &exception) {
        if (invoked) {
            quarantine_slots(runtime, plan.slot_ids);
        } else if (reserved) {
            release_reservation(runtime, plan);
        }
        write_error(error, error_len, exception.what());
        return kFailed;
    } catch (...) {
        if (invoked) {
            quarantine_slots(runtime, plan.slot_ids);
        } else if (reserved) {
            release_reservation(runtime, plan);
        }
        write_error(error, error_len, "unknown exception during HIXL batch READ");
        return kFailed;
    }
}

extern "C" uint32_t afs_hixl_submit_read(void *opaque,
                                         const char *peer,
                                         const afs_hixl_batch_window_t *windows,
                                         size_t count,
                                         uint32_t timeout_ms,
                                         uint64_t *request_id,
                                         uint32_t *dispatch_started,
                                         char *error,
                                         size_t error_len) {
    const auto deadline = AsyncClock::now() + std::chrono::milliseconds(timeout_ms);
    auto *runtime = static_cast<Runtime *>(opaque);
    if (request_id != nullptr) { *request_id = 0; }
    if (dispatch_started != nullptr) { *dispatch_started = 0; }
    PendingRead *entered = nullptr;
    try {
        const auto checked = check_runtime(runtime, error, error_len);
        if (checked != kSuccess) { return checked; }
        if (runtime->relay) {
            write_error(error, error_len, "HIXL async READ is unsupported with BufferPool relay");
            return kUnsupported;
        }
        if (peer == nullptr || peer[0] == '\0' || request_id == nullptr || dispatch_started == nullptr ||
            timeout_ms == 0 || timeout_ms > static_cast<uint32_t>(std::numeric_limits<int32_t>::max())) {
            write_error(error, error_len, "invalid HIXL async READ submit arguments");
            return kParamInvalid;
        }
        if (runtime->peers.find(peer) == runtime->peers.end()) {
            write_error(error, error_len, "HIXL READ peer is not connected");
            return kNotConnected;
        }
        const uint64_t id = runtime->next_read_id;
        if (id == 0) {
            write_error(error, error_len, "HIXL async READ request IDs exhausted");
            return kResourceExhausted;
        }
        BatchPlan plan;
        const auto planned = plan_batch(runtime, windows, count, plan, error, error_len);
        if (planned != kSuccess) { return planned; }
#ifdef AFS_HIXL_TEST_FAULT_INJECTION
        inject_before_dispatch_for_test();
#endif
        const auto entry = runtime->pending_reads.try_emplace(id, std::move(plan), peer, deadline).first;
        auto &read = entry->second;
        const auto prepared = AsyncClock::now();
        if (prepared >= read.deadline) {
            runtime->pending_reads.erase(entry);
            write_error(error, error_len, "HIXL async READ expired before dispatch");
            return kTimeout;
        }
        runtime->next_read_id = id == std::numeric_limits<uint64_t>::max() ? 0 : id + 1;
        reserve_batch(runtime, read.plan);
        for (const auto slot_id : read.plan.slot_ids) {
            runtime->receive[slot_id].async_pending = true;
        }
        entered = &read;
        *dispatch_started = 1;
        read.sdk_start = AsyncClock::now();
        const auto status = runtime->engine.TransferAsync(read.remote, hixl::READ, read.plan.descriptors,
                                                           read.args, read.req);
        if (status != kSuccess) {
            quarantine_slots(runtime, read.plan.slot_ids);
            write_error(error, error_len, "HIXL async READ submission is uncertain; resources retained");
            return status;
        }
        *request_id = id;
        return kSuccess;
    } catch (const std::exception &exception) {
        write_error(error, error_len, exception.what());
    } catch (...) {
        write_error(error, error_len, "unknown exception submitting HIXL async READ");
    }
    if (entered != nullptr) {
        quarantine_slots(runtime, entered->plan.slot_ids);
    }
    return kFailed;
}

extern "C" uint32_t afs_hixl_poll_read(void *opaque,
                                       uint64_t request_id,
                                       uint64_t *addresses,
                                       size_t count,
                                       uint32_t *complete,
                                       uint64_t *sdk_transfer_ns,
                                       char *error,
                                       size_t error_len) {
    auto *runtime = static_cast<Runtime *>(opaque);
    if (complete != nullptr) { *complete = 0; }
    if (sdk_transfer_ns != nullptr) { *sdk_transfer_ns = 0; }
    PendingRead *entered = nullptr;
    try {
        const auto checked = check_runtime(runtime, error, error_len);
        if (checked != kSuccess) { return checked; }
        if (runtime->relay) {
            write_error(error, error_len, "HIXL async READ is unsupported with BufferPool relay");
            return kUnsupported;
        }
        if (request_id == 0 || addresses == nullptr || complete == nullptr || sdk_transfer_ns == nullptr) {
            write_error(error, error_len, "invalid HIXL async READ poll arguments");
            return kParamInvalid;
        }
        const auto entry = runtime->pending_reads.find(request_id);
        if (entry == runtime->pending_reads.end() || count != entry->second.plan.slot_ids.size()) {
            write_error(error, error_len, "unknown HIXL async READ request or incorrect address count");
            return kParamInvalid;
        }
        auto &read = entry->second;
        entered = &read;
        // Check the status once even when the deadline has elapsed. Only a
        // completion proves the slots are safe to read. WAITING after the
        // deadline, including time spent in submit or this query, is uncertain.
        hixl::TransferStatus state = hixl::TransferStatus::WAITING;
        const auto status = runtime->engine.GetTransferStatus(read.req, state);
        const auto observed = AsyncClock::now();
        if (status != kSuccess) {
            quarantine_slots(runtime, read.plan.slot_ids);
            write_error(error, error_len, "HIXL async READ status query failed; resources retained");
            return status;
        }
        if (state == hixl::TransferStatus::COMPLETED) {
            pinned_addresses(runtime, read.plan.slot_ids, addresses);
            for (const auto slot_id : read.plan.slot_ids) {
                runtime->receive[slot_id].async_pending = false;
            }
            *sdk_transfer_ns = elapsed_nanoseconds(read.sdk_start, observed);
            *complete = 1;
            runtime->pending_reads.erase(entry);
            return kSuccess;
        }
        if (state == hixl::TransferStatus::WAITING && observed < read.deadline) {
            return kSuccess;
        }
        quarantine_slots(runtime, read.plan.slot_ids);
        if (state == hixl::TransferStatus::WAITING || state == hixl::TransferStatus::TIMEOUT) {
            write_error(error, error_len, "HIXL async READ timed out; resources retained");
            return kTimeout;
        }
        write_error(error, error_len, "HIXL async READ failed; resources retained");
        return kFailed;
    } catch (const std::exception &exception) {
        write_error(error, error_len, exception.what());
    } catch (...) {
        write_error(error, error_len, "unknown exception polling HIXL async READ");
    }
    if (entered != nullptr) {
        quarantine_slots(runtime, entered->plan.slot_ids);
    }
    return kFailed;
}

extern "C" uint32_t afs_hixl_write_batch(void *opaque,
                                          const char *peer,
                                          const afs_hixl_batch_window_t *windows,
                                          size_t count,
                                          const uint8_t *bytes,
                                          size_t len,
                                          uint32_t timeout_ms,
                                          uint32_t *dispatch_started,
                                          char *error,
                                          size_t error_len) {
    if (dispatch_started == nullptr) {
        write_error(error, error_len, "missing HIXL batch WRITE dispatch output");
        return kParamInvalid;
    }
    *dispatch_started = 0;
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
    auto *runtime = static_cast<Runtime *>(opaque);
    BatchPlan plan;
    bool reserved = false;
    auto retain_or_release = [&]() {
        if (*dispatch_started != 0) {
            quarantine_slots(runtime, plan.slot_ids);
        } else if (reserved) {
            release_reservation(runtime, plan);
        }
    };
    try {
        uint32_t status = check_runtime(runtime, error, error_len);
        if (status != kSuccess) { return status; }
        if (peer == nullptr || peer[0] == '\0' || bytes == nullptr || len == 0 ||
            timeout_ms == 0 || timeout_ms > static_cast<uint32_t>(std::numeric_limits<int32_t>::max())) {
            write_error(error, error_len, "invalid HIXL batch WRITE arguments");
            return kParamInvalid;
        }
        if (runtime->peers.find(peer) == runtime->peers.end()) {
            write_error(error, error_len, "HIXL WRITE peer is not connected");
            return kNotConnected;
        }
        status = plan_batch(runtime, windows, count, plan, error, error_len);
        if (status != kSuccess) { return status; }
        size_t remaining = len;
        for (const auto &descriptor : plan.descriptors) {
            if (descriptor.len > remaining) {
                write_error(error, error_len, "HIXL batch WRITE payload is too short");
                return kParamInvalid;
            }
            remaining -= descriptor.len;
        }
        if (remaining != 0) {
            write_error(error, error_len, "HIXL batch WRITE payload is too long");
            return kParamInvalid;
        }
        const hixl::AscendString remote(peer);
        reserve_batch(runtime, plan);
        reserved = true;
        size_t offset = 0;
        for (size_t index = 0; index < count; ++index) {
            const size_t length = static_cast<size_t>(windows[index].length);
            std::memcpy(runtime->receive[plan.slot_ids[index]].address, bytes + offset, length);
            offset += length;
        }
#ifdef AFS_HIXL_TEST_FAULT_INJECTION
        inject_before_dispatch_for_test();
#endif
        const auto available = deadline - std::chrono::steady_clock::now();
        if (available <= std::chrono::steady_clock::duration::zero()) {
            release_reservation(runtime, plan);
            write_error(error, error_len, "HIXL batch WRITE expired before dispatch");
            return kTimeout;
        }
        // After SDK entry, a failure does not prove that the engine or peer
        // stopped accessing the native-owned staging and export windows.
        *dispatch_started = 1;
        const auto millis = std::chrono::ceil<std::chrono::milliseconds>(available).count();
        status = runtime->engine.TransferSync(remote, hixl::WRITE, plan.descriptors,
                                              static_cast<int32_t>(millis));
        if (status != kSuccess) {
            quarantine_slots(runtime, plan.slot_ids);
            write_error(error, error_len, "HIXL batch WRITE outcome is uncertain; Host slots and engine retained");
            return status;
        }
        release_reservation(runtime, plan);
        return kSuccess;
    } catch (const std::exception &exception) {
        retain_or_release();
        write_error(error, error_len, exception.what());
        return kFailed;
    } catch (...) {
        retain_or_release();
        write_error(error, error_len, "unknown exception during HIXL batch WRITE");
        return kFailed;
    }
}

extern "C" uint32_t afs_hixl_release_receives(void *opaque,
                                               const uint64_t *slot_ids,
                                               size_t count,
                                               char *error,
                                               size_t error_len) {
    try {
        auto *runtime = static_cast<Runtime *>(opaque);
        uint32_t status = check_runtime(runtime, error, error_len);
        if (status != kSuccess) {
            return status;
        }
        if (slot_ids == nullptr || count == 0 || count > AFS_HIXL_MAX_BATCH_WINDOWS) {
            write_error(error, error_len, "invalid HIXL receive release arguments");
            return kParamInvalid;
        }
        for (size_t index = 0; index < count; ++index) {
            HostSlot *slot = get_slot(runtime->receive, slot_ids[index], error, error_len);
            if (slot == nullptr) {
                return kParamInvalid;
            }
            if (!slot->in_use || slot->async_pending || slot->quarantined) {
                write_error(error, error_len, "HIXL receive slot is not pinned");
                return kParamInvalid;
            }
        }
        for (size_t index = 0; index < count; ++index) {
            runtime->receive[static_cast<size_t>(slot_ids[index])].in_use = false;
        }
        return kSuccess;
    } catch (const std::exception &exception) {
        write_error(error, error_len, exception.what());
        return kFailed;
    } catch (...) {
        write_error(error, error_len, "unknown exception releasing HIXL receive slots");
        return kFailed;
    }
}

extern "C" uint32_t afs_hixl_shutdown(void *opaque, char *error, size_t error_len) {
    auto *runtime = static_cast<Runtime *>(opaque);
    try {
        if (runtime == nullptr || runtime->clean) {
            write_error(error, error_len, "invalid HIXL runtime for shutdown");
            return kParamInvalid;
        }
        if (runtime->poisoned && !runtime->pending_reads.empty()) {
            write_error(error, error_len, "HIXL pending READ generation quarantined; resources retained");
            return AFS_HIXL_QUARANTINED;
        }
        if ((runtime->fabric || runtime->ub_ctp) && runtime->poisoned) {
            write_error(error, error_len, runtime->ub_ctp ? "UB CTP generation quarantined; resources retained" :
                                                           "HIXL FabricMem generation is quarantined; resources retained");
            return AFS_HIXL_QUARANTINED;
        }
        if (runtime->poisoned || !runtime->pending_reads.empty() ||
            std::any_of(runtime->receive.begin(), runtime->receive.end(), [](const HostSlot &slot) { return slot.in_use; }) ||
            std::any_of(runtime->exports.begin(), runtime->exports.end(), [](const HostSlot &slot) { return slot.in_use; })) {
            write_error(error, error_len, "HIXL shutdown has not proved drain");
            return kFailed;
        }
        runtime->shutting_down = true;
        uint32_t status = disconnect_peers(runtime, error, error_len);
        if (status != kSuccess) {
            return status;
        }
        const auto cleanup_pool = [runtime, error, error_len](std::vector<HostSlot> &pool,
            const char *deregister_error, const char *free_operation) -> uint32_t {
            for (HostSlot &slot : pool) {
                if (slot.registered) {
                    const hixl::Status status = runtime->engine.DeregisterMem(slot.handle);
                    if (status != kSuccess) {
                        write_error(error, error_len, deregister_error);
                        return status;
                    }
                    slot.registered = false;
                }
                // UB server channels may still be retiring after the reader's
                // Disconnect. Keep storage alive through the server join below.
                if (!runtime->ub_ctp && slot.address != nullptr) {
                    const aclError status = free_host_slot(slot);
                    if (status != ACL_SUCCESS) {
                        return acl_status(status, error, error_len, free_operation);
                    }
                }
            }
            return kSuccess;
        };
        if (runtime->fabric) {
            status = cleanup_fabric_slabs(runtime, error, error_len);
        } else {
            status = cleanup_pool(runtime->receive, "HIXL receive deregistration failed", "aclrtFreeHost receive");
            if (status == kSuccess) {
                status = cleanup_pool(runtime->exports, "HIXL export deregistration failed", "aclrtFreeHost export");
            }
        }
        if (status != kSuccess) {
            if (runtime->ub_ctp) {
                runtime->poisoned = true;
                return AFS_HIXL_QUARANTINED;
            }
            return status;
        }
        if (!finalize_and_release_ub_storage(runtime)) {
            runtime->poisoned = true;
            write_error(error, error_len, "UB CTP Host release failed after Finalize");
            return AFS_HIXL_QUARANTINED;
        }
        if (runtime->context_created) {
            const aclError acl_result = aclrtDestroyContext(runtime->context);
            if (acl_result != ACL_SUCCESS) {
                return acl_status(acl_result, error, error_len, "aclrtDestroyContext");
            }
            runtime->context = nullptr;
            runtime->context_created = false;
        }
        const uint32_t lease_status = release_acl_leases(runtime, error, error_len);
        if (lease_status != kSuccess) {
            return lease_status;
        }
        runtime->clean = true;
        return kSuccess;
    } catch (const std::exception &exception) {
        write_error(error, error_len, exception.what());
    } catch (...) {
        write_error(error, error_len, "unknown exception shutting down HIXL");
    }
    if (runtime != nullptr && (runtime->fabric || runtime->ub_ctp)) {
        runtime->poisoned = true;
        return AFS_HIXL_QUARANTINED;
    }
    return kFailed;
}

extern "C" void afs_hixl_destroy(void *opaque) {
    auto *runtime = static_cast<Runtime *>(opaque);
    if (runtime != nullptr && runtime->clean) {
        delete runtime;
    }
}
