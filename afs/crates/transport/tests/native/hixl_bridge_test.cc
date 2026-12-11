// Exercises the actual C ABI bridge against a fake external CANN boundary.
// Official SDK headers remain the ABI contract; no device is initialized.
#include "../../native/hixl.h"
#include "../../native/hixl_fabric.h"
#include <acl/acl_rt.h>
#include <hixl/hixl.h>
#include <cassert>
#include <cerrno>
#include <climits>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <map>
#include <linux/mempolicy.h>
#include <sched.h>
#include <set>
#include <string>
#include <stdexcept>
#include <sys/resource.h>
#include <thread>
#include <vector>

static_assert(sizeof(afs_hixl_batch_window_t) == 3 * sizeof(uint64_t),
              "batch ABI carries only slot, remote address and length");

namespace {
size_t allocations = 0;
bool device_roce = false;
bool write_mode = false;
// Multiwrite progression is explicitly driven by the test's ready_address.
bool multiwrite_mode = false;
std::set<uintptr_t> registered_addresses;
size_t registrations = 0;
size_t host_deregistrations = 0;
size_t host_disconnects = 0;
bool retain_failed_start = false;
bool relay_mode = false;
struct AsyncRequest {
    hixl::TransferOp operation;
    const std::vector<hixl::TransferOpDesc> *ops;
};
std::map<hixl::TransferReq, AsyncRequest> async_requests;
constexpr uint8_t async_write_source[]{9, 8, 7, 6};
size_t async_submits = 0;
size_t async_polls = 0;
size_t async_waits_remaining = 0;
uintptr_t ready_address = 0;
std::string async_fault;
bool fabric_mode = false;
bool fail_host_initialize = false;
bool fail_host_connect = false;
const char *expected_fabric_options = nullptr;
uint32_t fabric_open_status = hixl::SUCCESS;
size_t fabric_opens = 0;
size_t fabric_alloc_attempts = 0;
size_t fabric_fail_alloc_at = 0;
bool fabric_throw_allocate = false;
bool fabric_fail_register = false;
bool fabric_legacy_or_unknown_adxl = false;
bool fabric_direct_vmm = false;
size_t fabric_free_attempts = 0;
bool fabric_throw_register = false;
bool fabric_register_timeout = false;
bool fabric_initialize_timeout = false;
uint32_t fabric_connect_status = hixl::SUCCESS;
bool fabric_throw_connect = false;
size_t fabric_connect_calls = 0;
size_t fabric_disconnect_calls = 0;
size_t fabric_deregister_attempts = 0;
size_t fabric_deregister_fail_at = 0;
bool fabric_disconnect_timeout = false;
bool fabric_deregister_timeout = false;
bool fabric_fail_deregister = false;
bool fabric_fail_free = false;
bool fabric_throw_free = false;
bool fabric_free_unknown = false;
bool fabric_connected = false;
std::set<std::string> fabric_live_peers;
std::map<uintptr_t, size_t> fabric_allocations;
std::map<uintptr_t, size_t> fabric_registrations;
std::vector<uintptr_t> fabric_bases;
uint32_t sync_status = 0;
size_t sync_calls = 0;
size_t finalizations = 0;
size_t acl_init_calls = 0;
size_t acl_finalize_calls = 0;
size_t device_resets[16] = {};
bool external_acl_init = false;
bool fail_device_reset = false;
bool fail_acl_finalize = false;
bool throw_sync = false;
bool batch_mode = false;
size_t batch_descriptors = 0;
size_t batch_bytes = 0;
const char *soc_name = "Ascend910_9391";
bool fail_domain = false;
int64_t domain_id = 7;
uint32_t expected_listen_port = 0;

const char *numa_pci_root = nullptr;
const char *numa_cpu_root = nullptr;
cpu_set_t numa_owner_mask;
bool numa_owner_mask_available = false;
size_t owner_cpus_calls = 0;
std::string fabric_affinity_case;
cpu_set_t original_owner_mask;
cpu_set_t fabric_local_mask;
size_t affinity_set_attempts = 0;
size_t affinity_restore_attempts = 0;

void assert_fabric_slab_affinity() {
    if (fabric_affinity_case.empty()) { return; }
    const bool bound = fabric_affinity_case == "bind" || fabric_affinity_case == "restore-rejected";
    const auto &expected = bound ? fabric_local_mask : original_owner_mask;
    assert(CPU_EQUAL(&numa_owner_mask, &expected) && "unexpected owner affinity during Fabric slab setup");
}
constexpr int32_t numa_user_id = 2;
constexpr int32_t numa_logic_id = 11;
unsigned expected_numa_node = 3;
size_t user_to_logic_calls = 0;
size_t pci_address_calls = 0;
size_t preferred_attempts = 0;
size_t default_restores = 0;
size_t fail_host_alloc_at = 0;
bool reject_preferred = false;
thread_local int current_policy = MPOL_DEFAULT;
int initial_policy = MPOL_DEFAULT;
std::vector<int> host_alloc_policies;
}

namespace afs_hixl_numa {
const char *pci_root() { return numa_pci_root; }
const char *cpu_root() { return numa_cpu_root; }

bool owner_cpus(cpu_set_t &mask) {
    ++owner_cpus_calls;
    if (!numa_owner_mask_available) { return false; }
    mask = numa_owner_mask;
    return true;
}

bool set_owner_cpus(const cpu_set_t &mask) {
    assert(!fabric_affinity_case.empty());
    const bool restoring = CPU_EQUAL(&mask, &original_owner_mask);
    if (restoring) {
        ++affinity_restore_attempts;
        assert(CPU_EQUAL(&numa_owner_mask, &fabric_local_mask));
    } else {
        ++affinity_set_attempts;
        assert(CPU_EQUAL(&numa_owner_mask, &original_owner_mask));
        assert(CPU_EQUAL(&mask, &fabric_local_mask) && "pin only the allowed CPUs on the device node");
    }
    if (fabric_affinity_case == (restoring ? "restore-rejected" : "set-rejected")) {
        errno = EPERM;
        return false;
    }
    numa_owner_mask = mask;
    return true;
}

bool pci_address(int32_t logic_id, unsigned &bus, unsigned &device, unsigned &function) {
    assert(numa_pci_root != nullptr);
    assert(logic_id == numa_logic_id);
    ++pci_address_calls;
    bus = 0x3a;
    device = 0x0b;
    function = 2;
    return true;
}

long get_policy(int *mode) {
    assert(numa_pci_root != nullptr);
    *mode = current_policy;
    return 0;
}

long set_policy(int mode, const unsigned long *mask, unsigned long maxnode) {
    assert(numa_pci_root != nullptr);
    if (mode == MPOL_PREFERRED) {
        assert(current_policy == MPOL_DEFAULT);
        assert(mask != nullptr && maxnode > expected_numa_node);
        constexpr unsigned long word_bits = CHAR_BIT * sizeof(unsigned long);
        const unsigned long words = 1 + (maxnode - 1) / word_bits;
        for (unsigned long i = 0; i < words; ++i) {
            const unsigned long expected = i == expected_numa_node / word_bits
                ? 1UL << (expected_numa_node % word_bits) : 0;
            assert(mask[i] == expected);
        }
        ++preferred_attempts;
        if (reject_preferred) {
            errno = EPERM;
            return -1;
        }
    } else {
        assert(mode == MPOL_DEFAULT && mask == nullptr && maxnode == 0);
        assert(current_policy == MPOL_PREFERRED);
        ++default_restores;
    }
    current_policy = mode;
    return 0;
}
} // namespace afs_hixl_numa

extern "C" aclError aclrtGetLogicDevIdByUserDevId(int32_t user_id, int32_t *logic_id) {
    // All existing non-NUMA scenarios simulate unavailable topology.
    if (numa_pci_root == nullptr) { return 1; }
    assert(user_id == numa_user_id);
    ++user_to_logic_calls;
    *logic_id = numa_logic_id;
    return ACL_SUCCESS;
}

extern "C" aclError aclInit(const char *) {
    ++acl_init_calls;
    return external_acl_init ? ACL_ERROR_REPEAT_INITIALIZE : ACL_SUCCESS;
}
extern "C" aclError aclFinalize() {
    ++acl_finalize_calls;
    if (fail_acl_finalize) { fail_acl_finalize = false; return 1; }
    return ACL_SUCCESS;
}
extern "C" aclError aclrtSetDevice(int32_t) { return ACL_SUCCESS; }
extern "C" aclError aclrtResetDevice(int32_t device_id) {
    assert(device_id >= 0 && device_id < 16);
    ++device_resets[device_id];
    return fail_device_reset ? 1 : ACL_SUCCESS;
}
extern "C" aclError aclrtCreateContext(aclrtContext *context, int32_t) { *context = reinterpret_cast<void *>(1); return ACL_SUCCESS; }
extern "C" aclError aclrtSetCurrentContext(aclrtContext) { return ACL_SUCCESS; }
extern "C" aclError aclrtDestroyContext(aclrtContext) { return ACL_SUCCESS; }
extern "C" const char *aclrtGetSocName() { return soc_name; }
extern "C" aclError aclrtGetDeviceInfo(uint32_t, aclrtDevAttr attr, int64_t *value) {
    assert(attr == ACL_DEV_ATTR_SUPER_POD_ID);
    if (fail_domain) { return 1; }
    *value = domain_id; return ACL_SUCCESS;
}
extern "C" aclError aclrtMallocHost(void **address, size_t length) {
    if (numa_pci_root != nullptr) {
        host_alloc_policies.push_back(current_policy);
    }
    if (fail_host_alloc_at != 0 && allocations == fail_host_alloc_at - 1) {
        *address = nullptr;
        return 1;
    }
    *address = std::malloc(length);
    assert(*address != nullptr);
    std::memset(*address, 0xa5, length);
    ++allocations;
    return ACL_SUCCESS;
}
extern "C" aclError aclrtFreeHost(void *address) { std::free(address); --allocations; return ACL_SUCCESS; }

namespace afs_hixl_fabric {
Provider::~Provider() = default;
uint32_t Provider::open(char *, size_t, const void *) {
    assert(fabric_mode);
    ++fabric_opens;
    vmm_ = fabric_direct_vmm;
    adxl_registration_preserves_allocation_ = !fabric_legacy_or_unknown_adxl && !vmm_;
    return fabric_open_status;
}
uint32_t Provider::allocate(size_t bytes, void **address, char *, size_t) {
    assert(fabric_mode && fabric_opens == 1 && fabric_open_status == hixl::SUCCESS);
    *address = nullptr;
    assert_fabric_slab_affinity();
    if (++fabric_alloc_attempts == fabric_fail_alloc_at) { return hixl::RESOURCE_EXHAUSTED; }
    assert(bytes == kAllocationAlignment);
    *address = std::aligned_alloc(kAllocationAlignment, bytes);
    assert(*address != nullptr);
    std::memset(*address, 0xa5, bytes);
    const auto base = reinterpret_cast<uintptr_t>(*address);
    assert(fabric_allocations.emplace(base, bytes).second);
    fabric_bases.push_back(base);
    if (fabric_throw_allocate && fabric_alloc_attempts == 2) {
        throw std::runtime_error("uncertain Fabric allocation");
    }
    return hixl::SUCCESS;
}
uint32_t Provider::free(void *address, char *, size_t) {
    ++fabric_free_attempts;
    const auto base = reinterpret_cast<uintptr_t>(address);
    assert(!fabric_connected);
    assert(fabric_registrations.empty());
    assert(fabric_allocations.count(base) == 1);
    if (fabric_throw_free) { throw std::runtime_error("uncertain Fabric free"); }
    if (fabric_fail_free) { return hixl::FAILED; }
    if (fabric_free_unknown) { return kOwnershipUnknown; }
    fabric_allocations.erase(base);
    std::free(address);
    return hixl::SUCCESS;
}
}

namespace hixl {
class Hixl::HixlImpl {};
Hixl::Hixl() = default;
Hixl::~Hixl() = default;
Status Hixl::Initialize(const AscendString &, const std::map<AscendString, AscendString> &options) {
    assert(std::string(options.at(AscendString(OPTION_AUTO_CONNECT)).GetString()) == "0");
    const auto fabric_option = AscendString("EnableUseFabricMem");
    if (fabric_mode) {
        const auto global = options.find(AscendString(OPTION_GLOBAL_RESOURCE_CONFIG));
        if (expected_fabric_options == nullptr) {
            assert(options.size() == 2 && global == options.end());
        } else {
            assert(options.size() == 3 && global != options.end());
            assert(std::string(global->second.GetString()) == expected_fabric_options);
        }
        assert(std::string(options.at(fabric_option).GetString()) == "1");
        return fabric_initialize_timeout ? TIMEOUT : SUCCESS;
    }
    assert(options.count(fabric_option) == 0);
    assert(options.count(AscendString(OPTION_BUFFER_POOL)) == 1);
    const auto pool = std::string(options.at(AscendString(OPTION_BUFFER_POOL)).GetString());
    assert(pool == (relay_mode ? "4:8" : "0:0"));
    auto global = options.find(AscendString(OPTION_GLOBAL_RESOURCE_CONFIG));
    // protocol_desc would select HixlCS, whose async/direct path cannot relay.
    if (relay_mode) {
        const auto *inter = std::getenv("HCCL_INTER_HCCS_DISABLE");
        if (inter != nullptr && std::strcmp(inter, "TRUE") == 0) {
            assert(std::strcmp(std::getenv("HCCL_INTRA_ROCE_ENABLE"), "1") == 0);
            assert(std::strcmp(std::getenv("HCCL_INTRA_PCIE_ENABLE"), "0") == 0);
        }
        if (expected_listen_port == 0) {
            assert(global == options.end());
        } else {
            const std::string expected =
                "{\"comm_resource_config.listen_port\":\"" + std::to_string(expected_listen_port) + "\"}";
            assert(global != options.end());
            assert(std::string(global->second.GetString()) == expected);
        }
    }
    // The official parser reads literal dotted keys, rather than nested JSON.
    if (!relay_mode) {
        const std::string expected = expected_listen_port == 0
            ? "{\"comm_resource_config.protocol_desc\":[\"roce:device\"]}"
            : "{\"comm_resource_config.protocol_desc\":[\"roce:device\"],\"comm_resource_config.listen_port\":\"" +
                  std::to_string(expected_listen_port) + "\"}";
        assert(global != options.end());
        assert(std::string(global->second.GetString()) == expected);
        device_roce = true;
    }
    return fail_host_initialize ? FAILED : SUCCESS;
}
void Hixl::Finalize() {
    assert(fabric_allocations.empty() && fabric_registrations.empty());
    ++finalizations;
}
Status Hixl::RegisterMem(const MemDesc &desc, MemType type, MemHandle &handle) {
    assert(current_policy == initial_policy && "HIXL RegisterMem must not inherit the slot allocation policy");
    ++registrations;
    assert(!relay_mode);
    if (retain_failed_start && registrations == 2) { return UNSUPPORTED; }
    assert(type == MEM_HOST); assert(desc.addr != 0);
    if (fabric_mode) {
        assert(!fabric_connected);
        assert_fabric_slab_affinity();
        assert(fabric_allocations.at(desc.addr) == desc.len);
        const auto *bytes = reinterpret_cast<const unsigned char *>(desc.addr);
        for (size_t i = 0; i < desc.len; ++i) { assert(bytes[i] == 0); }
        if (fabric_fail_register && registrations == 2) { return UNSUPPORTED; }
        assert(fabric_registrations.emplace(desc.addr, desc.len).second);
        if (fabric_throw_register && registrations == 2) { throw std::runtime_error("uncertain Fabric registration"); }
        if (fabric_register_timeout && registrations == 2) { return TIMEOUT; }
    }
    registered_addresses.insert(desc.addr);
    handle = reinterpret_cast<void *>(desc.addr); return SUCCESS;
}
Status Hixl::DeregisterMem(MemHandle handle) {
    if (fabric_mode) {
        assert(!fabric_connected);
        ++fabric_deregister_attempts;
        if (fabric_fail_deregister || fabric_deregister_attempts == fabric_deregister_fail_at) { return FAILED; }
        assert(fabric_registrations.erase(reinterpret_cast<uintptr_t>(handle)) == 1);
        if (fabric_deregister_timeout) { return TIMEOUT; }
    } else {
        ++host_deregistrations;
    }
    return retain_failed_start ? FAILED : SUCCESS;
}
Status Hixl::Connect(const AscendString &peer, int32_t) {
    if (fabric_mode) {
        assert(fabric_registrations.size() == 2);
        ++fabric_connect_calls;
        fabric_live_peers.insert(peer.GetString());
        fabric_connected = true;
        if (fabric_throw_connect) { throw std::runtime_error("uncertain Fabric connection"); }
        return fabric_connect_status;
    }
    return fail_host_connect ? TIMEOUT : SUCCESS;
}
Status Hixl::Disconnect(const AscendString &peer, int32_t) {
    if (fabric_mode) {
        ++fabric_disconnect_calls;
        if (fabric_disconnect_timeout) { return TIMEOUT; }
        if (fabric_live_peers.erase(peer.GetString()) == 0) { return NOT_CONNECTED; }
        fabric_connected = !fabric_live_peers.empty();
    } else {
        ++host_disconnects;
    }
    return SUCCESS;
}
Status Hixl::TransferSync(const AscendString &, TransferOp operation, const std::vector<TransferOpDesc> &ops, int32_t timeout) {
    assert(operation == (write_mode ? WRITE : READ)); assert(!ops.empty());
    assert(timeout > 0 && timeout <= 123);
    for (const auto &op : ops) {
        if (fabric_mode) {
            const auto inside = [&](uintptr_t base, uintptr_t address) {
                const size_t length = fabric_registrations.at(base);
                return address >= base && address - base <= length && op.len <= length - (address - base);
            };
            assert(inside(fabric_bases.at(0), op.local_addr));
            assert(op.local_addr - fabric_bases.at(0) == op.remote_addr - fabric_bases.at(1));
            assert(inside(fabric_bases.at(1), op.remote_addr));
            continue;
        }
        assert(registered_addresses.count(op.local_addr) == (relay_mode ? 0 : 1));
        if (write_mode) { assert(registered_addresses.count(op.remote_addr) == (relay_mode ? 0 : 1)); }
    }
    if (batch_mode) {
        batch_descriptors = ops.size();
        batch_bytes = 0;
        for (const auto &op : ops) { batch_bytes += op.len; }
    } else {
        assert(ops.size() == 1);
    }
    ++sync_calls;
    if (throw_sync) { throw std::runtime_error("uncertain native submission"); }
    if (sync_status != SUCCESS) { return sync_status; }
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
    for (const auto &op : ops) {
        if (write_mode) {
            std::memcpy(reinterpret_cast<void *>(op.remote_addr), reinterpret_cast<void *>(op.local_addr), op.len);
        } else {
            std::memcpy(reinterpret_cast<void *>(op.local_addr), reinterpret_cast<void *>(op.remote_addr), op.len);
        }
    }
    return SUCCESS;
}
Status Hixl::TransferAsync(const AscendString &, TransferOp operation, const std::vector<TransferOpDesc> &ops,
                           const TransferArgs &, TransferReq &req) {
    assert(!ops.empty());
    if (!fabric_mode) {
        assert(device_roce && !relay_mode);
        for (const auto &op : ops) {
            assert(registered_addresses.count(op.local_addr) == 1);
            assert(registered_addresses.count(op.remote_addr) == 1);
        }
    } else if (multiwrite_mode) {
        assert(operation == WRITE);
    } else {
        assert(operation == READ);
    }
    ++async_submits;
    req = const_cast<void *>(static_cast<const void *>(&ops));
    assert(async_requests.emplace(req, AsyncRequest{operation, &ops}).second);
    if (async_fault == "submit-exception") { throw std::runtime_error("uncertain async submit"); }
    if (async_fault == "submit-error") { return FAILED; }
    if (async_fault == "submit-timeout") { std::this_thread::sleep_for(std::chrono::milliseconds(150)); }
    return SUCCESS;
}
Status Hixl::GetTransferStatus(const TransferReq &req, TransferStatus &status) {
    ++async_polls;
    const auto &request = async_requests.at(req);
    const auto *ops = request.ops;
    const bool writing = request.operation == WRITE;
    if (writing && !multiwrite_mode && (async_fault == "write-wait-once" || async_fault == "poll-error")) {
        const auto &op = ops->front();
        assert(std::memcmp(reinterpret_cast<const void *>(op.local_addr), async_write_source, op.len) == 0);
        const uint8_t untouched[sizeof(async_write_source)]{};
        assert(std::memcmp(reinterpret_cast<const void *>(op.remote_addr), untouched, op.len) == 0);
    }
    if (writing && sync_status == TIMEOUT) { status = TransferStatus::TIMEOUT; return SUCCESS; }
    if (async_fault == "poll-exception") { throw std::runtime_error("uncertain async poll"); }
    if (async_fault == "poll-error") { return NOT_CONNECTED; }
    if (async_fault == "transfer-failed") { status = TransferStatus::FAILED; return SUCCESS; }
    if (async_fault == "sdk-timeout") { status = TransferStatus::TIMEOUT; return SUCCESS; }
    if (async_fault == "waiting-timeout") { std::this_thread::sleep_for(std::chrono::milliseconds(150)); }
    if (async_fault == "write-wait-once" && async_waits_remaining != 0) {
        --async_waits_remaining;
        status = TransferStatus::WAITING;
        return SUCCESS;
    }
    if ((!fabric_mode || !writing || multiwrite_mode) && ops->front().local_addr != ready_address) {
        status = TransferStatus::WAITING;
        return SUCCESS;
    }
    for (const auto &op : *ops) {
        if (writing) {
            std::memcpy(reinterpret_cast<void *>(op.remote_addr), reinterpret_cast<const void *>(op.local_addr), op.len);
        } else {
            std::memcpy(reinterpret_cast<void *>(op.local_addr), reinterpret_cast<const void *>(op.remote_addr), op.len);
        }
    }
    assert(async_requests.erase(req) == 1);
    status = TransferStatus::COMPLETED;
    return SUCCESS;
}
}

// The Rust side copies pinned slots itself; these helpers do the same so each
// scenario can keep asserting on the bytes a caller ends up with.
static void copy_and_release(void *runtime, const afs_hixl_batch_window_t *windows, size_t count,
                             const std::vector<uint64_t> &addresses, uint8_t *output, size_t output_len,
                             uint64_t *output_copy_ns, char *error, size_t error_len) {
    const auto copy_start = std::chrono::steady_clock::now();
    std::vector<uint64_t> slot_ids(count);
    size_t copied_bytes = 0;
    for (size_t index = 0; index < count; ++index) {
        assert(windows[index].length <= output_len - copied_bytes);
        std::memcpy(output + copied_bytes,
                    reinterpret_cast<const void *>(static_cast<uintptr_t>(addresses[index])), windows[index].length);
        copied_bytes += windows[index].length;
        slot_ids[index] = windows[index].slot_id;
    }
    assert(copied_bytes == output_len);
    const auto copied = std::chrono::steady_clock::now() - copy_start;
    *output_copy_ns = static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(copied).count());
    assert(afs_hixl_release_receives(runtime, slot_ids.data(), count, error, error_len) == 0);
}

static uint32_t read_sync_into(void *runtime, const char *peer, const afs_hixl_batch_window_t *windows, size_t count,
                               uint8_t *output, size_t output_len, uint32_t timeout_ms, uint32_t *dispatch_started,
                               uint64_t *sdk_transfer_ns, uint64_t *output_copy_ns, char *error, size_t error_len) {
    std::vector<uint64_t> addresses(count + 1);
    *output_copy_ns = 0;
    const uint32_t status = afs_hixl_read_sync_batch(runtime, peer, windows, count, addresses.data(), timeout_ms,
                                                     dispatch_started, sdk_transfer_ns, error, error_len);
    if (status == 0) {
        copy_and_release(runtime, windows, count, addresses, output, output_len, output_copy_ns, error, error_len);
    }
    return status;
}

static uint32_t read_sync_one(void *runtime, uint64_t slot_id, const char *peer, uint64_t remote_addr, uint8_t *output,
                              size_t output_len, uint32_t timeout_ms, uint32_t *dispatch_started,
                              uint64_t *sdk_transfer_ns, uint64_t *output_copy_ns, char *error, size_t error_len) {
    afs_hixl_batch_window_t window{slot_id, remote_addr, output_len};
    return read_sync_into(runtime, peer, &window, 1, output, output_len, timeout_ms, dispatch_started,
                          sdk_transfer_ns, output_copy_ns, error, error_len);
}

static void test_fabric_async(void *runtime, const char *peer, const std::string &fault) {
    char error[256] = {};
    const uint64_t ids[]{0, 1, 2};
    static const uint8_t remote[3][4]{{1, 1, 1, 1}, {2, 2, 2, 2}, {3, 3, 3, 3}};
    const auto remote_address = [](size_t index) { return reinterpret_cast<uintptr_t>(remote[index]); };
    afs_hixl_batch_window_t early[]{{0, remote_address(0), 4}, {2, remote_address(2), 4}};
    const afs_hixl_batch_window_t late{1, remote_address(1), 4};
    uint64_t first = 999, second = 0, addresses[]{999, 999}, sdk_ns = 999;
    uint32_t started = 99, complete = 99;
    const auto submit = [&](const afs_hixl_batch_window_t *windows, size_t count, uint32_t ms, uint64_t &id) {
        return afs_hixl_submit_read(runtime, peer, windows, count, ms, &id, &started, error, sizeof(error));
    };
    const auto poll = [&](uint64_t id, size_t count) {
        return afs_hixl_poll_read(runtime, id, addresses, count, &complete, &sdk_ns, error, sizeof(error));
    };
    assert(submit(early, 0, 123, first) == hixl::PARAM_INVALID && first == 0 && started == 0);
    const afs_hixl_batch_window_t duplicate[]{early[0], early[0]};
    assert(submit(duplicate, 2, 123, first) == hixl::PARAM_INVALID && first == 0 && started == 0);
    const afs_hixl_batch_window_t invalid_slot{3, remote_address(0), 4};
    assert(submit(&invalid_slot, 1, 123, first) == hixl::PARAM_INVALID && first == 0 && started == 0);
    assert(setenv("AFS_HIXL_TEST_FAIL_BEFORE_DISPATCH", "1", 1) == 0);
    assert(submit(early, 2, 123, first) == hixl::FAILED && first == 0 && started == 0);
    assert(unsetenv("AFS_HIXL_TEST_FAIL_BEFORE_DISPATCH") == 0);
    assert(setenv("AFS_HIXL_TEST_DELAY_BEFORE_DISPATCH", "1", 1) == 0);
    assert(submit(early, 2, 1, first) == hixl::TIMEOUT && first == 0 && started == 0);
    assert(unsetenv("AFS_HIXL_TEST_DELAY_BEFORE_DISPATCH") == 0);
    assert(async_submits == 0);

    async_fault = fault;
    const uint32_t timeout = fault == "submit-timeout" || fault == "waiting-timeout" ? 100 : 5000;
    const auto submitted = submit(early, 2, timeout, first);
    assert(started == 1 && async_submits == 1 && async_requests.size() == 1);
    if (fault == "submit-error" || fault == "submit-exception") {
        assert(submitted == hixl::FAILED && first == 0);
    } else {
        assert(submitted == hixl::SUCCESS && first != 0);
        assert(afs_hixl_release_receives(runtime, ids, 2, error, sizeof(error)) != hixl::SUCCESS);
        assert(afs_hixl_shutdown(runtime, error, sizeof(error)) == hixl::FAILED);
        afs_hixl_destroy(runtime);
        if (!fault.empty()) {
            afs_hixl_window_t exported{};
            assert(afs_hixl_reserve_export(runtime, 0, 1, 4, &exported, error, sizeof(error)) == hixl::SUCCESS);
            assert(submit(&late, 1, 5000, second) == hixl::SUCCESS && second > first);
            assert(async_requests.size() == 2);
            const auto expected = fault.find("timeout") != std::string::npos ? hixl::TIMEOUT :
                fault == "poll-error" ? hixl::NOT_CONNECTED : hixl::FAILED;
            assert(poll(first, 2) == expected && complete == 0 && sdk_ns == 0);
            assert(addresses[0] == 999 && addresses[1] == 999);
            const size_t polls = async_polls;
            assert(poll(first, 2) != hixl::SUCCESS && async_polls == polls);
            assert(poll(second, 1) != hixl::SUCCESS && async_polls == polls);
            assert(async_requests.size() == 2);
        }
    }
    if (!fault.empty()) {
        assert(afs_hixl_release_receives(runtime, ids, 3, error, sizeof(error)) != hixl::SUCCESS);
        assert(afs_hixl_release_export(runtime, 0, 1, error, sizeof(error)) != hixl::SUCCESS);
        assert(submit(&late, 1, 123, second) != hixl::SUCCESS && started == 0);
        assert(afs_hixl_shutdown(runtime, error, sizeof(error)) == AFS_HIXL_QUARANTINED);
        afs_hixl_destroy(runtime);
        const size_t dispatched = submitted == hixl::SUCCESS ? 2 : 1;
        assert(async_submits == dispatched && async_requests.size() == dispatched && fabric_disconnect_calls == 0);
        assert(fabric_allocations.size() == 2 && fabric_registrations.size() == 2 && finalizations == 0);
        return;
    }

    assert(submit(early, 2, 123, second) == hixl::RESOURCE_EXHAUSTED && second == 0 && started == 0);
    assert(submit(&late, 1, 5000, second) == hixl::SUCCESS && second > first && started == 1);
    assert(async_requests.size() == 2);
    early[0] = {};
    assert(poll(first, 1) == hixl::PARAM_INVALID && async_polls == 0);
    assert(poll(first, 2) == hixl::SUCCESS && complete == 0 && sdk_ns == 0);
    assert(addresses[0] == 999 && addresses[1] == 999);
    assert(poll(second, 1) == hixl::SUCCESS && complete == 0);
    ready_address = fabric_bases.at(0) + 4;
    assert(poll(second, 1) == hixl::SUCCESS && complete == 1 && sdk_ns > 0);
    assert(addresses[0] == ready_address && addresses[1] == 999);
    assert(*reinterpret_cast<const uint8_t *>(addresses[0]) == 2);
    const size_t polls = async_polls;
    assert(poll(second, 1) == hixl::PARAM_INVALID && complete == 0 && async_polls == polls);
    assert(afs_hixl_release_receives(runtime, ids, 2, error, sizeof(error)) != hixl::SUCCESS);
    assert(submit(&late, 1, 123, second) == hixl::RESOURCE_EXHAUSTED);
    assert(afs_hixl_release_receives(runtime, ids + 1, 1, error, sizeof(error)) == hixl::SUCCESS);
    ready_address = fabric_bases.at(0);
    assert(poll(first, 2) == hixl::SUCCESS && complete == 1 && sdk_ns > 0);
    assert(addresses[0] == ready_address && addresses[1] == ready_address + 8);
    assert(*reinterpret_cast<const uint8_t *>(addresses[0]) == 1);
    assert(*reinterpret_cast<const uint8_t *>(addresses[1]) == 3);
    const uint64_t completed[]{0, 2};
    assert(afs_hixl_release_receives(runtime, completed, 2, error, sizeof(error)) == hixl::SUCCESS);
    assert(async_requests.empty());
    assert(afs_hixl_shutdown(runtime, error, sizeof(error)) == hixl::SUCCESS);
    afs_hixl_destroy(runtime);
    assert(fabric_allocations.empty() && fabric_registrations.empty() && finalizations == 1);
}

static void test_fabric_multiwrite(void *runtime, const char *peer, const std::string &fault) {
    multiwrite_mode = true;
    char error[256] = {};
    const uint64_t staging[]{0, 1, 2};
    uint8_t remote[3][4]{};
    const auto addr = [&](size_t index) { return reinterpret_cast<uintptr_t>(remote[index]); };
    afs_hixl_batch_window_t early[]{{2, addr(2), 3}, {0, addr(0), 2}};
    const afs_hixl_batch_window_t late{1, addr(1), 4};
    uint8_t source[]{1, 2, 3, 4, 5, 6, 7, 8, 9};
    const uint8_t expected_remote[3][4]{{4, 5}, {6, 7, 8, 9}, {1, 2, 3}};
    const uint8_t untouched[3][4]{};
    uint64_t first = 0, second = 0, rejected = 99;
    uint32_t started = 99, complete = 99;
    const auto submit = [&](const afs_hixl_batch_window_t *windows, size_t count,
                            const uint8_t *bytes, size_t len, uint64_t &id, uint32_t timeout = 5000) {
        return afs_hixl_submit_write(runtime, peer, windows, count, bytes, len, timeout,
                                    &id, &started, error, sizeof(error));
    };
    const auto poll = [&](uint64_t id) {
        return afs_hixl_poll_write(runtime, id, &complete, error, sizeof(error));
    };
    assert(submit(early, 2, source, 4, rejected) == hixl::PARAM_INVALID && rejected == 0 && started == 0);
    assert(submit(early, 2, source, 6, rejected) == hixl::PARAM_INVALID && rejected == 0 && started == 0);
    assert(setenv("AFS_HIXL_TEST_FAIL_BEFORE_DISPATCH", "1", 1) == 0);
    assert(submit(early, 2, source, 5, rejected) == hixl::FAILED && rejected == 0 && started == 0);
    assert(unsetenv("AFS_HIXL_TEST_FAIL_BEFORE_DISPATCH") == 0);
    assert(setenv("AFS_HIXL_TEST_DELAY_BEFORE_DISPATCH", "1", 1) == 0);
    assert(submit(early, 2, source, 5, rejected, 1) == hixl::TIMEOUT && rejected == 0 && started == 0);
    assert(unsetenv("AFS_HIXL_TEST_DELAY_BEFORE_DISPATCH") == 0);
    assert(async_submits == 0);
    const uint32_t first_timeout = fault == "waiting-timeout" ? 100 : 5000;
    assert(submit(early, 2, source, 5, first, first_timeout) == hixl::SUCCESS && first != 0 && started == 1);
    assert(submit(early, 2, source, 5, rejected) == hixl::RESOURCE_EXHAUSTED && rejected == 0 && started == 0);
    assert(afs_hixl_release_receives(runtime, staging, 3, error, sizeof(error)) == hixl::PARAM_INVALID);
    assert(afs_hixl_shutdown(runtime, error, sizeof(error)) == hixl::FAILED);
    assert(fabric_disconnect_calls == 0 && fabric_deregister_attempts == 0);

    const bool submit_fault = fault == "submit-error" || fault == "submit-exception";
    if (submit_fault) { async_fault = fault; }
    const auto submitted = submit(&late, 1, source + 5, 4, second);
    assert(started == 1 && async_submits == 2 && async_requests.size() == 2 && sync_calls == 0);
    // SDK pointers must refer to the bridge-owned plans, even after the caller changes its storage.
    early[0] = early[1] = {};
    std::memset(source, 0, sizeof(source));
    if (!fault.empty()) {
        if (submit_fault) {
            assert(submitted == hixl::FAILED && second == 0 && async_polls == 0);
        } else {
            assert(submitted == hixl::SUCCESS && second != first && second != 0);
            async_fault = fault;
            const auto expected = fault == "poll-error" ? hixl::NOT_CONNECTED :
                (fault == "waiting-timeout" || fault == "sdk-timeout" ? hixl::TIMEOUT : hixl::FAILED);
            assert(poll(first) == expected && complete == 0 && async_polls == 1);
        }
        const size_t polls = async_polls;
        assert(poll(submit_fault ? first : second) != hixl::SUCCESS && complete == 0 && async_polls == polls);
        assert(submit(&late, 1, source, 4, rejected) != hixl::SUCCESS && rejected == 0 && started == 0);
        assert(afs_hixl_shutdown(runtime, error, sizeof(error)) == AFS_HIXL_QUARANTINED);
        assert(async_submits == 2 && async_requests.size() == 2 && fabric_disconnect_calls == 0);
        assert(fabric_allocations.size() == 2 && fabric_registrations.size() == 2 && finalizations == 0);
        assert(fabric_free_attempts == 0 && fabric_deregister_attempts == 0);
        for (const auto &entry : async_requests) {
            for (const auto &op : *entry.second.ops) {
                const size_t slot = (op.local_addr - fabric_bases.at(0)) / 4;
                assert(slot < 3);
                assert(std::memcmp(reinterpret_cast<const void *>(op.local_addr), expected_remote[slot], op.len) == 0);
            }
        }
        assert(std::memcmp(remote, untouched, sizeof(remote)) == 0);
        return;
    }

    assert(submitted == hixl::SUCCESS && second != first && second != 0);
    assert(poll(0) == hixl::PARAM_INVALID && complete == 0 && async_polls == 0);
    assert(poll(first) == hixl::SUCCESS && complete == 0);
    assert(std::memcmp(remote, untouched, sizeof(remote)) == 0);
    ready_address = fabric_bases.at(0) + 4;
    assert(poll(second) == hixl::SUCCESS && complete == 1 && async_requests.size() == 1);
    assert(poll(second) == hixl::PARAM_INVALID && complete == 0);
    assert(std::memcmp(remote[1], expected_remote[1], 4) == 0);
    assert(std::memcmp(remote[0], untouched[0], 4) == 0 && std::memcmp(remote[2], untouched[2], 4) == 0);
    assert(afs_hixl_release_receives(runtime, staging + 1, 1, error, sizeof(error)) == hixl::PARAM_INVALID);
    // The completed slot is reusable while the first request still owns slots 0 and 2.
    assert(submit(&late, 1, expected_remote[1], 4, second) == hixl::SUCCESS && started == 1);
    assert(poll(first) == hixl::SUCCESS && complete == 0);
    assert(poll(second) == hixl::SUCCESS && complete == 1);
    ready_address = fabric_bases.at(0) + 8;
    assert(poll(first) == hixl::SUCCESS && complete == 1);
    assert(std::memcmp(remote, expected_remote, sizeof(remote)) == 0 && async_requests.empty());
    assert(afs_hixl_shutdown(runtime, error, sizeof(error)) == hixl::SUCCESS);
    afs_hixl_destroy(runtime);
    assert(fabric_allocations.empty() && fabric_registrations.empty() && finalizations == 1);
}

static void test_host_transfers(void *runtime, const std::string &scenario) {
    constexpr char peer[] = "127.0.0.1:7921";
    char error[256] = {};
    assert(afs_hixl_connect(runtime, peer, 1000, error, sizeof(error)) == hixl::SUCCESS);
    afs_hixl_window_t input{}, output{};
    assert(afs_hixl_reserve_export(runtime, 0, 1, 4, &input, error, sizeof(error)) == hixl::SUCCESS);
    assert(afs_hixl_reserve_export(runtime, 1, 1, 4, &output, error, sizeof(error)) == hixl::SUCCESS);
    std::memcpy(reinterpret_cast<void *>(input.address), "read", 4);
    const uint64_t read_slot = 0, write_slot = 1;
    afs_hixl_batch_window_t reader{read_slot, input.address, 4};
    afs_hixl_batch_window_t writer{write_slot, output.address, 4};
    uint8_t payload[]{1, 2, 3, 4};
    const uint8_t expected[]{1, 2, 3, 4}, untouched[4]{};
    uint64_t read = 99, write = 99, address = 999, sdk_ns = 999;
    uint32_t started = 99, complete = 99;
    const auto submit_read = [&](uint32_t timeout) {
        return afs_hixl_submit_read(runtime, peer, &reader, 1, timeout, &read, &started, error, sizeof(error));
    };
    const auto submit_write = [&](uint32_t timeout) {
        return afs_hixl_submit_write(runtime, peer, &writer, 1, payload, sizeof(payload), timeout,
                                     &write, &started, error, sizeof(error));
    };
    const auto poll_read = [&] {
        return afs_hixl_poll_read(runtime, read, &address, 1, &complete, &sdk_ns, error, sizeof(error));
    };
    const auto poll_write = [&] {
        return afs_hixl_poll_write(runtime, write, &complete, error, sizeof(error));
    };
    if (relay_mode) {
        assert(submit_read(123) == hixl::UNSUPPORTED && read == 0 && started == 0);
        assert(submit_write(123) == hixl::UNSUPPORTED && write == 0 && started == 0);
        read = write = 99;
        assert(poll_read() == hixl::UNSUPPORTED && complete == 0 && sdk_ns == 0 && address == 999);
        complete = 99;
        assert(poll_write() == hixl::UNSUPPORTED && complete == 0);
        // These are the synchronous primitives used by reverse OwnerFS I/O.
        assert(afs_hixl_read_sync_batch(runtime, peer, &reader, 1, &address, 123, &started, &sdk_ns,
                                        error, sizeof(error)) == hixl::SUCCESS);
        assert(started == 1 && std::memcmp(reinterpret_cast<const void *>(address), "read", 4) == 0);
        assert(afs_hixl_release_receives(runtime, &read_slot, 1, error, sizeof(error)) == hixl::SUCCESS);
        write_mode = true;
        assert(afs_hixl_write_batch(runtime, peer, &writer, 1, payload, sizeof(payload), 123,
                                    &started, error, sizeof(error)) == hixl::SUCCESS);
        assert(started == 1 && std::memcmp(reinterpret_cast<const void *>(output.address), expected, 4) == 0);
        assert(async_submits == 0 && async_polls == 0 && sync_calls == 2);
    } else {
        const bool read_timeout = scenario == "roce-async-read-timeout";
        const bool write_timeout = scenario == "roce-async-write-timeout";
        assert(submit_read(read_timeout ? 100 : 5000) == hixl::SUCCESS && read != 0 && started == 1);
        assert(submit_write(write_timeout ? 100 : 5000) == hixl::SUCCESS && write != 0 && started == 1);
        const auto saved_read = read;
        const auto saved_write = write;
        assert(submit_read(5000) == hixl::RESOURCE_EXHAUSTED && read == 0 && started == 0);
        assert(submit_write(5000) == hixl::RESOURCE_EXHAUSTED && write == 0 && started == 0);
        read = saved_read;
        write = saved_write;
        assert(async_requests.size() == 2 && async_submits == 2 && sync_calls == 0);
        uintptr_t write_address = 0;
        for (const auto &request : async_requests) {
            if (request.second.operation == hixl::WRITE) { write_address = request.second.ops->front().local_addr; }
        }
        assert(write_address != 0);
        const uint64_t slots[]{read_slot, write_slot};
        assert(afs_hixl_release_receives(runtime, slots, 2, error, sizeof(error)) == hixl::PARAM_INVALID);
        assert(afs_hixl_shutdown(runtime, error, sizeof(error)) == hixl::FAILED);
        assert(host_disconnects == 0 && host_deregistrations == 0);
        std::memset(payload, 0, sizeof(payload));
        reader = writer = {};
        if (read_timeout || write_timeout) {
            async_fault = "waiting-timeout";
            assert((read_timeout ? poll_read() : poll_write()) == hixl::TIMEOUT && complete == 0);
            assert(address == 999 && std::memcmp(reinterpret_cast<const void *>(output.address), untouched, 4) == 0);
            assert(std::memcmp(reinterpret_cast<const void *>(write_address), expected, 4) == 0);
            assert((read_timeout ? poll_write() : poll_read()) != hixl::SUCCESS && async_polls == 1);
            assert(afs_hixl_release_receives(runtime, slots, 2, error, sizeof(error)) != hixl::SUCCESS);
            assert(afs_hixl_release_export(runtime, 1, 1, error, sizeof(error)) != hixl::SUCCESS);
            assert(afs_hixl_shutdown(runtime, error, sizeof(error)) == AFS_HIXL_QUARANTINED);
            assert(async_requests.size() == 2 && allocations == 4 && finalizations == 0);
            assert(host_disconnects == 0 && host_deregistrations == 0);
            return;
        }
        assert(poll_read() == hixl::SUCCESS && complete == 0 && address == 999 && sdk_ns == 0);
        assert(poll_write() == hixl::SUCCESS && complete == 0);
        ready_address = write_address;
        assert(poll_write() == hixl::SUCCESS && complete == 1 && async_requests.size() == 1);
        assert(std::memcmp(reinterpret_cast<const void *>(output.address), expected, 4) == 0);
        assert(poll_write() == hixl::PARAM_INVALID && complete == 0);
        assert(afs_hixl_release_receives(runtime, &write_slot, 1, error, sizeof(error)) == hixl::PARAM_INVALID);
        writer = {write_slot, output.address, 4};
        std::memcpy(payload, expected, 4);
        assert(submit_write(5000) == hixl::SUCCESS && started == 1);
        assert(poll_write() == hixl::SUCCESS && complete == 1);
        ready_address = async_requests.begin()->second.ops->front().local_addr;
        assert(poll_read() == hixl::SUCCESS && complete == 1 && address == ready_address && sdk_ns > 0);
        assert(std::memcmp(reinterpret_cast<const void *>(address), "read", 4) == 0);
        assert(async_requests.empty() && sync_calls == 0);
        assert(afs_hixl_release_export(runtime, 0, 1, error, sizeof(error)) == hixl::SUCCESS);
        assert(afs_hixl_release_export(runtime, 1, 1, error, sizeof(error)) == hixl::SUCCESS);
        assert(afs_hixl_shutdown(runtime, error, sizeof(error)) == hixl::FAILED);
        assert(host_disconnects == 0 && host_deregistrations == 0);
        assert(afs_hixl_release_receives(runtime, &read_slot, 1, error, sizeof(error)) == hixl::SUCCESS);
        assert(afs_hixl_shutdown(runtime, error, sizeof(error)) == hixl::SUCCESS);
        afs_hixl_destroy(runtime);
        assert(host_disconnects == 1 && host_deregistrations == 4 && allocations == 0 && finalizations == 1);
        return;
    }
    assert(afs_hixl_release_export(runtime, 0, 1, error, sizeof(error)) == hixl::SUCCESS);
    assert(afs_hixl_release_export(runtime, 1, 1, error, sizeof(error)) == hixl::SUCCESS);
    assert(afs_hixl_shutdown(runtime, error, sizeof(error)) == hixl::SUCCESS);
    afs_hixl_destroy(runtime);
    assert(host_disconnects == 1 && host_deregistrations == 0 && allocations == 0 && finalizations == 1);
}

int main(int argc, char **argv) {
    assert(argc >= 2);
    rlimit no_core{0, 0}; assert(setrlimit(RLIMIT_CORE, &no_core) == 0);
    // Each fake-boundary scenario owns its HCCL inputs independently of the
    // machine's real transport settings. Conflict scenarios set them below.
    assert(unsetenv("HCCL_INTRA_ROCE_ENABLE") == 0);
    assert(unsetenv("HCCL_INTRA_PCIE_ENABLE") == 0);
    assert(unsetenv("HCCL_INTER_HCCS_DISABLE") == 0);
    char error[512] = {};
    void *runtime = nullptr;
    uint64_t actual_domain = 0;
    const std::string scenario(argv[1]);
    fabric_mode = scenario.find("fabric-") == 0;
    if (fabric_mode) {
        if (argc > 2) {
            assert(argc >= 6);
            numa_pci_root = argv[2];
            numa_cpu_root = argv[3];
            fabric_affinity_case = argv[4];
            numa_owner_mask_available = fabric_affinity_case != "query-rejected";
            CPU_ZERO(&numa_owner_mask);
            for (int i = 5; i < argc; ++i) {
                const int cpu = std::stoi(argv[i]);
                assert(cpu >= 0 && cpu < CPU_SETSIZE);
                CPU_SET(cpu, &numa_owner_mask);
            }
            original_owner_mask = numa_owner_mask;
            // CPU 321 is also on node 3 but outside the original allowed mask.
            CPU_ZERO(&fabric_local_mask);
            CPU_SET(320, &fabric_local_mask);
            CPU_SET(324, &fabric_local_mask);
        }
        assert(afs_hixl_abi_version() == 3);
        assert(AFS_HIXL_TRANSPORT_HCCS_FABRIC == 3);
        if (scenario == "fabric-unsupported-soc") { soc_name = "Ascend910B2"; }
        if (scenario == "fabric-unknown-domain") { fail_domain = true; }
        if (scenario == "fabric-provider-unavailable") { fabric_open_status = hixl::UNSUPPORTED; }
        if (scenario == "fabric-partial-allocate") { fabric_fail_alloc_at = 2; }
        const bool legacy_adxl = scenario == "fabric-register-null-adxl-90";
        const bool unknown_adxl = scenario == "fabric-register-null-adxl-unknown";
        const bool safe_adxl = scenario == "fabric-register-null-adxl-91";
        const bool direct_vmm = scenario == "fabric-register-null-vmm";
        fabric_legacy_or_unknown_adxl = legacy_adxl || unknown_adxl;
        fabric_direct_vmm = direct_vmm;
        fabric_fail_register = scenario == "fabric-partial-register" || scenario == "fabric-start-quarantine" ||
                               legacy_adxl || unknown_adxl || safe_adxl || direct_vmm;
        fabric_fail_deregister = scenario == "fabric-start-quarantine";
        fabric_throw_allocate = scenario == "fabric-allocate-exception";
        fabric_throw_register = scenario == "fabric-register-exception";
        fabric_register_timeout = scenario == "fabric-register-timeout";
        fabric_initialize_timeout = scenario == "fabric-initialize-timeout";
        const uint32_t port = scenario == "fabric-listen-port" ? 27666 : 0;
        const size_t pool = scenario == "fabric-invalid-pool" ? 4 : 0;
        // The 4096-slot case exceeds the direct registration ceiling; it still
        // uses just two small, rounded slabs and doesn't need large test memory.
        const size_t slots = scenario == "fabric-capacity" ? 4096 : 3;
        const auto unset = AFS_HIXL_FABRIC_OPTION_UNSET;
        afs_hixl_fabric_options_t tuning{unset, unset, unset, unset, unset};
        const afs_hixl_fabric_options_t *fabric_options = nullptr;
        if (scenario == "fabric-sdk-tuning") {
            tuning = {0, 8, 64, 0, 12};
            fabric_options = &tuning;
            expected_fabric_options =
                R"({"fabric_memory.enable_aicpu_unfold":false,"fabric_memory.task_stream_num":8,"fabric_memory.max_capacity":64,"fabric_memory.start_address":0,"transfer_config.max_transfer_count_per_batch":12})";
        } else if (scenario == "fabric-sdk-partial") {
            tuning = {1, unset, unset, unset, unset};
            fabric_options = &tuning;
            expected_fabric_options = R"({"fabric_memory.enable_aicpu_unfold":true})";
        } else if (scenario == "fabric-sdk-invalid") {
            tuning.task_streams = 2;
            fabric_options = &tuning;
        }
        const int device_id = fabric_affinity_case.empty() ? 0 : numa_user_id;
        const auto status = afs_hixl_start(device_id, "127.0.0.1:7920", port, 4, slots, slots,
            AFS_HIXL_TRANSPORT_HCCS_FABRIC, pool, pool, fabric_options, &actual_domain, &runtime, error, sizeof(error));
        assert(allocations == 0 && host_alloc_policies.empty());
        if (!fabric_affinity_case.empty()) {
            assert(fabric_alloc_attempts == 2);
            if (fabric_affinity_case == "restore-rejected") {
                assert(registrations == 2 && affinity_set_attempts == 1 && affinity_restore_attempts >= 1);
                assert(status != hixl::SUCCESS && actual_domain == 0);
                return 0;
            }
            const bool bound = fabric_affinity_case == "bind";
            const bool set_rejected = fabric_affinity_case == "set-rejected";
            assert(affinity_set_attempts == (bound || set_rejected ? 1U : 0U));
            assert(affinity_restore_attempts == (bound ? 1U : 0U));
            assert(CPU_EQUAL(&numa_owner_mask, &original_owner_mask) && "startup must restore the owner affinity");
        }
        if (legacy_adxl || unknown_adxl || safe_adxl || direct_vmm) {
            assert(status == hixl::UNSUPPORTED && actual_domain == 0 && registrations == 2);
            if (safe_adxl || direct_vmm) {
                assert(runtime == nullptr && fabric_free_attempts == 2 && fabric_deregister_attempts == 1);
                assert(fabric_allocations.empty() && fabric_registrations.empty());
                assert(finalizations == 1 && acl_finalize_calls == 1);
            } else {
                assert(runtime != nullptr && fabric_free_attempts == 0 && fabric_deregister_attempts == 0);
                assert(fabric_allocations.size() == 2 && fabric_registrations.size() == 1);
                assert(afs_hixl_shutdown(runtime, error, sizeof(error)) == AFS_HIXL_QUARANTINED);
                assert(fabric_free_attempts == 0 && finalizations == 0 && acl_finalize_calls == 0);
            }
            return 0;
        }
        if (scenario == "fabric-listen-port" || scenario == "fabric-invalid-pool" ||
            scenario == "fabric-sdk-invalid") {
            assert(status == hixl::PARAM_INVALID && runtime == nullptr && actual_domain == 0);
            assert(acl_init_calls == 0 && fabric_opens == 0 && registrations == 0);
            return 0;
        }
        if (scenario == "fabric-unsupported-soc" || scenario == "fabric-unknown-domain" ||
            scenario == "fabric-provider-unavailable" || scenario == "fabric-partial-allocate" ||
            scenario == "fabric-partial-register") {
            assert(status == (scenario == "fabric-partial-allocate" ? hixl::RESOURCE_EXHAUSTED : hixl::UNSUPPORTED));
            assert(runtime == nullptr && actual_domain == 0);
            assert(fabric_allocations.empty() && fabric_registrations.empty());
            assert(acl_finalize_calls == 1);
            if (scenario == "fabric-unsupported-soc" || scenario == "fabric-unknown-domain") {
                assert(fabric_opens == 0 && finalizations == 0);
            }
            return 0;
        }
        if (fabric_initialize_timeout) {
            assert(status == hixl::TIMEOUT && runtime != nullptr && actual_domain == 0);
            assert(fabric_alloc_attempts == 0 && finalizations == 0 && acl_finalize_calls == 0);
            assert(afs_hixl_shutdown(runtime, error, sizeof(error)) == AFS_HIXL_QUARANTINED);
            return 0;
        }
        if (scenario == "fabric-start-quarantine" || fabric_throw_register || fabric_throw_allocate ||
            fabric_register_timeout) {
            assert(status != hixl::SUCCESS && runtime != nullptr && actual_domain == 0);
            assert(fabric_registrations.size() == (fabric_throw_register || fabric_register_timeout ? 2 : 1));
            assert(fabric_allocations.size() == 2);
            assert(afs_hixl_shutdown(runtime, error, sizeof(error)) != hixl::SUCCESS);
            assert(finalizations == 0 && acl_finalize_calls == 0);
            return 0;
        }
        assert(status == hixl::SUCCESS && runtime != nullptr && actual_domain == 7);
        assert(fabric_allocations.size() == 2 && registrations == 2);
        const char *peer = "127.0.0.1:7921";
        fabric_throw_connect = scenario == "fabric-connect-exception";
        if (scenario == "fabric-connect-timeout") { fabric_connect_status = hixl::TIMEOUT; }
        if (scenario == "fabric-connect-failure") { fabric_connect_status = hixl::FAILED; }
        if (fabric_connect_status != hixl::SUCCESS || fabric_throw_connect) {
            assert(afs_hixl_connect(runtime, peer, 123, error, sizeof(error)) == AFS_HIXL_QUARANTINED);
            assert(afs_hixl_connect(runtime, peer, 123, error, sizeof(error)) == AFS_HIXL_QUARANTINED);
            assert(afs_hixl_shutdown(runtime, error, sizeof(error)) == AFS_HIXL_QUARANTINED);
            assert(fabric_connect_calls == 1 && fabric_disconnect_calls == 0 && fabric_deregister_attempts == 0);
            assert(fabric_connected && fabric_allocations.size() == 2 && fabric_registrations.size() == 2);
            return 0;
        }
        assert(afs_hixl_connect(runtime, peer, 123, error, sizeof(error)) == hixl::SUCCESS);
        if (scenario == "fabric-peer-already-disconnected") {
            assert(afs_hixl_connect(runtime, "127.0.0.1:7922", 123, error, sizeof(error)) == hixl::SUCCESS);
            // The SDK has already dropped the first peer, but AFS still remembers it.
            assert(fabric_live_peers.erase(peer) == 1);
            assert(afs_hixl_shutdown(runtime, error, sizeof(error)) == hixl::SUCCESS);
            assert(fabric_disconnect_calls == 2 && fabric_live_peers.empty());
            assert(fabric_deregister_attempts == 2 && fabric_registrations.empty());
            assert(fabric_free_attempts == 2);
            assert(fabric_allocations.empty() && finalizations == 1 && acl_finalize_calls == 1);
            afs_hixl_destroy(runtime);
            return 0;
        }
        if (scenario == "fabric-async-write" || scenario == "fabric-async-write-poll-error") {
            const uint64_t slot = slots - 1;
            afs_hixl_window_t window{};
            assert(afs_hixl_reserve_export(runtime, slot, 1, 4, &window, error, sizeof(error)) == hixl::SUCCESS);
            assert(window.address == fabric_bases.at(1) + 4 * slot && window.length == 4);
            const afs_hixl_batch_window_t batch_window{slot, window.address, 4};
            const auto &source = async_write_source;
            std::memset(reinterpret_cast<void *>(window.address), 0, sizeof(source));
            uint32_t started = 0;
            write_mode = true;
            const auto result = afs_hixl_write_batch(runtime, peer, &batch_window, 1, source, sizeof(source),
                123, &started, error, sizeof(error));
            assert(result == hixl::SUCCESS && started == 1 && sync_calls == 1 && async_submits == 0 && async_polls == 0);
            assert(std::memcmp(reinterpret_cast<const void *>(window.address), source, sizeof(source)) == 0);
            assert(afs_hixl_release_export(runtime, slot, 1, error, sizeof(error)) == hixl::SUCCESS);
            assert(afs_hixl_shutdown(runtime, error, sizeof(error)) == hixl::SUCCESS);
            afs_hixl_destroy(runtime);
            assert(fabric_allocations.empty() && fabric_registrations.empty() && finalizations == 1);
            return 0;
        }
        const std::string multiwrite_prefix = "fabric-multiwrite-";
        if (scenario == "fabric-multiwrite" || scenario.find(multiwrite_prefix) == 0) {
            test_fabric_multiwrite(runtime, peer, scenario == "fabric-multiwrite" ? "" :
                                   scenario.substr(multiwrite_prefix.size()));
            return 0;
        }
        const std::string async_prefix = "fabric-async-";
        if (scenario == "fabric-async" || scenario.find(async_prefix) == 0) {
            test_fabric_async(runtime, peer, scenario == "fabric-async" ? "" : scenario.substr(async_prefix.size()));
            return 0;
        }
        const bool round_trip = scenario == "fabric-completed" || scenario == "fabric-capacity";
        const bool pinned_drain = scenario == "fabric-pinned-drain";
        const bool write_timeout = scenario == "fabric-write-timeout";
        if (round_trip || pinned_drain || write_timeout) {
            const auto slot = slots - 1;
            afs_hixl_window_t window{};
            assert(afs_hixl_reserve_export(runtime, slot, 1, 4, &window, error, sizeof(error)) == hixl::SUCCESS);
            assert(window.address == fabric_bases.at(1) + 4 * slot && window.length == 4);
            const afs_hixl_batch_window_t batch_window{slot, window.address, 4};
            auto *remote = reinterpret_cast<uint8_t *>(window.address);
            uint32_t started = 0;
            uint64_t transfer_ns = 0;
            if (round_trip) {
                const uint8_t payload[4] = {1, 2, 3, 4};
                std::memcpy(remote, payload, sizeof(payload));
                uint8_t output[4] = {};
                uint64_t copy_ns = 0;
                assert(read_sync_one(runtime, slot, peer, window.address, output, sizeof(output), 123, &started,
                    &transfer_ns, &copy_ns, error, sizeof(error)) == hixl::SUCCESS);
                assert(started == 1 && std::memcmp(output, payload, sizeof(output)) == 0);
            }
            if (pinned_drain) {
                uint64_t address = 0;
                assert(afs_hixl_read_sync_batch(runtime, peer, &batch_window, 1, &address, 123, &started,
                    &transfer_ns, error, sizeof(error)) == hixl::SUCCESS);
                assert(started == 1 && address != 0);
            } else {
                const uint8_t replacement[4] = {8, 7, 6, 5};
                write_mode = true;
                sync_status = write_timeout ? hixl::TIMEOUT : hixl::SUCCESS;
                const auto write_status = afs_hixl_write_batch(runtime, peer, &batch_window, 1, replacement,
                    sizeof(replacement), 123, &started, error, sizeof(error));
                assert(write_status == sync_status && started == 1);
                if (write_timeout) {
                    assert(afs_hixl_shutdown(runtime, error, sizeof(error)) == AFS_HIXL_QUARANTINED);
                    assert(fabric_connected && fabric_allocations.size() == 2 && fabric_registrations.size() == 2);
                    return 0;
                }
                assert(std::memcmp(remote, replacement, sizeof(replacement)) == 0);
            }
            assert(afs_hixl_release_export(runtime, slot, 1, error, sizeof(error)) == hixl::SUCCESS);
            if (pinned_drain) {
                assert(afs_hixl_shutdown(runtime, error, sizeof(error)) == hixl::FAILED);
                assert(fabric_disconnect_calls == 0 && fabric_deregister_attempts == 0);
                assert(afs_hixl_release_receives(runtime, &batch_window.slot_id, 1, error, sizeof(error)) == hixl::SUCCESS);
                test_fabric_async(runtime, peer, "");
                return 0;
            }
        }
        fabric_disconnect_timeout = scenario == "fabric-disconnect-timeout";
        fabric_deregister_timeout = scenario == "fabric-deregister-timeout";
        if (fabric_disconnect_timeout || fabric_deregister_timeout) {
            assert(afs_hixl_shutdown(runtime, error, sizeof(error)) == AFS_HIXL_QUARANTINED);
            assert(afs_hixl_shutdown(runtime, error, sizeof(error)) == AFS_HIXL_QUARANTINED);
            const size_t deregistered = fabric_deregister_timeout ? 1 : 0;
            assert(fabric_disconnect_calls == 1 && fabric_deregister_attempts == deregistered);
            assert(fabric_free_attempts == 0);
            assert(fabric_allocations.size() == 2 && fabric_registrations.size() == 2 - deregistered);
            assert(finalizations == 0 && acl_finalize_calls == 0);
            return 0;
        }
        const bool deregister_retry = scenario == "fabric-deregister-retry";
        if (deregister_retry) {
            fabric_deregister_fail_at = 2;
            assert(afs_hixl_shutdown(runtime, error, sizeof(error)) == hixl::FAILED);
            assert(fabric_disconnect_calls == 1 && fabric_deregister_attempts == 2);
            assert(fabric_allocations.size() == 2 && fabric_registrations.size() == 1 && finalizations == 0);
        }
        if (scenario == "fabric-free-unknown") {
            fabric_free_unknown = true;
            assert(afs_hixl_shutdown(runtime, error, sizeof(error)) == AFS_HIXL_QUARANTINED);
            fabric_free_unknown = false;
            assert(afs_hixl_shutdown(runtime, error, sizeof(error)) == AFS_HIXL_QUARANTINED);
            assert(fabric_allocations.size() == 2 && fabric_registrations.empty() && finalizations == 0);
            return 0;
        }
        if (scenario == "fabric-free-retry" || scenario == "fabric-free-exception") {
            fabric_fail_free = scenario == "fabric-free-retry";
            fabric_throw_free = !fabric_fail_free;
            const auto expected = fabric_throw_free ? AFS_HIXL_QUARANTINED : hixl::FAILED;
            assert(afs_hixl_shutdown(runtime, error, sizeof(error)) == expected);
            assert(!fabric_connected && fabric_allocations.size() == 2 && finalizations == 0);
            assert(afs_hixl_connect(runtime, peer, 123, error, sizeof(error)) == expected);
            fabric_fail_free = false;
            if (fabric_throw_free) {
                fabric_throw_free = false;
                assert(afs_hixl_shutdown(runtime, error, sizeof(error)) == AFS_HIXL_QUARANTINED);
                assert(fabric_allocations.size() == 2 && finalizations == 0);
                return 0;
            }
        }
        assert(afs_hixl_shutdown(runtime, error, sizeof(error)) == hixl::SUCCESS);
        if (deregister_retry) {
            assert(fabric_disconnect_calls == 1 && fabric_deregister_attempts == 3);
        }
        afs_hixl_destroy(runtime);
        assert(fabric_allocations.empty() && fabric_registrations.empty() && finalizations == 1);
        return 0;
    }
    if (scenario == "roce-default-slot-count") {
        const size_t slots = 256;
        const auto status = afs_hixl_start(0, "127.0.0.1:7920", 0, 4, slots, slots,
            AFS_HIXL_TRANSPORT_ROCE, 0, 0, nullptr, &actual_domain, &runtime, error, sizeof(error));
        assert(status == hixl::SUCCESS && registrations == 2 * slots);
        assert(afs_hixl_shutdown(runtime, error, sizeof(error)) == hixl::SUCCESS);
        afs_hixl_destroy(runtime);
        assert(allocations == 0);
        return 0;
    }
    const bool roce_pool = scenario.find("roce-pool-") == 0;
    const bool hccs = scenario.find("hccs-") == 0 || scenario == "numa-relay";
    relay_mode = hccs || roce_pool;
    if (roce_pool) {
        if (scenario != "roce-pool-missing-intra") {
            assert(setenv("HCCL_INTRA_ROCE_ENABLE", "1", 1) == 0);
        }
        assert(setenv("HCCL_INTRA_PCIE_ENABLE", scenario == "roce-pool-pcie-conflict" ? "1" : "0", 1) == 0);
        if (scenario != "roce-pool-missing-inter") {
            assert(setenv("HCCL_INTER_HCCS_DISABLE", scenario == "roce-pool-hccs-conflict" ? "FALSE" : "TRUE", 1) == 0);
        }
        // RoCE pool does not require an A3 SoC or an HCCS domain.
        soc_name = "Ascend910B2";
        fail_domain = true;
    }
    if (scenario.find("numa-") == 0) {
        assert(argc >= 5);
        numa_pci_root = argv[2];
        numa_cpu_root = argv[3];
        numa_owner_mask_available = std::strcmp(argv[4], "mask") == 0;
        assert(numa_owner_mask_available || (std::strcmp(argv[4], "failure") == 0 && argc == 5));
        CPU_ZERO(&numa_owner_mask);
        for (int i = 5; i < argc; ++i) {
            const int cpu = std::stoi(argv[i]);
            assert(cpu >= 0 && cpu < CPU_SETSIZE);
            CPU_SET(cpu, &numa_owner_mask);
        }

        const bool pci_known = scenario == "numa-roce" || scenario == "numa-relay" ||
            scenario == "numa-non-default" || scenario == "numa-set-rejected" || scenario == "numa-alloc-failure";
        const bool worker_node_known = scenario == "numa-worker" || scenario == "numa-worker-non-default";
        if (worker_node_known) { expected_numa_node = 4; }
        reject_preferred = scenario == "numa-set-rejected";
        if (scenario == "numa-non-default" || scenario == "numa-worker-non-default") { initial_policy = MPOL_BIND; }
        const bool prefer = (pci_known || worker_node_known) && initial_policy == MPOL_DEFAULT && !reject_preferred;
        current_policy = initial_policy;
        if (scenario == "numa-alloc-failure") { fail_host_alloc_at = 2; }

        const auto status = afs_hixl_start(numa_user_id, "127.0.0.1:7920", 0, 4, 1, 1,
            hccs ? AFS_HIXL_TRANSPORT_HCCS : AFS_HIXL_TRANSPORT_ROCE,
            relay_mode ? 4 : 0, relay_mode ? 8 : 0, nullptr, &actual_domain, &runtime, error, sizeof(error));
        if (fail_host_alloc_at != 0) {
            assert(status != 0 && runtime == nullptr && allocations == 0);
            assert(std::strstr(error, "aclrtMallocHost") != nullptr);
        } else {
            assert(status == 0 && runtime != nullptr && allocations == 2);
        }
        // Startup allocates one receive and one export slot. Even the failed
        // allocation must observe the desired policy and restore it afterward.
        const int expected = prefer ? MPOL_PREFERRED : initial_policy;
        assert((host_alloc_policies == std::vector<int>{expected, expected}) &&
               "both receive and export allocations must observe the expected policy");
        assert(current_policy == initial_policy);
        assert(user_to_logic_calls == 1 && pci_address_calls == 1);
        assert(owner_cpus_calls == (pci_known ? 0U : 1U) &&
               "only an unknown PCI node may trigger an owner CPU mask query");
        if (prefer) {
            assert(preferred_attempts == 2 && default_restores == 2);
        } else if (reject_preferred) {
            assert(preferred_attempts > 0 && default_restores == 0);
        } else {
            assert(preferred_attempts == 0 && default_restores == 0);
        }
        if (runtime != nullptr) {
            assert(afs_hixl_shutdown(runtime, error, sizeof(error)) == 0);
            afs_hixl_destroy(runtime);
            assert(allocations == 0);
        }
        return 0;
    }
    assert(argc == 2);
    if (scenario == "roce-listen-port" || scenario == "hccs-listen-port" || scenario == "roce-pool-listen-port") { expected_listen_port = 27666; }
    if (scenario == "roce-max-listen-port") { expected_listen_port = 65535; }
    if (scenario == "roce-invalid-listen-port" || scenario == "hccs-invalid-listen-port") { expected_listen_port = 65536; }
    if (scenario == "hccs-unsupported-soc") { soc_name = "Ascend910B2"; }
    if (scenario == "hccs-null-soc") { soc_name = nullptr; }
    if (scenario == "hccs-unknown-domain") { fail_domain = true; }
    if (scenario == "hccs-negative-domain") { domain_id = -1; }
    if (scenario == "hccs-roce-conflict") { assert(setenv("HCCL_INTRA_ROCE_ENABLE", "1", 1) == 0); }
    if (scenario == "hccs-inter-roce-conflict") { assert(setenv("HCCL_INTER_HCCS_DISABLE", "TRUE", 1) == 0); }
    if (scenario == "hccs-completed") { assert(setenv("HCCL_INTER_HCCS_DISABLE", "FALSE", 1) == 0); }
    auto start = [&](size_t count = 4, size_t size_mib = 8) {
        return afs_hixl_start(0, "127.0.0.1:7920", expected_listen_port, 4, 1, 1,
            hccs ? AFS_HIXL_TRANSPORT_HCCS : AFS_HIXL_TRANSPORT_ROCE,
            relay_mode ? count : 0, relay_mode ? size_mib : 0, nullptr, &actual_domain, &runtime, error, sizeof(error));
    };
    if (scenario.find("roce-async-") == 0 || scenario == "roce-pool-async-refusal" ||
        scenario == "hccs-async-refusal") {
        assert(afs_hixl_start(0, "127.0.0.1:7920", 0, 4, 2, 2,
            hccs ? AFS_HIXL_TRANSPORT_HCCS : AFS_HIXL_TRANSPORT_ROCE,
            relay_mode ? 4 : 0, relay_mode ? 8 : 0, nullptr, &actual_domain, &runtime, error, sizeof(error)) == 0);
        test_host_transfers(runtime, scenario);
        return 0;
    }
    if (scenario == "roce-initialize-failure" || scenario == "roce-pool-initialize-failure") {
        fail_host_initialize = true;
        assert(start() == hixl::FAILED);
        assert(runtime == nullptr && registrations == 0 && acl_finalize_calls == 1);
        assert(std::string(error) == (relay_mode ? "HIXL Initialize failed" :
            "HIXL roce:device Initialize failed; check CANN/HIXL CS kernel package and deployment"));
        return 0;
    }
    if (scenario == "roce-connect-failure" || scenario == "roce-pool-connect-failure") {
        assert(start() == hixl::SUCCESS);
        const char *peer = "127.0.0.1:7921";
        fail_host_connect = true;
        assert(afs_hixl_connect(runtime, peer, 1000, error, sizeof(error)) == hixl::TIMEOUT);
        assert(std::string(error) == (relay_mode ? "HIXL Connect failed" :
            "HIXL roce:device Connect failed; check peer NPU link and device address family"));
        fail_host_connect = false;
        assert(afs_hixl_connect(runtime, peer, 1000, error, sizeof(error)) == hixl::SUCCESS);
        assert(afs_hixl_shutdown(runtime, error, sizeof(error)) == hixl::SUCCESS);
        afs_hixl_destroy(runtime);
        assert(allocations == 0);
        return 0;
    }
    if (scenario == "roce-rejects-fabric-sdk-options") {
        const auto unset = AFS_HIXL_FABRIC_OPTION_UNSET;
        const afs_hixl_fabric_options_t tuning{unset, unset, unset, 0, unset};
        assert(afs_hixl_start(0, "127.0.0.1:7920", 0, 4, 1, 1,
            AFS_HIXL_TRANSPORT_ROCE, 0, 0, &tuning, &actual_domain, &runtime, error, sizeof(error)) ==
            hixl::PARAM_INVALID);
        assert(runtime == nullptr && acl_init_calls == 0);
        return 0;
    }
    auto start_on = [&](int32_t device_id, const char *engine_id, uint32_t listen_port, void **out) {
        expected_listen_port = listen_port;
        return afs_hixl_start(device_id, engine_id, listen_port, 4, 1, 1,
            AFS_HIXL_TRANSPORT_ROCE, 0, 0, nullptr, &actual_domain, out, error, sizeof(error));
    };
    if (scenario == "hccs-direct" || scenario == "hccs-partial-pool" || scenario == "roce-pool-partial") {
        assert(start(scenario == "hccs-direct" ? 0 : 4, 0) == hixl::PARAM_INVALID);
        assert(runtime == nullptr && allocations == 0 && acl_init_calls == 0);
        return 0;
    }
    if (scenario == "roce-pool-missing-intra" || scenario == "roce-pool-missing-inter" ||
        scenario == "roce-pool-pcie-conflict" || scenario == "roce-pool-hccs-conflict") {
        assert(start() == hixl::PARAM_INVALID);
        assert(runtime == nullptr && allocations == 0 && acl_init_calls == 0);
        return 0;
    }
    if (scenario == "hccs-invalid-pool" || scenario == "roce-invalid-listen-port" ||
        scenario == "hccs-invalid-listen-port") {
        assert(start(64, 8) != 0); assert(runtime == nullptr); assert(allocations == 0); return 0;
    }
    if (scenario == "hccs-unsupported-soc" || scenario == "hccs-null-soc" || scenario == "hccs-roce-conflict" ||
        scenario == "hccs-unknown-domain" || scenario == "hccs-negative-domain" || scenario == "hccs-inter-roce-conflict") {
        assert(start() != 0); assert(runtime == nullptr); assert(allocations == 0); return 0;
    }
    if (scenario == "hccs-host-slot-pool-limit") {
        auto start_pool = [&](size_t receive, size_t exports) {
            return afs_hixl_start(0, "127.0.0.1:7920", 0, 4, receive, exports,
                AFS_HIXL_TRANSPORT_HCCS, 4, 8, nullptr, &actual_domain, &runtime, error, sizeof(error));
        };
        assert(start_pool(4097, 1) == hixl::PARAM_INVALID);
        assert(runtime == nullptr && allocations == 0 && acl_init_calls == 0);
        assert(start_pool(1, 4097) == hixl::PARAM_INVALID);
        assert(runtime == nullptr && allocations == 0 && acl_init_calls == 0);
        assert(start_pool(4096, 4096) == 0);
        assert(runtime != nullptr && allocations == 8192 && registrations == 0);
        assert(afs_hixl_shutdown(runtime, error, sizeof(error)) == 0);
        afs_hixl_destroy(runtime);
        assert(allocations == 0);
        return 0;
    }
    if (scenario == "hccs-large-host-pool-alloc-failure") {
        // Relay does not register Host slots, so it can try a pool beyond
        // the direct SDK limit without allocating the full pool in this test.
        fail_host_alloc_at = 2;
        assert(afs_hixl_start(0, "127.0.0.1:7920", 0, 4 * 1024 * 1024, 2001, 2000,
            AFS_HIXL_TRANSPORT_HCCS, 4, 8, nullptr, &actual_domain, &runtime, error, sizeof(error)) != 0);
        assert(runtime == nullptr && allocations == 0 && acl_init_calls == 1);
        assert(registrations == 0 && acl_finalize_calls == 1);
        assert(std::strstr(error, "aclrtMallocHost") != nullptr);
        return 0;
    }
    if (scenario == "roce-host-pool-limit" || scenario == "large-host-pool-alloc-failure") {
        auto start_pool = [&](size_t window_bytes, size_t receive, size_t exports) {
            return afs_hixl_start(0, "127.0.0.1:7920", 0, window_bytes, receive, exports,
                AFS_HIXL_TRANSPORT_ROCE, 0, 0, nullptr, &actual_domain, &runtime, error, sizeof(error));
        };
        if (scenario == "large-host-pool-alloc-failure") {
            // The dimensions exceed 1 GiB, but the second allocation fails.
            fail_host_alloc_at = 2;
            assert(start_pool(4 * 1024 * 1024, 129, 130) != 0);
            assert(runtime == nullptr && allocations == 0 && acl_init_calls == 1);
            assert(registrations == 1 && acl_finalize_calls == 1);
            assert(std::strstr(error, "aclrtMallocHost") != nullptr);
            return 0;
        }
        assert(start_pool(4, 2000, 2001) == hixl::RESOURCE_EXHAUSTED);
        assert(runtime == nullptr && allocations == 0 && acl_init_calls == 0);
        if (std::numeric_limits<size_t>::max() > std::numeric_limits<uint32_t>::max()) {
            const size_t too_many = static_cast<size_t>(uint64_t{1} << 32);
            assert(start_pool(4, 1, too_many) == hixl::PARAM_INVALID);
            assert(runtime == nullptr && allocations == 0 && acl_init_calls == 0);
        }
        assert(start_pool(4, 3870, 130) == 0);
        assert(allocations == 4000 && registrations == 4000);
        afs_hixl_window_t window{};
        assert(afs_hixl_reserve_export(runtime, 129, 1, 4, &window, error, sizeof(error)) == 0);
        assert(window.slot_id == 129 && window.address != 0);
        assert(afs_hixl_reserve_export(runtime, 130, 1, 4, &window, error, sizeof(error)) == hixl::PARAM_INVALID);
        assert(afs_hixl_reserve_export(runtime, std::numeric_limits<uint64_t>::max(), 1, 4,
            &window, error, sizeof(error)) == hixl::PARAM_INVALID);
        assert(afs_hixl_release_export(runtime, 129, 1, error, sizeof(error)) == 0);
        assert(afs_hixl_connect(runtime, "127.0.0.1:7921", 1000, error, sizeof(error)) == 0);
        char source[] = "read";
        char output[4] = {};
        uint32_t dispatched = 0;
        uint64_t sdk_ns = 0;
        const uint64_t receive_id = 3869;
        const afs_hixl_batch_window_t descriptor{receive_id, reinterpret_cast<uintptr_t>(source), sizeof(output)};
        uint64_t address = 0;
        assert(afs_hixl_read_sync_batch(runtime, "127.0.0.1:7921", &descriptor, 1, &address, 123,
            &dispatched, &sdk_ns, error, sizeof(error)) == 0);
        assert(dispatched == 1 && address != 0);
        std::memcpy(output, reinterpret_cast<const void *>(static_cast<uintptr_t>(address)), sizeof(output));
        assert(std::memcmp(source, output, sizeof(output)) == 0);
        assert(afs_hixl_release_receives(runtime, &receive_id, 1, error, sizeof(error)) == 0);
        assert(afs_hixl_shutdown(runtime, error, sizeof(error)) == 0);
        afs_hixl_destroy(runtime);
        assert(allocations == 0);
        return 0;
    }
    if (scenario == "reserve-export") {
        assert(start() == 0);
        afs_hixl_window_t window{};
        assert(afs_hixl_reserve_export(runtime, 0, 1, 0, &window, error, sizeof(error)) != 0);
        assert(afs_hixl_reserve_export(runtime, 0, 1, 5, &window, error, sizeof(error)) != 0);
        assert(afs_hixl_reserve_export(runtime, 0, 1, 3, nullptr, error, sizeof(error)) != 0);
        assert(afs_hixl_reserve_export(runtime, 0, 1, 3, &window, error, sizeof(error)) == 0);
        assert(window.slot_id == 0 && window.generation == 1 && window.length == 3);
        assert(window.address != 0);
        auto *bytes = reinterpret_cast<char *>(static_cast<uintptr_t>(window.address));
        assert(std::memcmp(bytes, "\0\0\0", 3) == 0);
        // The slot is the caller's until release: it can be written directly
        // and neither a second reservation nor shutdown may take it back.
        std::memcpy(bytes, "abc", 3);
        afs_hixl_window_t busy{};
        assert(afs_hixl_reserve_export(runtime, 0, 2, 3, &busy, error, sizeof(error)) != 0);
        assert(afs_hixl_shutdown(runtime, error, sizeof(error)) != 0);
        assert(afs_hixl_release_export(runtime, 0, 1, error, sizeof(error)) == 0);
        assert(afs_hixl_reserve_export(runtime, 0, 2, 4, &busy, error, sizeof(error)) == 0);
        assert(busy.address == window.address && busy.length == 4);
        assert(std::memcmp(bytes, "abc\0", 4) == 0);
        assert(afs_hixl_release_export(runtime, 0, 2, error, sizeof(error)) == 0);
        assert(afs_hixl_shutdown(runtime, error, sizeof(error)) == 0);
        afs_hixl_destroy(runtime);
        return 0;
    }
    retain_failed_start = std::string(argv[1]) == "startup-cleanup-failed";
    if (retain_failed_start) {
        assert(start() == hixl::UNSUPPORTED);
        // A non-null failure handle signals retained resources, so preferred
        // mode must not mistake this for a safe capability refusal.
        assert(runtime != nullptr); assert(allocations == 1);
        assert(device_resets[0] == 0); assert(acl_finalize_calls == 0);
        assert(afs_hixl_shutdown(runtime, error, sizeof(error)) != 0);
        return 0;
    }
    if (scenario == "shared-acl-device-leases") {
        void *first = nullptr;
        void *second = nullptr;
        assert(start_on(0, "127.0.0.1:7920", 27666, &first) == 0);
        assert(start_on(1, "127.0.0.1:7921", 27667, &second) == 0);
        assert(first != nullptr && second != nullptr && first != second);
        assert(acl_init_calls == 1);
        assert(afs_hixl_shutdown(first, error, sizeof(error)) == 0);
        afs_hixl_destroy(first);
        assert(device_resets[0] == 1 && device_resets[1] == 0);
        assert(acl_finalize_calls == 0);
        assert(afs_hixl_connect(second, "127.0.0.1:7922", 1000, error, sizeof(error)) == 0);
        assert(afs_hixl_shutdown(second, error, sizeof(error)) == 0);
        afs_hixl_destroy(second);
        assert(device_resets[1] == 1 && acl_finalize_calls == 1);
        return 0;
    }
    if (scenario == "shared-acl-same-device-leases") {
        void *first = nullptr;
        void *second = nullptr;
        assert(start_on(0, "127.0.0.1:7920", 27666, &first) == 0);
        assert(start_on(0, "127.0.0.1:7921", 27667, &second) == 0);
        assert(acl_init_calls == 1);
        assert(afs_hixl_shutdown(first, error, sizeof(error)) == 0);
        afs_hixl_destroy(first);
        assert(device_resets[0] == 0 && acl_finalize_calls == 0);
        assert(afs_hixl_connect(second, "127.0.0.1:7922", 1000, error, sizeof(error)) == 0);
        assert(afs_hixl_shutdown(second, error, sizeof(error)) == 0);
        afs_hixl_destroy(second);
        assert(device_resets[0] == 1 && acl_finalize_calls == 1);
        return 0;
    }
    if (scenario == "external-acl-init") {
        external_acl_init = true;
        assert(start_on(0, "127.0.0.1:7920", 27666, &runtime) == 0);
        assert(acl_init_calls == 1);
        assert(afs_hixl_shutdown(runtime, error, sizeof(error)) == 0);
        afs_hixl_destroy(runtime);
        assert(device_resets[0] == 1 && acl_finalize_calls == 0);
        return 0;
    }
    if (scenario == "acl-reset-retry") {
        assert(start_on(0, "127.0.0.1:7920", 27666, &runtime) == 0);
        fail_device_reset = true;
        assert(afs_hixl_shutdown(runtime, error, sizeof(error)) != 0);
        assert(device_resets[0] == 1 && acl_finalize_calls == 0);
        fail_device_reset = false;
        assert(afs_hixl_shutdown(runtime, error, sizeof(error)) == 0);
        afs_hixl_destroy(runtime);
        assert(device_resets[0] == 2 && acl_finalize_calls == 1 && finalizations == 1);
        return 0;
    }
    if (scenario == "acl-finalize-retry") {
        assert(start_on(0, "127.0.0.1:7920", 27666, &runtime) == 0);
        fail_acl_finalize = true;
        assert(afs_hixl_shutdown(runtime, error, sizeof(error)) != 0);
        assert(device_resets[0] == 1 && acl_finalize_calls == 1);
        assert(afs_hixl_shutdown(runtime, error, sizeof(error)) == 0);
        afs_hixl_destroy(runtime);
        assert(device_resets[0] == 1 && acl_finalize_calls == 2 && finalizations == 1);
        return 0;
    }
    if (scenario.find("-write-") != std::string::npos) {
        write_mode = true;
        batch_mode = true;
        constexpr char peer[] = "127.0.0.1:7921";
        assert(afs_hixl_start(0, "127.0.0.1:7920", 0, 4, 2, 2,
            hccs ? AFS_HIXL_TRANSPORT_HCCS : AFS_HIXL_TRANSPORT_ROCE,
            relay_mode ? 4 : 0, relay_mode ? 8 : 0, nullptr, &actual_domain, &runtime, error, sizeof(error)) == 0);
        assert(afs_hixl_connect(runtime, peer, 1000, error, sizeof(error)) == 0);
        afs_hixl_window_t exports[2]{};
        assert(afs_hixl_reserve_export(runtime, 0, 1, 3, &exports[0], error, sizeof(error)) == 0);
        assert(afs_hixl_reserve_export(runtime, 1, 1, 4, &exports[1], error, sizeof(error)) == 0);
        afs_hixl_batch_window_t windows[]{{0, exports[0].address, 3}, {1, exports[1].address, 4}};
        uint8_t payload[]{'a', 'b', 'c', 'd', 'e', 'f', 'g'};
        uint32_t dispatched = 1;
        auto write = [&](size_t len, uint32_t timeout = 123) {
            return afs_hixl_write_batch(runtime, peer, windows, 2, payload, len, timeout,
                                        &dispatched, error, sizeof(error));
        };
        assert(write(sizeof(payload) - 1) == hixl::PARAM_INVALID && dispatched == 0);
        assert(sync_calls == 0);
        if (scenario.find("-write-success") != std::string::npos) {
            assert(setenv("AFS_HIXL_TEST_FAIL_BEFORE_DISPATCH", "1", 1) == 0);
            assert(write(sizeof(payload)) != 0 && dispatched == 0);
            assert(unsetenv("AFS_HIXL_TEST_FAIL_BEFORE_DISPATCH") == 0);
            for (int attempt = 0; attempt < 2; ++attempt) {
                ++payload[0];
                assert(write(sizeof(payload)) == 0 && dispatched == 1);
                assert(std::memcmp(reinterpret_cast<void *>(exports[0].address), payload, 3) == 0);
                assert(std::memcmp(reinterpret_cast<void *>(exports[1].address), payload + 3, 4) == 0);
            }
            assert(batch_descriptors == 2 && batch_bytes == 7);
            assert(sync_calls == 2);
            assert(afs_hixl_release_export(runtime, 0, 1, error, sizeof(error)) == 0);
            assert(afs_hixl_release_export(runtime, 1, 1, error, sizeof(error)) == 0);
            assert(afs_hixl_shutdown(runtime, error, sizeof(error)) == 0);
            afs_hixl_destroy(runtime);
        } else {
            throw_sync = scenario.find("-write-exception") != std::string::npos;
            sync_status = scenario.find("-timeout") != std::string::npos ? hixl::TIMEOUT : hixl::FAILED;
            const auto status = write(sizeof(payload), 123);
            assert(status != 0 && dispatched == 1 && sync_calls == 1);
            if (sync_status == hixl::TIMEOUT) { assert(status == hixl::TIMEOUT); }
            assert(write(sizeof(payload)) != 0 && dispatched == 0);
            assert(afs_hixl_shutdown(runtime, error, sizeof(error)) != 0);
            assert(allocations == 4 && finalizations == 0);
        }
        return 0;
    }
    if (scenario == "roce-batch-100mib" || scenario == "hccs-batch-100mib") {
        batch_mode = true;
        constexpr size_t window_bytes = 4u * 1024u * 1024u;
        constexpr size_t window_count = 25;
        constexpr size_t total_bytes = window_count * window_bytes;
        assert(afs_hixl_start(0, "127.0.0.1:7920", expected_listen_port, window_bytes, window_count, 1,
            hccs ? AFS_HIXL_TRANSPORT_HCCS : AFS_HIXL_TRANSPORT_ROCE,
            relay_mode ? 4 : 0, relay_mode ? 8 : 0, nullptr, &actual_domain, &runtime, error, sizeof(error)) == 0);
        assert(allocations == window_count + 1);
        assert(afs_hixl_connect(runtime, "127.0.0.1:7921", 1000, error, sizeof(error)) == 0);

        std::vector<uint8_t> source_bytes(total_bytes);
        for (size_t index = 0; index < total_bytes; ++index) {
            source_bytes[index] = static_cast<uint8_t>(index % 251u);
        }
        std::vector<afs_hixl_batch_window_t> windows(window_count);
        for (size_t index = 0; index < window_count; ++index) {
            windows[index].slot_id = window_count - 1 - index;
            windows[index].remote_address =
                reinterpret_cast<uintptr_t>(source_bytes.data() + index * window_bytes);
            windows[index].length = window_bytes;
        }
        std::vector<uint8_t> output(total_bytes, 0);
        char rejection[512] = {};
        const size_t sdk_baseline = sync_calls;
        auto rejects = [&](const std::vector<afs_hixl_batch_window_t> &bad) {
            uint32_t dispatch = 999;
            uint64_t sdk_ns = 17;
            uint64_t copy_ns = 17;
            assert(read_sync_into(runtime, "127.0.0.1:7921", bad.data(), bad.size(),
                output.data(), output.size(), 123, &dispatch, &sdk_ns, &copy_ns,
                rejection, sizeof(rejection)) != 0);
            assert(sdk_ns == 0 && copy_ns == 0);
            assert(dispatch == 0 && sync_calls == sdk_baseline);
        };

        rejects({});
        auto duplicate = windows;
        duplicate[1].slot_id = duplicate[0].slot_id;
        rejects(duplicate);
        auto empty = windows;
        empty[0].length = 0;
        rejects(empty);
        auto null_remote = windows;
        null_remote[0].remote_address = 0;
        rejects(null_remote);
        auto overflowing_remote = windows;
        overflowing_remote[0].remote_address = std::numeric_limits<uintptr_t>::max();
        rejects(overflowing_remote);
        auto outside = windows;
        outside[0].slot_id = window_count;
        rejects(outside);
        auto oversized = windows;
        oversized[0].length = window_bytes + 1;
        rejects(oversized);

        uint32_t dispatch = 0;
        uint64_t sdk_ns = 0;
        uint64_t copy_ns = 0;
        assert(read_sync_into(runtime, "127.0.0.1:7921", windows.data(), windows.size(),
            output.data(), output.size(), 123, &dispatch, &sdk_ns, &copy_ns,
            error, sizeof(error)) == 0);
        assert(dispatch == 1 && sync_calls == sdk_baseline + 1);
        assert(std::memcmp(output.data(), source_bytes.data(), total_bytes) == 0);
        assert(sdk_ns >= 4000000 && copy_ns > 0);
        assert(batch_descriptors == window_count);
        assert(batch_bytes == total_bytes);
        assert(afs_hixl_shutdown(runtime, error, sizeof(error)) == 0);
        afs_hixl_destroy(runtime);
        assert(allocations == 0);
        assert(finalizations == 1);
        return 0;
    }
    assert(start() == 0);
    assert(allocations == 2);
    if (std::string(argv[1]) == "roce" || std::string(argv[1]) == "roce-listen-port" ||
        std::string(argv[1]) == "roce-max-listen-port") {
        assert(device_roce);
        assert(afs_hixl_shutdown(runtime, error, sizeof(error)) == 0);
        afs_hixl_destroy(runtime);
        assert(allocations == 0);
        return 0;
    }
    assert(afs_hixl_connect(runtime, "127.0.0.1:7921", 1000, error, sizeof(error)) == 0);
    char source[4] = {'r', 'e', 'a', 'd'};
    uint32_t dispatch_started = 0;
    if (scenario == "roce-pre-dispatch-bad-alloc" || scenario == "hccs-pre-dispatch-bad-alloc") {
        char output[4] = {};
        uint64_t sdk_ns = 0;
        uint64_t copy_ns = 0;
        auto call = [&]() {
            return read_sync_one(runtime, 0, "127.0.0.1:7921",
                reinterpret_cast<uintptr_t>(source), reinterpret_cast<uint8_t *>(output),
                sizeof(output), 123, &dispatch_started, &sdk_ns, &copy_ns, error, sizeof(error));
        };

        uint32_t status = call();
        assert(status == 0 && dispatch_started == 1);
        assert(std::memcmp(output, source, 4) == 0);

        // Fail deterministically between Host slot reservation and dispatch;
        // the bridge must roll the reservation back without submitting.
        assert(setenv("AFS_HIXL_TEST_FAIL_BEFORE_DISPATCH", "1", 1) == 0);
        dispatch_started = 0;
        status = call();
        assert(unsetenv("AFS_HIXL_TEST_FAIL_BEFORE_DISPATCH") == 0);
        assert(status != 0 && dispatch_started == 0);
        assert(sync_calls == 1);

        dispatch_started = 0;
        status = call();
        assert(status == 0 && dispatch_started == 1);
        assert(std::memcmp(output, source, 4) == 0);
        assert(afs_hixl_shutdown(runtime, error, sizeof(error)) == 0);
        afs_hixl_destroy(runtime);
        assert(allocations == 0);
        return 0;
    }
    if (scenario == "roce-pre-dispatch-deadline" || scenario == "hccs-pre-dispatch-deadline") {
        const char *peer = "127.0.0.1:7921";
        const afs_hixl_batch_window_t window{0, reinterpret_cast<uintptr_t>(source), sizeof(source)};
        uint64_t address = 17;
        uint64_t sdk_ns = 17;
        dispatch_started = 1;
        // The test hook holds the reserved slot past the 1 ms budget.
        assert(setenv("AFS_HIXL_TEST_DELAY_BEFORE_DISPATCH", "1", 1) == 0);
        const auto result = afs_hixl_read_sync_batch(runtime, peer, &window, 1, &address, 1,
            &dispatch_started, &sdk_ns, error, sizeof(error));
        assert(unsetenv("AFS_HIXL_TEST_DELAY_BEFORE_DISPATCH") == 0);
        assert(result == hixl::TIMEOUT && dispatch_started == 0 && sync_calls == 0);
        assert(sdk_ns == 0 && address == 17);

        // Retry the same slot to prove the expired READ returned its reservation.
        uint8_t output[sizeof(source)] = {};
        uint64_t copy_ns = 0;
        assert(read_sync_into(runtime, peer, &window, 1, output, sizeof(output), 123,
            &dispatch_started, &sdk_ns, &copy_ns, error, sizeof(error)) == 0);
        assert(dispatch_started == 1 && sync_calls == 1);
        assert(std::memcmp(output, source, sizeof(output)) == 0);
        assert(afs_hixl_shutdown(runtime, error, sizeof(error)) == 0);
        afs_hixl_destroy(runtime);
        assert(allocations == 0 && finalizations == 1);
        return 0;
    }
    if (scenario == "hccs-pinned-read" || scenario == "roce-pinned-read") {
        afs_hixl_batch_window_t window{0, reinterpret_cast<uintptr_t>(source), 4};
        uint64_t address = 0;
        uint64_t sdk_ns = 0;
        sync_status = hixl::SUCCESS;
        assert(afs_hixl_read_sync_batch(runtime, "127.0.0.1:7921", &window, 1, &address, 123, &dispatch_started,
            &sdk_ns, error, sizeof(error)) == 0);
        assert(dispatch_started == 1 && address != 0);
        assert(std::memcmp(reinterpret_cast<const void *>(static_cast<uintptr_t>(address)), source, 4) == 0);
        // The slot stays the caller's until it is released.
        uint64_t second = 0;
        assert(afs_hixl_read_sync_batch(runtime, "127.0.0.1:7921", &window, 1, &second, 123, &dispatch_started,
            &sdk_ns, error, sizeof(error)) != 0);
        assert(dispatch_started == 0 && sync_calls == 1);
        assert(afs_hixl_shutdown(runtime, error, sizeof(error)) != 0);
        const uint64_t unknown = 9;
        assert(afs_hixl_release_receives(runtime, &unknown, 1, error, sizeof(error)) != 0);
        const uint64_t slot = 0;
        assert(afs_hixl_release_receives(runtime, nullptr, 1, error, sizeof(error)) != 0);
        // Reject an oversized batch before changing the pinned slot.
        const std::vector<uint64_t> oversized(AFS_HIXL_MAX_BATCH_WINDOWS + 1, slot);
        assert(afs_hixl_release_receives(runtime, oversized.data(), oversized.size(), error, sizeof(error)) != 0);
        assert(afs_hixl_release_receives(runtime, &slot, 1, error, sizeof(error)) == 0);
        assert(afs_hixl_release_receives(runtime, &slot, 1, error, sizeof(error)) != 0);
        assert(afs_hixl_shutdown(runtime, error, sizeof(error)) == 0);
        afs_hixl_destroy(runtime);
        return 0;
    }
    assert(registrations == (relay_mode ? 0 : 2));
    assert(actual_domain == (hccs ? 7 : 0));
    uint8_t output[4] = {};
    uint64_t sdk_transfer_ns = 17;
    uint64_t output_copy_ns = 17;
    const bool invalid = scenario.find("-pre-submit-invalid") != std::string::npos;
    sync_status = scenario.find("-timeout") != std::string::npos ? hixl::TIMEOUT :
        scenario.find("-failed") != std::string::npos ? hixl::FAILED : hixl::SUCCESS;
    throw_sync = scenario.find("-exception") != std::string::npos;
    auto read = [&](uint32_t timeout) {
        return read_sync_one(runtime, 0, "127.0.0.1:7921", reinterpret_cast<uintptr_t>(source),
            output, sizeof(output), timeout, &dispatch_started, &sdk_transfer_ns, &output_copy_ns,
            error, sizeof(error));
    };
    const auto result = read(invalid ? 0 : 123);
    if (invalid) {
        assert(result != 0 && dispatch_started == 0 && sync_calls == 0);
        assert(sdk_transfer_ns == 0 && output_copy_ns == 0);
    } else if (throw_sync || sync_status != hixl::SUCCESS) {
        assert(result != 0 && dispatch_started == 1 && sync_calls == 1);
        if (sync_status == hixl::TIMEOUT) { assert(result == hixl::TIMEOUT); }
        assert(sdk_transfer_ns == 0 && output_copy_ns == 0 && output[0] == 0);
        assert(read(123) != 0 && dispatch_started == 0 && sync_calls == 1);
        assert(afs_hixl_shutdown(runtime, error, sizeof(error)) != 0);
        assert(allocations == 2 && finalizations == 0);
        return 0;
    } else {
        assert(result == 0 && dispatch_started == 1 && sync_calls == 1);
        assert(std::memcmp(output, source, sizeof(output)) == 0);
        assert(sdk_transfer_ns >= 4000000 && output_copy_ns < sdk_transfer_ns);
    }
    assert(afs_hixl_shutdown(runtime, error, sizeof(error)) == 0);
    afs_hixl_destroy(runtime);
    assert(allocations == 0 && finalizations == 1);
}
