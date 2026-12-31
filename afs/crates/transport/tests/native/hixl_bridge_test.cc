// Exercises the actual C ABI bridge against a fake external CANN boundary.
// Official SDK headers remain the ABI contract; no device is initialized.
#include "../../native/hixl.h"
#include "../../native/hixl_capabilities.h"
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
#include <sys/mman.h>
#include <sys/resource.h>
#include <thread>
#include <vector>

static_assert(sizeof(afs_hixl_capabilities_t) == 780 && offsetof(afs_hixl_capabilities_t, reserved) == 512,
              "ABI 1 retains the capability snapshot size and failure step offset");
static_assert(sizeof(afs_hixl_batch_window_t) == 3 * sizeof(uint64_t),
              "batch ABI carries only slot, remote address and length");

namespace {
afs_hixl_capabilities_t injected{};
size_t allocations = 0;
bool check_reply_pages = false;
size_t reply_length = 4096;
constexpr size_t kReplyAlignment = 2U * 1024U * 1024U;
bool fail_second_page = false;
void *reply_pages[2] = {};
size_t page_attempts = 0;
size_t page_frees = 0;
bool device_roce = false;
bool ub_ctp_mode = false;
bool grouped_ub = false;
std::vector<hixl::MemDesc> ub_ranges;
uint32_t ub_priority = 0;
bool ub_null_handle = false;
bool ub_disconnect_error = false;
bool ub_disconnect_throw = false;
std::set<std::string> ub_live_peers;
bool ub_deregister_error = false;
bool matched_lcr_libraries = false;
bool expect_local_comm_res = false;
size_t ub_disconnects = 0;
size_t ub_deregistrations = 0;
bool write_mode = false;
std::set<uintptr_t> registered_addresses;
size_t registrations = 0;
bool retain_failed_start = false;
bool relay_mode = false;
std::set<uintptr_t> relay_pages;
std::map<hixl::TransferReq, const std::vector<hixl::TransferOpDesc> *> async_requests;
size_t async_submits = 0;
size_t async_polls = 0;
uintptr_t ready_address = 0;
std::string async_fault;
bool fabric_mode = false;
bool fail_host_initialize = false;
bool reject_device_roce = false;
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
constexpr size_t kGiB = 1024U * 1024U * 1024U;
std::map<uintptr_t, size_t> fabric_allocations;
std::map<uintptr_t, size_t> fabric_registrations;
std::vector<uintptr_t> fabric_bases;
uint32_t sync_status = 0;
size_t sync_calls = 0;
size_t finalizations = 0;
size_t feature_probes = 0;
size_t soc_calls = 0;
int32_t expected_soc_device = -1;
size_t engine_init_calls = 0;
size_t acl_init_calls = 0;
size_t count_calls = 0;
size_t bind_calls = 0;
int32_t last_bound = -1;
uint32_t visible_devices = 1;
unsigned acl_failure_step = 0;
constexpr aclError collision = static_cast<aclError>(hixl::UNSUPPORTED);
constexpr aclError domain_error = 12345;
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
    if (acl_failure_step == 1) { return collision; }
    return external_acl_init ? ACL_ERROR_REPEAT_INITIALIZE : ACL_SUCCESS;
}
extern "C" aclError aclFinalize() {
    ++acl_finalize_calls;
    if (fail_acl_finalize) { fail_acl_finalize = false; return 1; }
    return ACL_SUCCESS;
}
extern "C" aclError aclrtGetDeviceCount(uint32_t *count) {
    ++count_calls;
    assert(count_calls == acl_init_calls);
    if (acl_failure_step == 2) { return collision; }
    *count = visible_devices;
    return ACL_SUCCESS;
}
extern "C" aclError aclrtSetDevice(int32_t device) {
    if (acl_failure_step) { assert(count_calls && count_calls == acl_init_calls); }
    ++bind_calls;
    last_bound = device;
    return acl_failure_step == 4 ? collision : ACL_SUCCESS;
}
extern "C" aclError aclrtResetDevice(int32_t device_id) {
    assert(device_id >= 0 && device_id < 16);
    ++device_resets[device_id];
    return fail_device_reset ? 1 : ACL_SUCCESS;
}
extern "C" aclError aclrtCreateContext(aclrtContext *context, int32_t) {
    if (acl_failure_step == 5) { return collision; }
    *context = reinterpret_cast<void *>(1);
    return ACL_SUCCESS;
}
extern "C" aclError aclrtSetCurrentContext(aclrtContext) {
    return acl_failure_step == 6 ? collision : ACL_SUCCESS;
}
extern "C" aclError aclrtDestroyContext(aclrtContext) { return ACL_SUCCESS; }
extern "C" const char *aclrtGetSocName() {
    ++soc_calls;
    if (expected_soc_device >= 0) { assert(last_bound == expected_soc_device); }
    return soc_name;
}
extern "C" aclError aclrtGetDeviceInfo(uint32_t, aclrtDevAttr attr, int64_t *value) {
    assert(attr == ACL_DEV_ATTR_SUPER_POD_ID);
    if (fail_domain) { return domain_error; }
    *value = domain_id; return ACL_SUCCESS;
}
// Track ordinary pages separately from the fake ACL allocator, including rollback.
extern "C" int __real_posix_memalign(void **, size_t, size_t);
extern "C" void __real_free(void *);
extern "C" int __wrap_posix_memalign(void **address, size_t alignment, size_t length) {
    if (relay_mode) {
        assert(alignment == kReplyAlignment);
        if (++page_attempts == 2 && fail_second_page) { return ENOMEM; }
        const int status = __real_posix_memalign(address, alignment, length);
        assert(status == 0 && *address != nullptr);
        const auto base = reinterpret_cast<uintptr_t>(*address);
        assert(base % kReplyAlignment == 0 && relay_pages.insert(base).second);
        if (numa_pci_root != nullptr) { host_alloc_policies.push_back(current_policy); }
        ++allocations;
        return status;
    }
    if (!check_reply_pages) { return __real_posix_memalign(address, alignment, length); }
    assert(alignment == kReplyAlignment && length == reply_length && page_attempts < 2);
    const size_t index = page_attempts++;
    if (fail_second_page && index == 1) { return ENOMEM; }
    const int status = __real_posix_memalign(address, alignment, length);
    assert(status == 0);
    reply_pages[index] = *address;
    std::memset(*address, 0xa5, length);
    return status;
}
// Zero full anonymous slabs lazily so fault-injection cases do not dirty GiBs of RAM.
extern "C" void *__real_memset(void *, int, size_t);
extern "C" void *__wrap_memset(void *address, int value, size_t bytes) {
    if (bytes >= kGiB && fabric_mode && fabric_allocations.count(reinterpret_cast<uintptr_t>(address))) {
        assert(value == 0 && bytes == fabric_allocations.at(reinterpret_cast<uintptr_t>(address)));
        assert(madvise(address, bytes, MADV_DONTNEED) == 0);
        return address;
    }
    return __real_memset(address, value, bytes);
}
extern "C" void __wrap_free(void *address) {
    if (relay_mode && relay_pages.erase(reinterpret_cast<uintptr_t>(address))) {
        --allocations;
        ++page_frees;
    }
    if (check_reply_pages && address != nullptr) {
        for (auto &page : reply_pages) {
            if (page != address) { continue; }
            assert(registered_addresses.count(reinterpret_cast<uintptr_t>(address)) == 0);
            assert(!ub_ctp_mode || finalizations == 1);
            page = nullptr;
            ++page_frees;
        }
    }
    __real_free(address);
}

extern "C" aclError aclrtMallocHost(void **address, size_t length) {
    assert(!relay_mode);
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
extern "C" aclError aclrtFreeHost(void *address) {
    assert(!relay_mode);
    assert(address != reply_pages[0] && address != reply_pages[1]);
    std::free(address);
    --allocations;
    return ACL_SUCCESS;
}

bool afs_hixl_capabilities::verified_ub_libraries() noexcept {
    return matched_lcr_libraries;
}

void afs_hixl_capabilities::probe_versions(afs_hixl_capabilities_t &out) noexcept {
    out = injected;
    out.auto_connect = out.client_server_comm = AFS_HIXL_CAP_UNKNOWN;
}

void afs_hixl_capabilities::probe_features(afs_hixl_capabilities_t &out) noexcept {
    ++feature_probes;
    out.auto_connect = injected.auto_connect;
    out.client_server_comm = injected.client_server_comm;
}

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
    assert(bytes == kGiB);
    *address = mmap(nullptr, bytes, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    assert(*address != MAP_FAILED);
    auto *data = static_cast<unsigned char *>(*address);
    data[0] = data[bytes - 1] = 0xa5;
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
    assert(munmap(address, fabric_allocations.at(base)) == 0);
    fabric_allocations.erase(base);
    return hixl::SUCCESS;
}
}

namespace hixl {
class Hixl::HixlImpl {};
Hixl::Hixl() = default;
Hixl::~Hixl() = default;
Status Hixl::Initialize(const AscendString &, const std::map<AscendString, AscendString> &options) {
    ++engine_init_calls;
    const auto lcr = options.find(AscendString("LocalCommRes"));
    assert((lcr != options.end()) == expect_local_comm_res);
    if (expect_local_comm_res) {
        assert(ub_ctp_mode && std::string(lcr->second.GetString()) == R"({"version":"1.3"})");
    }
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
    if (ub_ctp_mode) {
        const std::string expected = ub_priority == 0 ? R"({"comm_resource_config.protocol_desc":["ub_ctp:device"]})" :
            ub_priority == 1 ? R"({"comm_resource_config.protocol_desc":["ub_ctp:device"],"comm_resource_config.link_priority":"PEER2NET"})" :
                               R"({"comm_resource_config.protocol_desc":["ub_ctp:device"],"comm_resource_config.link_priority":"PEER2PEER"})";
        assert(options.size() == (expect_local_comm_res ? 4U : 3U));
        assert(global != options.end() && global->second.GetString() == expected);
        return fail_host_initialize ? FAILED : SUCCESS;
    }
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
        if (reject_device_roce) { return UNSUPPORTED; }
    }
    return fail_host_initialize ? FAILED : SUCCESS;
}
void Hixl::Finalize() {
    if (ub_ctp_mode && ub_disconnects > 0) {
        assert(ub_live_peers.empty() && registered_addresses.empty());
        assert(allocations == (grouped_ub ? 4U : 2U) && "UB Host storage must survive server channel teardown");
    }
    assert(fabric_allocations.empty() && fabric_registrations.empty());
    ++finalizations;
}
Status Hixl::RegisterMem(const MemDesc &desc, MemType type, MemHandle &handle) {
    assert(current_policy == initial_policy && "HIXL RegisterMem must not inherit the slot allocation policy");
    ++registrations;
    if (grouped_ub) { ub_ranges.push_back(desc); }
    assert(!relay_mode);
    if (check_reply_pages && registrations <= 2) {
        assert(desc.addr == reinterpret_cast<uintptr_t>(reply_pages[registrations - 1]));
        assert(desc.addr % kReplyAlignment == 0 && desc.len == reply_length);
        const auto *bytes = reinterpret_cast<const unsigned char *>(desc.addr);
        for (size_t i = 0; i < desc.len; ++i) { assert(bytes[i] == 0); }
    }
    if (retain_failed_start && registrations == 2) { return UNSUPPORTED; }
    if (ub_null_handle && registrations == 2) { handle = nullptr; return SUCCESS; }
    assert(type == MEM_HOST); assert(desc.addr != 0);
    if (fabric_mode) {
        assert(!fabric_connected);
        assert_fabric_slab_affinity();
        assert(fabric_allocations.at(desc.addr) == desc.len);
        const auto *bytes = reinterpret_cast<const unsigned char *>(desc.addr);
        assert(bytes[0] == 0 && bytes[desc.len - 1] == 0);
        if (fabric_fail_register && registrations == 2) { return UNSUPPORTED; }
        assert(fabric_registrations.emplace(desc.addr, desc.len).second);
        if (fabric_throw_register && registrations == 2) { throw std::runtime_error("uncertain Fabric registration"); }
        if (fabric_register_timeout && registrations == 2) { return TIMEOUT; }
    }
    registered_addresses.insert(desc.addr);
    handle = reinterpret_cast<void *>(desc.addr); return SUCCESS;
}
Status Hixl::DeregisterMem(MemHandle handle) {
    if (check_reply_pages && !ub_ctp_mode) {
        assert(registered_addresses.erase(reinterpret_cast<uintptr_t>(handle)) == 1);
    }
    if (ub_ctp_mode) {
        assert(ub_live_peers.empty());
        ++ub_deregistrations;
        if (ub_deregister_error) { return FAILED; }
        assert(registered_addresses.erase(reinterpret_cast<uintptr_t>(handle)) == 1);
    }
    if (fabric_mode) {
        assert(!fabric_connected);
        ++fabric_deregister_attempts;
        if (fabric_fail_deregister || fabric_deregister_attempts == fabric_deregister_fail_at) { return FAILED; }
        assert(fabric_registrations.erase(reinterpret_cast<uintptr_t>(handle)) == 1);
        if (fabric_deregister_timeout) { return TIMEOUT; }
    }
    return retain_failed_start ? FAILED : SUCCESS;
}
Status Hixl::Connect(const AscendString &peer, int32_t) {
    if (ub_ctp_mode && !fail_host_connect) { assert(ub_live_peers.insert(peer.GetString()).second); }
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
Status Hixl::Disconnect(const AscendString &peer, int32_t timeout) {
    if (ub_ctp_mode) {
        ++ub_disconnects;
        assert(timeout == 123 || timeout == 1000);
        if (ub_disconnect_throw) { throw std::runtime_error("uncertain UB disconnect"); }
        if (ub_disconnect_error) { return TIMEOUT; }
        if (!ub_live_peers.erase(peer.GetString())) { return NOT_CONNECTED; }
    }
    if (fabric_mode) {
        ++fabric_disconnect_calls;
        if (fabric_disconnect_timeout) { return TIMEOUT; }
        if (fabric_live_peers.erase(peer.GetString()) == 0) { return NOT_CONNECTED; }
        fabric_connected = !fabric_live_peers.empty();
    }
    return SUCCESS;
}
Status Hixl::TransferAsync(const AscendString &, TransferOp operation, const std::vector<TransferOpDesc> &ops,
                           const TransferArgs &, TransferReq &req) {
    assert(operation == READ && !relay_mode && !ops.empty());
    if (!fabric_mode) {
        assert(device_roce || ub_ctp_mode);
        for (const auto &op : ops) { assert(registered_addresses.count(op.local_addr) == 1); }
    }
    ++async_submits;
    // Retain the vector itself, not a copy: the bridge must own it until completion.
    req = const_cast<void *>(static_cast<const void *>(&ops));
    assert(async_requests.emplace(req, &ops).second);
    if (async_fault == "submit-exception") { throw std::runtime_error("uncertain async submit"); }
    if (async_fault == "submit-error") { return FAILED; }
    if (async_fault == "submit-timeout") { std::this_thread::sleep_for(std::chrono::milliseconds(150)); }
    return SUCCESS;
}
Status Hixl::GetTransferStatus(const TransferReq &req, TransferStatus &status) {
    ++async_polls;
    const auto *ops = async_requests.at(req);
    if (async_fault == "poll-exception") { throw std::runtime_error("uncertain async poll"); }
    if (async_fault == "poll-error") { return NOT_CONNECTED; }
    if (async_fault == "transfer-failed") { status = TransferStatus::FAILED; return SUCCESS; }
    if (async_fault == "sdk-timeout") { status = TransferStatus::TIMEOUT; return SUCCESS; }
    if (async_fault == "waiting-timeout") { std::this_thread::sleep_for(std::chrono::milliseconds(150)); }
    if (ops->front().local_addr != ready_address) {
        status = TransferStatus::WAITING;
        return SUCCESS;
    }
    for (const auto &op : *ops) {
        std::memcpy(reinterpret_cast<void *>(op.local_addr), reinterpret_cast<const void *>(op.remote_addr), op.len);
    }
    assert(async_requests.erase(req) == 1);
    status = TransferStatus::COMPLETED;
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
        if (grouped_ub) {
            const auto inside = [&](const MemDesc &range, uintptr_t address) {
                return address >= range.addr && address - range.addr <= range.len &&
                       op.len <= range.len - (address - range.addr);
            };
            assert(inside(ub_ranges.at(0), op.local_addr) || inside(ub_ranges.at(1), op.local_addr));
            assert(inside(ub_ranges.at(2), op.remote_addr) || inside(ub_ranges.at(3), op.remote_addr));
            continue;
        }
        if (relay_mode) {
            assert(registrations == 0 && relay_pages.count(op.local_addr) == 1);
            if (write_mode) { assert(relay_pages.count(op.remote_addr) == 1); }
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
    assert(submit(early, 2, 0, first) == hixl::PARAM_INVALID && first == 0 && started == 0);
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
        assert(afs_hixl_release_receives(runtime, ids, 1, error, sizeof(error)) != hixl::SUCCESS);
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
    assert(poll(0, 2) == hixl::PARAM_INVALID && complete == 0 && sdk_ns == 0 && async_polls == 0);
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
    const uint64_t mixed[]{1, 0};
    assert(afs_hixl_release_receives(runtime, mixed, 2, error, sizeof(error)) != hixl::SUCCESS);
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
    // Completion is proof of drain even if submission itself consumed the budget.
    async_fault = "submit-timeout";
    ready_address = fabric_bases.at(0) + 4;
    assert(submit(&late, 1, 100, second) == hixl::SUCCESS && started == 1);
    assert(poll(second, 1) == hixl::SUCCESS && complete == 1 && addresses[0] == ready_address);
    assert(afs_hixl_release_receives(runtime, ids + 1, 1, error, sizeof(error)) == hixl::SUCCESS);
    assert(async_requests.empty());
    assert(afs_hixl_shutdown(runtime, error, sizeof(error)) == hixl::SUCCESS);
    afs_hixl_destroy(runtime);
    assert(fabric_allocations.empty() && fabric_registrations.empty() && finalizations == 1);
}

static void test_host_async_read(void *runtime, const char *peer, bool timeout) {
    char error[256]{};
    static const uint8_t remote[]{1, 2, 3, 4};
    const afs_hixl_batch_window_t window{0, reinterpret_cast<uintptr_t>(remote), sizeof(remote)};
    uint64_t id = 999, address = 999, sdk_ns = 999;
    uint32_t started = 99, complete = 99;
    const auto submit = afs_hixl_submit_read(runtime, peer, &window, 1, timeout ? 100 : 5000,
                                             &id, &started, error, sizeof(error));
    const auto poll = [&] {
        return afs_hixl_poll_read(runtime, id, &address, 1, &complete, &sdk_ns, error, sizeof(error));
    };
    if (relay_mode) {
        assert(submit == hixl::UNSUPPORTED && id == 0 && started == 0);
        assert(poll() == hixl::UNSUPPORTED && complete == 0 && sdk_ns == 0 && address == 999);
        assert(async_submits == 0 && async_polls == 0);
        return;
    }
    assert(submit == hixl::SUCCESS && id != 0 && started == 1 && async_requests.size() == 1);
    if (ub_ctp_mode) {
        assert(afs_hixl_disconnect(runtime, peer, 123, error, sizeof(error)) == hixl::RESOURCE_EXHAUSTED);
        assert(ub_disconnects == 0 && ub_live_peers.count(peer) == 1);
    }
    assert(afs_hixl_release_receives(runtime, &window.slot_id, 1, error, sizeof(error)) != hixl::SUCCESS);
    assert(afs_hixl_shutdown(runtime, error, sizeof(error)) == hixl::FAILED);
    if (timeout) {
        async_fault = "waiting-timeout";
        assert(poll() == hixl::TIMEOUT && complete == 0 && sdk_ns == 0 && address == 999);
        assert(poll() != hixl::SUCCESS && async_polls == 1);
        assert(afs_hixl_shutdown(runtime, error, sizeof(error)) == AFS_HIXL_QUARANTINED);
        afs_hixl_destroy(runtime);
        assert(async_requests.size() == 1 && allocations == 2 && finalizations == 0 && ub_disconnects == 0);
        return;
    }
    assert(poll() == hixl::SUCCESS && complete == 0 && sdk_ns == 0 && address == 999);
    ready_address = async_requests.begin()->second->front().local_addr;
    assert(poll() == hixl::SUCCESS && complete == 1 && sdk_ns > 0 && address == ready_address);
    assert(std::memcmp(reinterpret_cast<const void *>(address), remote, sizeof(remote)) == 0);
    assert(afs_hixl_release_receives(runtime, &window.slot_id, 1, error, sizeof(error)) == hixl::SUCCESS);
    assert(async_requests.empty());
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
    afs_hixl_capabilities_t caps{};
    std::strcpy(injected.linux_kernel, "5.10.0-182.aarch64");
    std::strcpy(injected.hdk, "25.5.1");
    std::strcpy(injected.cann_runtime, "9.2.0");
    std::strcpy(injected.hixl, "9.2.0");
    injected.auto_connect = AFS_HIXL_CAP_SUPPORTED;
    injected.client_server_comm = AFS_HIXL_CAP_SUPPORTED;
    const bool lcr_case = scenario.find("-lcr") != std::string::npos;
    if (lcr_case) {
        std::strcpy(injected.hdk, "25.1.rc3.2");
        std::strcpy(injected.cann_runtime, "9.3.0");
        injected.hixl[0] = '\0'; // Package diagnostics are optional; DSO identity is not.
        matched_lcr_libraries = scenario != "auto-a5-lcr-unverified";
        if (scenario == "auto-a5-lcr-known-package") { std::strcpy(injected.hixl, "9.3.0.P257"); }
        if (scenario == "auto-a5-lcr-other-driver") { std::strcpy(injected.hdk, "25.5.0"); }
        if (scenario == "auto-a5-lcr-other-runtime") { std::strcpy(injected.cann_runtime, "9.3.1"); }
        if (scenario == "auto-a5-lcr-no-cs") { injected.client_server_comm = AFS_HIXL_CAP_REPORTED_ZERO; }
        if (scenario == "auto-a5-lcr-unknown-cs") { injected.client_server_comm = AFS_HIXL_CAP_UNKNOWN; }
        if (scenario == "auto-a5-lcr-conflict") { std::strcpy(injected.hixl, "9.2.0"); }
        if (scenario == "auto-a5-lcr-unknown-driver") { injected.hdk[0] = '\0'; }
        if (scenario == "auto-a5-lcr-unknown-runtime") { injected.cann_runtime[0] = '\0'; }
        expect_local_comm_res = scenario == "auto-a5-lcr" || scenario == "auto-a5-lcr-initialize" ||
                                scenario == "auto-a5-lcr-known-package" || scenario == "ub-lcr" ||
                                scenario == "ub-lcr-p2p" || scenario == "ub-lcr-net";
    }
    if (scenario.rfind("auto-", 0) == 0) {
        assert(afs_hixl_module_abi_version() == 1);
        visible_devices = 4;
        expected_soc_device = 3;
        uint32_t selected = 99;
        actual_domain = 99;
        const auto start = [&](uint32_t reply, uint32_t *out) {
            return afs_hixl_start_auto_direct_v1(3, "127.0.0.1:7920", 27666, reply_length, 2, 1,
                                                 reply, out, &caps, &actual_domain, &runtime, error, sizeof(error));
        };
        if (scenario == "auto-invalid") {
            assert(start(2, &selected) == hixl::PARAM_INVALID && !selected);
            assert(start(0, nullptr) == hixl::PARAM_INVALID);
            assert(!acl_init_calls && !runtime && !actual_domain);
            return 0;
        }
        if (scenario == "auto-unknown") {
            for (const char *bad : {"", "Unknown", "Ascend910", "Ascend910BB", "Ascend910_93910", "Ascend9500",
                                    static_cast<const char *>(nullptr)}) {
                soc_name = bad;
                selected = 99;
                const bool missing = !bad || !*bad;
                assert(start(0, &selected) == (missing ? hixl::FAILED : hixl::UNSUPPORTED));
                assert(caps.reserved[0] == (missing ? AFS_HIXL_STEP_UNKNOWN : AFS_HIXL_STEP_UNSUPPORTED_SOC));
                assert(!selected && !runtime && !actual_domain && !engine_init_calls && !registrations);
                assert(acl_finalize_calls == acl_init_calls && device_resets[3] == acl_init_calls);
            }
            return 0;
        }
        ub_ctp_mode = scenario.rfind("auto-a5", 0) == 0;
        soc_name = ub_ctp_mode ? "Ascend950DT_9574" :
                   scenario.rfind("auto-a2", 0) == 0 ? "Ascend910B2" : "Ascend910_9382";
        if (lcr_case && ub_ctp_mode && scenario != "auto-a5-lcr-other-soc") { soc_name = "Ascend950DT_9582"; }
        expected_listen_port = ub_ctp_mode ? 0 : 27666;
        check_reply_pages = scenario.find("-reply") != std::string::npos;
        fail_host_initialize = scenario.find("-initialize") != std::string::npos;
        fail_domain = scenario == "auto-a5-domain";
        if (scenario == "auto-a5-conflict") { assert(setenv("HCCL_INTRA_ROCE_ENABLE", "1", 1) == 0); }
        if (scenario == "auto-a5-reply-rollback") { fail_host_alloc_at = 1; }
        ub_null_handle = scenario == "auto-a5-register";
        const auto status = start(check_reply_pages, &selected);
        assert(acl_init_calls == 1 && count_calls == 1 && bind_calls == 1 && soc_calls == 1);
        assert(std::strcmp(caps.soc, soc_name) == 0 && !caps.allocator && !fabric_opens);
        if (status != hixl::SUCCESS) { assert(!selected && !actual_domain); }
        if (scenario == "auto-a5-conflict" || fail_domain) {
            assert(status == (fail_domain ? static_cast<uint32_t>(domain_error) : static_cast<uint32_t>(hixl::PARAM_INVALID)));
            assert(caps.reserved[0] == (fail_domain ? AFS_HIXL_STEP_DOMAIN_LOOKUP : AFS_HIXL_STEP_UNKNOWN));
            assert(!engine_init_calls && !runtime && acl_finalize_calls == 1 && device_resets[3] == 1);
            return 0;
        }
        assert(engine_init_calls == 1);
        if (fail_host_initialize || ub_null_handle) {
            assert(status == hixl::FAILED && registrations == (ub_null_handle ? 2U : 0U));
            assert(caps.reserved[0] == (ub_null_handle ? AFS_HIXL_STEP_ALLOCATION_REGISTRATION :
                                                        AFS_HIXL_STEP_ENGINE_INITIALIZE));
            if (ub_ctp_mode) {
                assert(runtime && afs_hixl_shutdown(runtime, error, sizeof(error)) == AFS_HIXL_QUARANTINED);
                assert(!finalizations && !acl_finalize_calls && !ub_deregistrations);
            } else {
                assert(!runtime && acl_finalize_calls == 1);
            }
            return 0;
        }
        if (fail_host_alloc_at) {
            assert(status != hixl::SUCCESS && !runtime && caps.reserved[0] == AFS_HIXL_STEP_ALLOCATION_REGISTRATION);
            assert(ub_deregistrations == 2 && page_frees == 2 && registered_addresses.empty());
        } else {
            assert(status == hixl::SUCCESS && runtime && !caps.reserved[0]);
            assert(selected == (ub_ctp_mode ? 4U : 1U) && actual_domain == (ub_ctp_mode ? 7U : 0U));
            assert(registrations == 3 && allocations == (check_reply_pages ? 1U : 3U));
            assert(page_attempts == (check_reply_pages ? 2U : 0U));
            assert(afs_hixl_shutdown(runtime, error, sizeof(error)) == hixl::SUCCESS);
            afs_hixl_destroy(runtime);
        }
        assert(!allocations && page_frees == page_attempts && finalizations == 1 && acl_finalize_calls == 1);
        return 0;
    }
    if (scenario.rfind("startup-acl-", 0) == 0) {
        const bool retained = scenario == "startup-acl-zero-cleanup";
        const unsigned step = retained ? 3 : std::stoul(scenario.substr(std::strlen("startup-acl-")));
        acl_failure_step = step;
        if (step == 3) { visible_devices = 0; }
        fail_acl_finalize = retained;
        caps.reserved[0] = 255;
        caps.soc[0] = 'X';
        const auto status = afs_hixl_start_v1(6, "127.0.0.1:7920", 0, 4, 1, 1, AFS_HIXL_TRANSPORT_ROCE,
            0, 0, nullptr, 0, &caps, &actual_domain, &runtime, error, sizeof(error));
        // Identical status bits from ACL, synthetic zero visibility and HIXL Initialize
        // must never be classified by the numeric status alone.
        assert(status == hixl::UNSUPPORTED && caps.reserved[0] == step && !caps.soc[0]);
        assert(count_calls == (step > 1 ? 1U : 0U) && bind_calls == (step >= 4 ? 1U : 0U));
        assert(last_bound == (step >= 4 ? 6 : -1) && device_resets[6] == (step >= 5 ? 1U : 0U));
        assert(!engine_init_calls && !registrations && !allocations);
        assert((runtime != nullptr) == retained && acl_finalize_calls == (step > 1 ? 1U : 0U));
        if (retained) {
            assert(afs_hixl_shutdown(runtime, error, sizeof(error)) == hixl::FAILED);
            assert(acl_finalize_calls == 1);
        }
        return 0;
    }
    if (scenario == "sdk-missing-init-unsupported" || scenario == "sdk-missing-init-failed" ||
        scenario == "sdk-missing-with-old-runtime") {
        const bool old_runtime = scenario == "sdk-missing-with-old-runtime";
        std::strcpy(injected.cann_runtime, old_runtime ? "9.1.0" : "");
        injected.hixl[0] = '\0';
        reject_device_roce = scenario == "sdk-missing-init-unsupported";
        fail_host_initialize = scenario == "sdk-missing-init-failed";
        const auto result = afs_hixl_start_v1(3, "127.0.0.1:7920", 0, 4, 1, 1, AFS_HIXL_TRANSPORT_ROCE,
            0, 0, nullptr, 0, &caps, &actual_domain, &runtime, error, sizeof(error));
        assert(caps.reserved[0] == (old_runtime ? 7 : 10));
        assert(result == (fail_host_initialize ? hixl::FAILED : hixl::UNSUPPORTED));
        assert(std::strstr(error, old_runtime ? "CANN Runtime" : "roce:device Initialize failed"));
        assert(engine_init_calls == (old_runtime ? 0U : 1U) && registrations == 0);
        assert(runtime == nullptr && device_resets[3] == 1 && acl_finalize_calls == 1);
        return 0;
    }
    if (scenario == "reply-sdk-floor") {
        std::strcpy(injected.hixl, "9.1.0");
        const auto status = afs_hixl_start_reply_receives_v1(0, "127.0.0.1:7920", 0, 4, 1, 1,
            AFS_HIXL_TRANSPORT_ROCE, 0, 0, nullptr, 0, &caps, &actual_domain, &runtime, error, sizeof(error));
        assert(status == hixl::UNSUPPORTED && !runtime && !engine_init_calls && !page_attempts);
        assert(std::strcmp(caps.hixl, "9.1.0") == 0 && std::strstr(error, "HIXL"));
        assert(acl_init_calls == 1 && acl_finalize_calls == 1);
        return 0;
    }
    if (scenario == "sdk-floor" || scenario == "sdk-floor-cleanup-failure") {
        // The common floor applies even when a valid device or a relay would
        // otherwise work. Neither package may mask an old version of the other.
        auto start = [&](uint32_t transport, bool relay, const char *runtime_version, const char *hixl_version) {
            std::strcpy(injected.cann_runtime, runtime_version);
            std::strcpy(injected.hixl, hixl_version);
            const bool roce_pool = transport == AFS_HIXL_TRANSPORT_ROCE && relay;
            assert(setenv("HCCL_INTRA_ROCE_ENABLE", roce_pool ? "1" : "0", 1) == 0);
            assert(setenv("HCCL_INTRA_PCIE_ENABLE", "0", 1) == 0);
            assert(setenv("HCCL_INTER_HCCS_DISABLE", roce_pool ? "TRUE" : "FALSE", 1) == 0);
            soc_name = transport == AFS_HIXL_TRANSPORT_UB_CTP ? "Ascend950PR" : "Ascend910_9391";
            return afs_hixl_start_v1(0, "127.0.0.1:7920", 0, 4, 1, 1, transport,
                relay ? 4 : 0, relay ? 8 : 0, nullptr, 0, &caps, &actual_domain, &runtime, error, sizeof(error));
        };
        if (scenario == "sdk-floor-cleanup-failure") {
            fail_device_reset = true;
            assert(start(AFS_HIXL_TRANSPORT_ROCE, false, "9.1.0", "9.2.0") == hixl::UNSUPPORTED);
            assert(caps.reserved[0] == 7);
            assert(runtime != nullptr && engine_init_calls == 0 && registrations == 0);
            // Ordinary RoCE uses FAILED for retained generations, not the
            // FabricMem / UB CTP quarantine sentinel. Never retry the reset.
            assert(afs_hixl_shutdown(runtime, error, sizeof(error)) == hixl::FAILED);
            assert(device_resets[0] == 1 && acl_finalize_calls == 0);
            return 0;
        }
        for (const auto mode : {AFS_HIXL_TRANSPORT_ROCE, AFS_HIXL_TRANSPORT_HCCS,
                                AFS_HIXL_TRANSPORT_HCCS_FABRIC, AFS_HIXL_TRANSPORT_UB_CTP}) {
            for (bool relay : {false, true}) {
                if (mode != AFS_HIXL_TRANSPORT_ROCE && relay != (mode == AFS_HIXL_TRANSPORT_HCCS)) { continue; }
                assert(start(mode, relay, "9.1.99", "9.3.0.P257") == hixl::UNSUPPORTED);
                assert(std::strstr(error, "CANN Runtime") && std::strstr(error, "9.1.99") && std::strstr(error, "9.2.0"));
                assert(runtime == nullptr && acl_finalize_calls == acl_init_calls);
                assert(start(mode, relay, "", "8.5.0") == hixl::UNSUPPORTED);
                assert(std::strstr(error, "HIXL") && std::strstr(error, "8.5.0") && std::strstr(error, "9.2.0"));
                assert(runtime == nullptr && acl_finalize_calls == acl_init_calls);
            }
        }
        assert(start(AFS_HIXL_TRANSPORT_ROCE, false, "9.1", "unknown") == hixl::UNSUPPORTED);
        assert(start(AFS_HIXL_TRANSPORT_ROCE, false, "10.0.0", "9.1.0.P257") == hixl::UNSUPPORTED);
        for (const auto version : {"9.2.0-alpha.1", "9.2.0-beta.2", "9.2.0-rc.1"}) {
            assert(start(AFS_HIXL_TRANSPORT_ROCE, false, version, "9.2.0") == hixl::UNSUPPORTED);
            assert(!runtime && std::strstr(error, "CANN Runtime") && std::strstr(error, version));
            assert(start(AFS_HIXL_TRANSPORT_ROCE, false, "9.2.0", version) == hixl::UNSUPPORTED);
            assert(!runtime && std::strstr(error, "HIXL") && std::strstr(error, version));
        }
        assert(acl_init_calls == 18 && acl_finalize_calls == 18 && device_resets[0] == 18);
        assert(feature_probes == 0 && engine_init_calls == 0 && fabric_opens == 0 && registrations == 0 && allocations == 0);
        for (const auto version : {"9.2.0", "9.2.1", "9.2.0.P257", "9.2.0+build.1", "9.2.1-rc.1",
                                   "9.3.0-beta.1", "9.10.0", "10.0.0", "custom", "9.x", ""}) {
            assert(start(AFS_HIXL_TRANSPORT_ROCE, false, version, version) == hixl::SUCCESS);
            assert(runtime && std::strcmp(caps.hixl, version) == 0);
            assert(afs_hixl_shutdown(runtime, error, sizeof(error)) == hixl::SUCCESS);
            afs_hixl_destroy(runtime);
        }
        assert(feature_probes == 11 && engine_init_calls == 11 && finalizations == 11 && allocations == 0);
        return 0;
    }
    // Older kernel/driver labels do not independently override a working SDK.
    if (scenario == "fabric-backport" || scenario == "fabric-vmm-backport" ||
        scenario == "roce-default-slot-count" || scenario == "roce-initialize-failure") {
        std::strcpy(injected.linux_kernel, "4.19.0-2");
        std::strcpy(injected.hdk, "25.3.0");
    }
    if (scenario == "fabric-unknown-versions" || scenario == "roce-unknown-cs") { injected = {}; }
    if (scenario == "hccs-completed" || scenario == "roce-pool-completed" ||
        scenario == "fabric-backport" || scenario == "roce-cs-zero" ||
        scenario == "roce-cs-zero-init-unsupported" || scenario == "roce-initialize-failure") {
        injected.client_server_comm = AFS_HIXL_CAP_REPORTED_ZERO;
    }
    if (scenario == "fabric-vmm-backport") { std::strcpy(injected.hdk, "25.5.1"); }

    if (scenario.rfind("ub-group-", 0) == 0) {
        ub_ctp_mode = grouped_ub = true;
        soc_name = "Ascend950DT_9574";
        constexpr size_t bytes = 4U * 1024U * 1024U;
        const bool shared = scenario == "ub-group-shared";
        if (scenario == "ub-group-rollback") { fail_host_alloc_at = 3; }
        const auto entry = shared ? afs_hixl_start_reply_receives_v1 : afs_hixl_start_v1;
        const auto status = entry(0, "127.0.0.1:7920", 0, bytes, 9, 10, AFS_HIXL_TRANSPORT_UB_CTP,
                                  0, 0, nullptr, AFS_HIXL_LINK_DEFAULT, &caps, &actual_domain, &runtime, error, sizeof(error));
        if (fail_host_alloc_at) {
            assert(status != 0 && runtime == nullptr && registrations == 2 && ub_deregistrations == 2);
            assert(!allocations && registered_addresses.empty() && finalizations == 1);
            return 0;
        }
        assert(status == 0 && registrations == 4 && allocations == (shared ? 2U : 4U));
        assert(ub_ranges[0].len == 8 * bytes && ub_ranges[1].len == bytes);
        assert(ub_ranges[2].len == 8 * bytes && ub_ranges[3].len == 2 * bytes);
        if (shared) {
            assert(ub_ranges[0].addr % kReplyAlignment == 0 && ub_ranges[1].addr % kReplyAlignment == 0);
        }
        afs_hixl_window_t first{}, last{}, tail{};
        assert(afs_hixl_reserve_export(runtime, 0, 1, bytes, &first, error, sizeof(error)) == 0);
        assert(afs_hixl_reserve_export(runtime, 7, 1, bytes, &last, error, sizeof(error)) == 0);
        assert(afs_hixl_reserve_export(runtime, 9, 1, bytes, &tail, error, sizeof(error)) == 0);
        assert(first.address == ub_ranges[2].addr && last.address == first.address + 7 * bytes);
        assert(tail.address == ub_ranges[3].addr + bytes);
        assert(*reinterpret_cast<uint8_t *>(tail.address + bytes - 1) == 0);
        if (!shared) {
            constexpr char peer[] = "127.0.0.1:7921";
            assert(afs_hixl_connect(runtime, peer, 1000, error, sizeof(error)) == 0);
            uint8_t payload[] = {3, 9};
            afs_hixl_batch_window_t windows[] = {{7, last.address, 1}, {8, tail.address, 1}};
            uint32_t dispatched = 0;
            batch_mode = write_mode = true;
            assert(afs_hixl_write_batch(runtime, peer, windows, 2, payload, 2, 123, &dispatched, error, sizeof(error)) == 0);
            assert(*reinterpret_cast<uint8_t *>(last.address) == 3 && *reinterpret_cast<uint8_t *>(tail.address) == 9);
            assert(*reinterpret_cast<uint8_t *>(first.address) == 0);
        }
        for (auto slot : {0U, 7U, 9U}) {
            assert(afs_hixl_release_export(runtime, slot, 1, error, sizeof(error)) == 0);
        }
        assert(afs_hixl_shutdown(runtime, error, sizeof(error)) == 0);
        afs_hixl_destroy(runtime);
        assert(!allocations && registered_addresses.empty() && ub_deregistrations == 4 && finalizations == 1);
        return 0;
    }
    if (scenario.rfind("reply-", 0) == 0) {
        assert(afs_hixl_module_abi_version() == 1);
        check_reply_pages = scenario != "reply-legacy";
        if (scenario == "reply-ub-2m") { reply_length = 2U * 1024U * 1024U; }
        if (scenario == "reply-ub-4m" || scenario == "reply-roce-4m") {
            reply_length = 4U * 1024U * 1024U;
        }
        const auto entry = check_reply_pages ? afs_hixl_start_reply_receives_v1 : afs_hixl_start_v1;
        const auto start = [&](uint32_t transport, size_t pool) {
            return entry(0, "127.0.0.1:7920", 0, reply_length, 2, 1, transport, pool, pool, nullptr,
                         AFS_HIXL_LINK_DEFAULT, &caps, &actual_domain, &runtime, error, sizeof(error));
        };
        if (scenario == "reply-invalid") {
            assert(start(AFS_HIXL_TRANSPORT_HCCS_FABRIC, 0) == hixl::PARAM_INVALID);
            assert(start(AFS_HIXL_TRANSPORT_HCCS, 0) == hixl::PARAM_INVALID);
            assert(start(AFS_HIXL_TRANSPORT_UB_CTP, 1) == hixl::PARAM_INVALID);
            assert(setenv("HCCL_INTRA_ROCE_ENABLE", "1", 1) == 0);
            assert(setenv("HCCL_INTRA_PCIE_ENABLE", "0", 1) == 0);
            assert(setenv("HCCL_INTER_HCCS_DISABLE", "TRUE", 1) == 0);
            assert(start(AFS_HIXL_TRANSPORT_ROCE, 65) == hixl::PARAM_INVALID);
            assert(!runtime && !allocations && !page_attempts && !registrations && !fabric_opens);
            return 0;
        }
        ub_ctp_mode = scenario.rfind("reply-roce", 0) != 0;
        soc_name = "Ascend950DT_9574";
        fail_second_page = scenario == "reply-roce-alloc";
        if (scenario == "reply-export-alloc") { fail_host_alloc_at = 1; }
        ub_null_handle = scenario == "reply-register";
        ub_deregister_error = scenario == "reply-deregister";
        const auto status = start(ub_ctp_mode ? AFS_HIXL_TRANSPORT_UB_CTP : AFS_HIXL_TRANSPORT_ROCE, 0);
        if (fail_second_page || fail_host_alloc_at) {
            if (fail_second_page) { assert(status == hixl::RESOURCE_EXHAUSTED); }
            assert(status != hixl::SUCCESS && !runtime && !allocations && finalizations == 1);
            assert(page_attempts == 2 && page_frees == (fail_second_page ? 1U : 2U));
            assert(registered_addresses.empty());
            return 0;
        }
        assert(runtime != nullptr && page_attempts == (check_reply_pages ? 2U : 0U));
        if (ub_null_handle) {
            assert(status != hixl::SUCCESS && registrations == 2 && !allocations);
        } else {
            assert(status == hixl::SUCCESS && registrations == 3);
            assert(allocations == (check_reply_pages ? 1U : 3U));
        }
        if (ub_null_handle || ub_deregister_error) {
            assert(afs_hixl_shutdown(runtime, error, sizeof(error)) == AFS_HIXL_QUARANTINED);
            afs_hixl_destroy(runtime);
            assert(!page_frees && !finalizations && allocations == (ub_null_handle ? 0U : 1U));
            return 0;
        }
        assert(afs_hixl_shutdown(runtime, error, sizeof(error)) == hixl::SUCCESS);
        afs_hixl_destroy(runtime);
        assert(page_frees == page_attempts && !allocations && registered_addresses.empty() && finalizations == 1);
        return 0;
    }
    if (scenario.rfind("ub-", 0) == 0) {
        ub_ctp_mode = true;
        injected.client_server_comm = AFS_HIXL_CAP_REPORTED_ZERO;
        std::strcpy(injected.linux_kernel, "4.19.0");
        soc_name = scenario == "ub-net" ? "Ascend950PR" : "Ascend950DT_9574";
        if (lcr_case) {
            soc_name = "Ascend950DT_9582";
            injected.client_server_comm = AFS_HIXL_CAP_SUPPORTED;
        }
        auto start_ub = [&](uint32_t priority, uint32_t port, size_t pool) {
            ub_priority = priority;
            return afs_hixl_start_v1(0, "127.0.0.1:7920", port, 4096, 1, 1, AFS_HIXL_TRANSPORT_UB_CTP,
                pool, pool, nullptr, priority, &caps, &actual_domain, &runtime, error, sizeof(error));
        };
        if (scenario == "ub-invalid") {
            assert(start_ub(3, 0, 0) == hixl::PARAM_INVALID);
            assert(start_ub(0, 1, 0) == hixl::PARAM_INVALID);
            assert(start_ub(0, 0, 1) == hixl::PARAM_INVALID);
            assert(setenv("HCCL_INTRA_ROCE_ENABLE", "1", 1) == 0);
            assert(start_ub(0, 0, 0) == hixl::PARAM_INVALID);
            assert(unsetenv("HCCL_INTRA_ROCE_ENABLE") == 0);
            for (const char *bad : {"", "Ascend910_9391", "Unknown", "Ascend9500", static_cast<const char *>(nullptr)}) {
                soc_name = bad;
                const bool missing = bad == nullptr || *bad == '\0';
                assert(start_ub(0, 0, 0) == (missing ? hixl::FAILED : hixl::UNSUPPORTED));
                assert(caps.reserved[0] == (missing ? AFS_HIXL_STEP_UNKNOWN : AFS_HIXL_STEP_UNSUPPORTED_SOC));
                assert(runtime == nullptr && allocations == 0 && registrations == 0);
            }
            return 0;
        }
        if (scenario == "ub-unknown-domain" || scenario == "ub-negative-domain" || scenario == "ub-overflow-domain") {
            fail_domain = scenario == "ub-unknown-domain";
            if (scenario == "ub-negative-domain") { domain_id = -1; }
            if (scenario == "ub-overflow-domain") { domain_id = int64_t{1} << 32; }
            actual_domain = 42;
            assert(start_ub(0, 0, 0) == (fail_domain ? static_cast<uint32_t>(domain_error) : static_cast<uint32_t>(hixl::UNSUPPORTED)));
            assert(caps.reserved[0] == 9);
            assert(runtime == nullptr && actual_domain == 0 && allocations == 0 && registrations == 0);
            return 0;
        }
        if (scenario == "ub-initialize") {
            fail_host_initialize = true;
            assert(start_ub(0, 0, 0) == hixl::FAILED);
            assert(runtime != nullptr && registrations == 0 && allocations == 0);
            assert(afs_hixl_shutdown(runtime, error, sizeof(error)) == AFS_HIXL_QUARANTINED);
            return 0;
        }
        if (scenario == "ub-allocate") {
            fail_host_alloc_at = 2;
            assert(start_ub(0, 0, 0) != hixl::SUCCESS);
            assert(runtime == nullptr && allocations == 0 && registrations == 1);
            assert(ub_deregistrations == 1 && finalizations == 1);
            return 0;
        }
        ub_null_handle = scenario == "ub-null-handle";
        retain_failed_start = scenario == "ub-register";
        const auto priority = scenario == "ub-p2p" || scenario == "ub-lcr-p2p" ? 2 :
                              scenario == "ub-net" || scenario == "ub-lcr-net" ? 1 : 0;
        const auto status = start_ub(priority, 0, 0);
        assert(engine_init_calls == 1);
        assert(std::strcmp(caps.soc, soc_name) == 0 && caps.allocator == 0);
        assert(runtime != nullptr && registrations == 2 && allocations == 2);
        if (retain_failed_start || ub_null_handle) {
            assert(actual_domain == 0);
            assert(status == (ub_null_handle ? hixl::FAILED : hixl::UNSUPPORTED));
            assert(ub_deregistrations == 0 && finalizations == 0);
            assert(afs_hixl_shutdown(runtime, error, sizeof(error)) == AFS_HIXL_QUARANTINED);
            return 0;
        }
        assert(status == hixl::SUCCESS && actual_domain == 7);
        if (scenario == "ub-connect-timeout") {
            fail_host_connect = true;
            assert(afs_hixl_connect(runtime, "127.0.0.1:7921", 1000, error, sizeof(error)) == AFS_HIXL_QUARANTINED);
            assert(std::strstr(error, "ub_ctp:device") != nullptr);
            assert(std::strstr(error, "Connect outcome is uncertain") != nullptr);
            assert(afs_hixl_shutdown(runtime, error, sizeof(error)) == AFS_HIXL_QUARANTINED);
            return 0;
        }
        constexpr char peer[] = "127.0.0.1:7921";
        assert(afs_hixl_connect(runtime, peer, 1000, error, sizeof(error)) == hixl::SUCCESS);
        if (scenario == "ub-async-read-timeout") {
            test_host_async_read(runtime, peer, true);
            return 0;
        }
        if (scenario == "ub-roundtrip" || scenario == "ub-async-completed") {
            test_host_async_read(runtime, peer, false);
        }
        if (scenario == "ub-roundtrip" || scenario == "ub-read-timeout" || scenario == "ub-write-timeout") {
            constexpr uint8_t payload[]{0x01, 0x80, 0xff, 0x00, 0xa5};
            afs_hixl_window_t exported{};
            assert(afs_hixl_reserve_export(runtime, 0, 1, sizeof(payload), &exported, error, sizeof(error)) == 0);
            const afs_hixl_batch_window_t window{0, exported.address, sizeof(payload)};
            uint32_t dispatched = 0;
            uint64_t sdk_ns = 0, copy_ns = 0;
            uint8_t output[sizeof(payload)]{};
            auto transfer = [&]() {
                if (write_mode) {
                    return afs_hixl_write_batch(runtime, peer, &window, 1, payload, sizeof(payload), 123,
                                                &dispatched, error, sizeof(error));
                }
                return read_sync_into(runtime, peer, &window, 1, output, sizeof(output), 123,
                                      &dispatched, &sdk_ns, &copy_ns, error, sizeof(error));
            };
            write_mode = scenario != "ub-read-timeout";
            if (scenario != "ub-roundtrip") {
                sync_status = hixl::TIMEOUT;
                assert(transfer() == hixl::TIMEOUT && dispatched == 1 && sync_calls == 1);
                assert(transfer() != 0 && dispatched == 0 && sync_calls == 1);
                assert(afs_hixl_shutdown(runtime, error, sizeof(error)) == AFS_HIXL_QUARANTINED);
                assert(ub_disconnects == 0 && ub_deregistrations == 0 && allocations == 2);
                return 0;
            }
            assert(transfer() == 0 && dispatched == 1);
            assert(std::memcmp(reinterpret_cast<void *>(exported.address), payload, sizeof(payload)) == 0);
            write_mode = false;
            assert(transfer() == 0 && dispatched == 1 && sync_calls == 2);
            assert(std::memcmp(output, payload, sizeof(payload)) == 0);
            assert(afs_hixl_release_export(runtime, 0, 1, error, sizeof(error)) == 0);
        }
        if (scenario == "ub-roundtrip") {
            constexpr char other[] = "127.0.0.1:7922";
            assert(afs_hixl_connect(runtime, other, 1000, error, sizeof(error)) == 0);
            assert(afs_hixl_disconnect(runtime, peer, 123, error, sizeof(error)) == 0);
            assert(afs_hixl_disconnect(runtime, peer, 123, error, sizeof(error)) == 0);
            assert(ub_disconnects == 1 && ub_live_peers.count(other) == 1 && ub_deregistrations == 0);
            assert(afs_hixl_shutdown(runtime, error, sizeof(error)) == 0);
            assert(ub_disconnects == 2 && ub_deregistrations == 2 && allocations == 0 && finalizations == 1);
            afs_hixl_destroy(runtime);
            return 0;
        }
        ub_disconnect_error = scenario == "ub-disconnect";
        ub_disconnect_throw = scenario == "ub-disconnect-throw";
        if (scenario == "ub-disconnect-missing") { ub_live_peers.clear(); }
        if (ub_disconnect_error || ub_disconnect_throw || scenario == "ub-disconnect-missing") {
            assert(afs_hixl_disconnect(runtime, peer, 123, error, sizeof(error)) == AFS_HIXL_QUARANTINED);
            assert(afs_hixl_disconnect(runtime, peer, 123, error, sizeof(error)) == AFS_HIXL_QUARANTINED);
            assert(afs_hixl_connect(runtime, peer, 123, error, sizeof(error)) == AFS_HIXL_QUARANTINED);
            ub_disconnect_error = true;
        }
        ub_deregister_error = scenario == "ub-deregister";
        if (ub_disconnect_error || ub_deregister_error) {
            for (int attempt = 0; attempt < 2; ++attempt) {
                assert(afs_hixl_shutdown(runtime, error, sizeof(error)) == AFS_HIXL_QUARANTINED);
                assert(ub_disconnects == 1 && ub_deregistrations == (ub_disconnect_error ? 0U : 1U));
                assert(allocations == 2 && finalizations == 0);
            }
            return 0;
        }
        assert(afs_hixl_shutdown(runtime, error, sizeof(error)) == hixl::SUCCESS);
        assert(allocations == 0 && finalizations == 1 && ub_disconnects == 1 && ub_deregistrations == 2);
        afs_hixl_destroy(runtime);
        return 0;
    }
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
        assert(afs_hixl_module_abi_version() == 1);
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
        fabric_direct_vmm = direct_vmm || scenario == "fabric-vmm-backport";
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
        // uses only two registrations and does not expose the slab padding.
        const size_t slots = scenario == "fabric-capacity" ? 4096 : 3;
        const auto unset = AFS_HIXL_FABRIC_OPTION_UNSET;
        afs_hixl_fabric_options_t tuning{unset, unset, unset, unset, unset};
        const afs_hixl_fabric_options_t *fabric_options = nullptr;
        if (scenario == "fabric-sdk-tuning" || scenario == "fabric-backport") {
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
        const auto status = afs_hixl_start_v1(device_id, "127.0.0.1:7920", port, 4, slots, slots,
            AFS_HIXL_TRANSPORT_HCCS_FABRIC, pool, pool, fabric_options, 0, &caps, &actual_domain, &runtime, error, sizeof(error));
        if (scenario == "fabric-unknown-versions" || scenario == "fabric-backport" ||
            scenario == "fabric-vmm-backport" || scenario == "fabric-sdk-tuning") {
            assert(status == hixl::SUCCESS && fabric_alloc_attempts == 2 && registrations == 2);
            assert(caps.allocator == (fabric_direct_vmm ? 2U : 1U) && std::strcmp(caps.soc, soc_name) == 0);
            assert(caps.auto_connect == injected.auto_connect && caps.client_server_comm == injected.client_server_comm);
            assert(std::strcmp(caps.hixl, injected.hixl) == 0 && std::strcmp(caps.hdk, injected.hdk) == 0);
        }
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
            const uint32_t expected = scenario == "fabric-partial-allocate" ? hixl::RESOURCE_EXHAUSTED : hixl::UNSUPPORTED;
            assert(status == (fail_domain ? static_cast<uint32_t>(domain_error) : expected));
            assert(caps.reserved[0] == (fail_domain ? 9 : scenario == "fabric-unsupported-soc" ? 8 :
                                       scenario == "fabric-provider-unavailable" ? 12 : 11));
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
        const std::string async_prefix = "fabric-async-";
        if (scenario == "fabric-async" || scenario.find(async_prefix) == 0) {
            test_fabric_async(runtime, peer, scenario == "fabric-async" ? "" : scenario.substr(async_prefix.size()));
            return 0;
        }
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
        const bool round_trip = scenario == "fabric-completed" || scenario == "fabric-capacity";
        const bool pinned_drain = scenario == "fabric-pinned-drain";
        const bool write_timeout = scenario == "fabric-write-timeout";
        if (round_trip || pinned_drain || write_timeout) {
            const auto slot = slots - 1;
            afs_hixl_window_t window{};
            assert(afs_hixl_reserve_export(runtime, slots, 1, 4, &window, error, sizeof(error)) == hixl::PARAM_INVALID);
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
            }
        }
        if (pinned_drain) {
            test_fabric_async(runtime, peer, "");
            return 0;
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
    if (scenario == "roce-default-slot-count" || scenario == "roce-unknown-cs") {
        const size_t slots = 256;
        const auto status = afs_hixl_start_v1(0, "127.0.0.1:7920", 0, 4, slots, slots,
            AFS_HIXL_TRANSPORT_ROCE, 0, 0, nullptr, 0, &caps, &actual_domain, &runtime, error, sizeof(error));
        assert(status == hixl::SUCCESS && registrations == 2 * slots);
        assert(device_roce && caps.allocator == 0 && caps.client_server_comm == injected.client_server_comm);
        assert(std::strcmp(caps.hixl, injected.hixl) == 0);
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

        const auto status = afs_hixl_start_v1(numa_user_id, "127.0.0.1:7920", 0, 4, 1, 1,
            hccs ? AFS_HIXL_TRANSPORT_HCCS : AFS_HIXL_TRANSPORT_ROCE,
            relay_mode ? 4 : 0, relay_mode ? 8 : 0, nullptr, 0, &caps, &actual_domain, &runtime, error, sizeof(error));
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
    const auto entry = scenario.find("-shared-") != std::string::npos
        ? afs_hixl_start_reply_receives_v1 : afs_hixl_start_v1;
    auto start = [&](size_t count = 4, size_t size_mib = 8) {
        return entry(0, "127.0.0.1:7920", expected_listen_port, 4, 1, 1,
            hccs ? AFS_HIXL_TRANSPORT_HCCS : AFS_HIXL_TRANSPORT_ROCE,
            relay_mode ? count : 0, relay_mode ? size_mib : 0, nullptr, 0, &caps, &actual_domain, &runtime, error, sizeof(error));
    };
    if (scenario == "roce-cs-zero" || scenario == "roce-cs-zero-init-unsupported") {
        // SUCCESS + 0 also means the SDK did not recognize the feature ID.
        // The same probe result must allow both outcomes of Initialize.
        reject_device_roce = scenario == "roce-cs-zero-init-unsupported";
        const auto result = start();
        assert(device_roce && caps.client_server_comm == AFS_HIXL_CAP_REPORTED_ZERO);
        if (reject_device_roce) {
            assert(result == hixl::UNSUPPORTED && runtime == nullptr && registrations == 0);
            assert(std::strstr(error, "roce:device Initialize failed"));
        } else {
            assert(result == hixl::SUCCESS && runtime != nullptr && registrations == 2);
            assert(afs_hixl_shutdown(runtime, error, sizeof(error)) == hixl::SUCCESS);
            afs_hixl_destroy(runtime);
        }
        assert(allocations == 0 && acl_finalize_calls == 1);
        return 0;
    }
    if (scenario == "roce-initialize-failure" || scenario == "roce-pool-initialize-failure") {
        fail_host_initialize = true;
        assert(start() == hixl::FAILED);
        assert(device_roce == !relay_mode);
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
        assert(afs_hixl_start_v1(0, "127.0.0.1:7920", 0, 4, 1, 1,
            AFS_HIXL_TRANSPORT_ROCE, 0, 0, &tuning, 0, &caps, &actual_domain, &runtime, error, sizeof(error)) ==
            hixl::PARAM_INVALID);
        assert(runtime == nullptr && acl_init_calls == 0);
        return 0;
    }
    auto start_on = [&](int32_t device_id, const char *engine_id, uint32_t listen_port, void **out) {
        expected_listen_port = listen_port;
        return afs_hixl_start_v1(device_id, engine_id, listen_port, 4, 1, 1,
            AFS_HIXL_TRANSPORT_ROCE, 0, 0, nullptr, 0, &caps, &actual_domain, out, error, sizeof(error));
    };
    if (scenario == "hccs-direct" || scenario == "hccs-partial-pool" || scenario == "roce-pool-partial") {
        caps.reserved[0] = 255;
        assert(start(scenario == "hccs-direct" ? 0 : 4, 0) == hixl::PARAM_INVALID);
        assert(caps.reserved[0] == 0);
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
    if (scenario == "hccs-null-soc") {
        assert(start() == hixl::FAILED && !runtime && !allocations);
        assert(caps.reserved[0] != AFS_HIXL_STEP_UNSUPPORTED_SOC);
        return 0;
    }
    if (scenario == "hccs-unsupported-soc" || scenario == "hccs-roce-conflict" ||
        scenario == "hccs-inter-roce-conflict") {
        assert(start() != 0); assert(runtime == nullptr); assert(allocations == 0); return 0;
    }
    if (scenario == "hccs-unknown-domain" || scenario == "hccs-negative-domain") {
        assert(start() == (fail_domain ? static_cast<uint32_t>(domain_error) : static_cast<uint32_t>(hixl::UNSUPPORTED)));
        assert(caps.reserved[0] == 9 && !runtime && !allocations && acl_finalize_calls == 1);
        return 0;
    }
    if (scenario == "hccs-host-slot-pool-limit") {
        auto start_pool = [&](size_t receive, size_t exports) {
            return afs_hixl_start_v1(0, "127.0.0.1:7920", 0, 4, receive, exports,
                AFS_HIXL_TRANSPORT_HCCS, 4, 8, nullptr, 0, &caps, &actual_domain, &runtime, error, sizeof(error));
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
    if (scenario.find("-shared-export-alloc") != std::string::npos) {
        fail_second_page = true;
        assert(start() == hixl::RESOURCE_EXHAUSTED);
        assert(!runtime && page_attempts == 2 && page_frees == 1 && relay_pages.empty());
        assert(registrations == 0 && finalizations == 1 && acl_finalize_calls == 1);
        return 0;
    }
    if (scenario == "hccs-large-host-pool-alloc-failure") {
        // Relay does not register Host slots, so it can try a pool beyond
        // the direct SDK limit without allocating the full pool in this test.
        fail_second_page = true;
        assert(afs_hixl_start_v1(0, "127.0.0.1:7920", 0, 4 * 1024 * 1024, 2001, 2000,
            AFS_HIXL_TRANSPORT_HCCS, 4, 8, nullptr, 0, &caps, &actual_domain, &runtime, error, sizeof(error)) != 0);
        assert(runtime == nullptr && allocations == 0 && acl_init_calls == 1);
        assert(registrations == 0 && acl_finalize_calls == 1);
        assert(std::strstr(error, "posix_memalign") != nullptr);
        assert(page_attempts == 2 && page_frees == 1 && relay_pages.empty());
        return 0;
    }
    if (scenario == "roce-host-pool-limit" || scenario == "large-host-pool-alloc-failure") {
        auto start_pool = [&](size_t window_bytes, size_t receive, size_t exports) {
            return afs_hixl_start_v1(0, "127.0.0.1:7920", 0, window_bytes, receive, exports,
                AFS_HIXL_TRANSPORT_ROCE, 0, 0, nullptr, 0, &caps, &actual_domain, &runtime, error, sizeof(error));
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
        assert(start_pool(0, 1, 1) == hixl::PARAM_INVALID);
        assert(start_pool(4U * 1024U * 1024U + 1, 1, 1) == hixl::PARAM_INVALID);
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
        assert(caps.reserved[0] == 11);
        // A non-null failure handle signals retained resources, so preferred
        // mode must not mistake this for a safe capability refusal.
        assert(runtime != nullptr); assert(allocations == 1);
        assert(device_resets[0] == 0); assert(acl_finalize_calls == 0);
        assert(afs_hixl_shutdown(runtime, error, sizeof(error)) != 0);
        return 0;
    }
    if (scenario == "shared-acl-second-failed") {
        assert(start_on(0, "127.0.0.1:7920", 27666, &runtime) == 0);
        acl_failure_step = 5;
        void *second = nullptr;
        assert(start_on(6, "127.0.0.1:7921", 27667, &second) == hixl::UNSUPPORTED);
        assert(!second && caps.reserved[0] == 5 && count_calls == 1 && last_bound == 6);
        assert(device_resets[6] == 1 && !device_resets[0] && !acl_finalize_calls);
        assert(afs_hixl_shutdown(runtime, error, sizeof(error)) == 0);
        afs_hixl_destroy(runtime);
        assert(device_resets[0] == 1 && acl_finalize_calls == 1 && !allocations);
        return 0;
    }
    if (scenario == "shared-acl-device-leases") {
        void *first = nullptr;
        void *second = nullptr;
        assert(start_on(0, "127.0.0.1:7920", 27666, &first) == 0);
        assert(start_on(1, "127.0.0.1:7921", 27667, &second) == 0);
        assert(first != nullptr && second != nullptr && first != second);
        assert(count_calls == 1 && last_bound == 1 && caps.reserved[0] == 0);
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
        assert(acl_init_calls == 1 && count_calls == 1);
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
        assert(entry(0, "127.0.0.1:7920", 0, 4, 2, 2,
            hccs ? AFS_HIXL_TRANSPORT_HCCS : AFS_HIXL_TRANSPORT_ROCE,
            relay_mode ? 4 : 0, relay_mode ? 8 : 0, nullptr, 0, &caps, &actual_domain, &runtime, error, sizeof(error)) == 0);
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
            if (relay_mode) { assert(page_frees == 4 && relay_pages.empty()); }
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
        assert(afs_hixl_start_v1(0, "127.0.0.1:7920", expected_listen_port, window_bytes, window_count, 1,
            hccs ? AFS_HIXL_TRANSPORT_HCCS : AFS_HIXL_TRANSPORT_ROCE,
            relay_mode ? 4 : 0, relay_mode ? 8 : 0, nullptr, 0, &caps, &actual_domain, &runtime, error, sizeof(error)) == 0);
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
    if (scenario == "roce-async-read-timeout") {
        test_host_async_read(runtime, "127.0.0.1:7921", true);
        return 0;
    }
    if (scenario.find("-shared-completed") != std::string::npos ||
        scenario == "roce-completed" || scenario == "roce-pool-completed" || scenario == "hccs-completed" ||
        scenario == "roce-async-completed" || scenario == "roce-pool-async-refusal" || scenario == "hccs-async-refusal") {
        test_host_async_read(runtime, "127.0.0.1:7921", false);
    }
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
