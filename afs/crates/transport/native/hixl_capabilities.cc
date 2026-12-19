#include "hixl_capabilities.h"
#include "hixl_fabric.h"

#include <dlfcn.h>
#include <sys/utsname.h>
#include <cstdio>
#include <cstring>
#include <string>
#include <string_view>

#if __has_include(<acl/acl_rt.h>)
#include <acl/acl_rt.h>
#endif
// aclError is int. Also declares the optional C entry point for older headers.
extern "C" int aclsysGetVersionStr(char *, char *) __attribute__((weak));

#ifdef AFS_HIXL_HAVE_GET_CAPABILITY
#include <hixl/hixl.h>
#else
// Opaque declaration for builds against headers predating the 9.1 API.
namespace hixl {
enum FeatureType : int32_t;
}
#endif

namespace afs_hixl_capabilities {
namespace {
constexpr size_t version_size = 128;
#ifdef ACL_PKG_VERSION_MAX_SIZE
static_assert(ACL_PKG_VERSION_MAX_SIZE <= version_size, "ACL version buffer exceeds bridge capacity");
#endif
using Version = char[version_size];
using GetVersion = decltype(&aclsysGetVersionStr);
#ifdef AFS_HIXL_HAVE_GET_CAPABILITY
using GetCapability = decltype(&hixl::Hixl::GetCapability);
static_assert(hixl::AUTO_CONNECT == 0 && hixl::CLIENT_SERVER_COMM == 1);
static_assert(hixl::FEATURE_SUPPORTED == 1 && hixl::FEATURE_NOT_SUPPORTED == 0);
#else
using GetCapability = uint32_t (*)(hixl::FeatureType, int32_t &);
#endif

bool valid(std::string_view text) {
    if (text.empty() || text.size() >= version_size) { return false; }
    for (char c : text) {
        if ((c >= '0' && c <= '9') || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
            c == '.' || c == '-' || c == '_' || c == '+') { continue; }
        return false;
    }
    return true;
}

void store(Version &out, std::string_view text) {
    if (valid(text)) {
        std::memcpy(out, text.data(), text.size());
        out[text.size()] = '\0';
    }
}

std::string_view driver_version(std::string_view file) {
    constexpr std::string_view key = "Version=";
    std::string_view result;
    while (!file.empty()) {
        const auto end = file.find('\n');
        auto line = file.substr(0, end);
        file.remove_prefix(end == file.npos ? file.size() : end + 1);
        if (!line.empty() && line.back() == '\r') { line.remove_suffix(1); }
        if (line.substr(0, key.size()) != key) { continue; }
        line.remove_prefix(key.size());
        if (!result.empty() || !valid(line)) { return {}; }
        result = line;
    }
    return result;
}

void read_driver(Version &out) {
    auto *file = std::fopen("/usr/local/Ascend/driver/version.info", "r");
    if (!file) { return; }
    char bytes[16384];
    const auto n = std::fread(bytes, 1, sizeof(bytes), file);
    const bool complete = std::feof(file) && !std::ferror(file);
    std::fclose(file);
    if (complete) { store(out, driver_version({bytes, n})); }
}

// Keep a malformed successful response distinct from an unavailable ACL query:
// the former cannot corroborate the loaded HIXL package.
template <size_t N>
bool query(GetVersion get, const char (&package)[N], Version &out) noexcept {
    if (!get) { return false; }
    char name[N];
    std::memcpy(name, package, N);
    Version value{};
    try {
        if (get(name, value) != 0) { return false; }
    } catch (...) {
        return false;
    }
    store(out, {value, strnlen(value, sizeof(value))});
    return true;
}

uint32_t capability(GetCapability get, int32_t feature) noexcept {
    int32_t value = -1;
    try {
        if (get(static_cast<hixl::FeatureType>(feature), value) != 0) { return AFS_HIXL_CAP_UNKNOWN; }
    } catch (...) {
        return AFS_HIXL_CAP_UNKNOWN;
    }
    // FEATURE_SUPPORTED = 1, FEATURE_NOT_SUPPORTED = 0. Other values are unknown.
    if (value == 1) { return AFS_HIXL_CAP_SUPPORTED; }
    if (value == 0) { return AFS_HIXL_CAP_UNSUPPORTED; }
    return AFS_HIXL_CAP_UNKNOWN;
}
} // namespace

void probe(afs_hixl_capabilities_t &out, const void *register_entry) noexcept {
    utsname kernel{};
    if (uname(&kernel) == 0) {
        store(out.linux_kernel, {kernel.release, strnlen(kernel.release, sizeof(kernel.release))});
    }
    read_driver(out.hdk);
    const auto get = &aclsysGetVersionStr;
    query(get, "runtime", out.cann_runtime);
    query(get, "hcomm", out.hcomm);
    Version reported{};
    const bool known = query(get, "hixl", reported);
    try {
        // ACL reads ASCEND_HOME_PATH, which need not own the loaded RegisterMem.
        const auto loaded = afs_hixl_fabric::loaded_hixl_version(register_entry);
        if (!known || loaded == reported) { store(out.hixl, loaded); }
    } catch (...) {
        // Missing metadata must not prevent independent capability queries.
    }

    // Linux Itanium ABI: hixl::Hixl::GetCapability(hixl::FeatureType, int32_t&).
    // Never borrow an optional implementation from a different loaded SDK.
    void *entry = dlsym(RTLD_DEFAULT, "_ZN4hixl4Hixl13GetCapabilityENS_11FeatureTypeERi");
    Dl_info owner{}, provider{};
    if (register_entry && entry && dladdr(register_entry, &owner) && dladdr(entry, &provider) &&
        owner.dli_fbase == provider.dli_fbase) {
        const auto check = reinterpret_cast<GetCapability>(entry);
        out.auto_connect = capability(check, 0); // AUTO_CONNECT
        out.client_server_comm = capability(check, 1); // CLIENT_SERVER_COMM
    }
}
} // namespace afs_hixl_capabilities
