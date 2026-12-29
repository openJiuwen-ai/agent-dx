#include "hixl_capabilities.h"

#include <dlfcn.h>
#include <sys/stat.h>
#include <sys/sysmacros.h>
#include <sys/utsname.h>
#include <cstdio>
#include <cstring>
#include <memory>
#include <string_view>

#include <acl/acl_rt.h>
#include <hixl/hixl.h>

// Use the SDK declaration, but allow diagnostics to be absent at runtime.
#pragma weak aclsysGetVersionStr

// Opaque OpenSSL types: the optional digest provider is not a link dependency.
struct evp_md_ctx_st;
struct evp_md_st;
struct engine_st;

namespace afs_hixl_capabilities {
namespace {
using Version = decltype(afs_hixl_capabilities_t::cann_runtime);
static_assert(ACL_PKG_VERSION_MAX_SIZE <= sizeof(Version), "ACL version buffer exceeds bridge capacity");
using GetCapability = decltype(&hixl::Hixl::GetCapability);
constexpr char capability_symbol[] = "_ZN4hixl4Hixl13GetCapabilityENS_11FeatureTypeERi";

bool valid(std::string_view text) {
    if (text.empty() || text.size() >= sizeof(Version)) { return false; }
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

// Use ACL package versions for the AFS support floor, never as proof of
// the loaded DSO identity or allocation ownership.
void query(char *package, Version &out) noexcept {
    if (!aclsysGetVersionStr) { return; }
    Version value{};
    try {
        if (aclsysGetVersionStr(package, value) == ACL_SUCCESS) {
            store(out, {value, strnlen(value, sizeof(value))});
        }
    } catch (...) {
        // A failed optional query leaves just this field unknown.
    }
}

uint32_t capability(GetCapability get, hixl::FeatureType feature) noexcept {
    int32_t value = -1;
    try {
        if (get(feature, value) != hixl::SUCCESS) { return AFS_HIXL_CAP_UNKNOWN; }
    } catch (...) {
        return AFS_HIXL_CAP_UNKNOWN;
    }
    // A zero includes unrecognized feature IDs. Never use it to skip Initialize.
    if (value == hixl::FEATURE_SUPPORTED) { return AFS_HIXL_CAP_SUPPORTED; }
    if (value == hixl::FEATURE_NOT_SUPPORTED) { return AFS_HIXL_CAP_REPORTED_ZERO; }
    return AFS_HIXL_CAP_UNKNOWN;
}

using Library = std::unique_ptr<void, int (*)(void *)>;
using File = std::unique_ptr<FILE, decltype(&std::fclose)>;

// Compare the open descriptor to the mapping, not just its path. SDK packages
// can be replaced by rename while the previous file is still mapped.
bool mapping_matches(FILE *file, const void *base, off_t bytes) {
    struct stat st{};
    if (!file || fstat(fileno(file), &st) || !S_ISREG(st.st_mode) || st.st_size != bytes) { return false; }
    File maps(std::fopen("/proc/self/maps", "r"), std::fclose);
    if (!maps) { return false; }
    char line[4096];
    while (std::fgets(line, sizeof(line), maps.get())) {
        unsigned long start = 0, inode = 0;
        unsigned int maj = 0, min = 0;
        if (std::sscanf(line, "%lx-%*x %*s %*x %x:%x %lu", &start, &maj, &min, &inode) == 4 &&
            start == reinterpret_cast<uintptr_t>(base)) {
            return st.st_dev == makedev(maj, min) && st.st_ino == inode;
        }
    }
    return false;
}

// Use an optional system digest provider. No dependency on its headers, no
// subprocesses and no failure of the mandatory SDK path if it is absent.
bool digest_matches(void *crypto, FILE *file, std::string_view expected) {
    if (!crypto || !file || expected.size() != 64) { return false; }
    const auto create = reinterpret_cast<evp_md_ctx_st *(*)()>(dlsym(crypto, "EVP_MD_CTX_new"));
    const auto destroy = reinterpret_cast<void (*)(evp_md_ctx_st *)>(dlsym(crypto, "EVP_MD_CTX_free"));
    const auto sha256 = reinterpret_cast<const evp_md_st *(*)()>(dlsym(crypto, "EVP_sha256"));
    const auto init = reinterpret_cast<int (*)(evp_md_ctx_st *, const evp_md_st *, engine_st *)>(
        dlsym(crypto, "EVP_DigestInit_ex"));
    const auto update = reinterpret_cast<int (*)(evp_md_ctx_st *, const void *, size_t)>(
        dlsym(crypto, "EVP_DigestUpdate"));
    const auto finish = reinterpret_cast<int (*)(evp_md_ctx_st *, unsigned char *, unsigned int *)>(
        dlsym(crypto, "EVP_DigestFinal_ex"));
    if (!create || !destroy || !sha256 || !init || !update || !finish) { return false; }
    std::unique_ptr<evp_md_ctx_st, decltype(destroy)> ctx(create(), destroy);
    const auto method = sha256();
    if (!ctx || !method || init(ctx.get(), method, nullptr) != 1) { return false; }
    unsigned char buffer[16384];
    while (const auto bytes = std::fread(buffer, 1, sizeof(buffer), file)) {
        if (update(ctx.get(), buffer, bytes) != 1) { return false; }
    }
    unsigned char hash[64];
    unsigned int size = 0;
    if (std::ferror(file) || finish(ctx.get(), hash, &size) != 1 || size != 32) { return false; }
    constexpr char hex[] = "0123456789abcdef";
    for (size_t i = 0; i < size; ++i) {
        if (hex[hash[i] >> 4] != expected[2 * i] || hex[hash[i] & 15] != expected[2 * i + 1]) { return false; }
    }
    return true;
}

// Resolve the actual HixlCS and Hcomm endpoint providers in this module's
// symbol scope. Never infer their identity from a toolkit path or package label.
bool verified_pair() {
    const auto init = dlsym(RTLD_DEFAULT,
        "_ZN4hixl4Hixl10InitializeERKN2ge12AscendStringERKSt3mapIS2_S2_St4lessIS2_ESaISt4pairIS3_S2_EEE");
    const auto feature = dlsym(RTLD_DEFAULT, capability_symbol);
    const auto endpoint = dlsym(RTLD_DEFAULT, "HcommEndpointCreate");
    Dl_info sdk{}, provider{}, comm{};
    if (!init || !feature || !endpoint || !dladdr(init, &sdk) || !dladdr(feature, &provider) ||
        sdk.dli_fbase != provider.dli_fbase || !dladdr(endpoint, &comm)) { return false; }
    Library crypto(dlopen("libcrypto.so.3", RTLD_LOCAL | RTLD_NOW), dlclose);
    if (!crypto) { return false; }
    const auto matches = [&](const Dl_info &lib, off_t bytes, std::string_view expected) {
        if (!lib.dli_fname || lib.dli_fname[0] != '/') { return false; }
        File file(std::fopen(lib.dli_fname, "rb"), std::fclose);
        return mapping_matches(file.get(), lib.dli_fbase, bytes) &&
               digest_matches(crypto.get(), file.get(), expected);
    };
    // Audited ARM64 HIXL/Hcomm 9.3.0.P257 pair. Qualify the pair, not a version range.
    return matches(sdk, 10250168, "2f01d36f8fec1f427f23d2b9eded836a67f9ae6e54b2bf249ac5909e694c8a18") &&
           matches(comm, 18167552, "1196fe8ca99ae72aac3d25de3958f6567b46ab86897a20d36c707b94c85d6212");
}
} // namespace

bool verified_ub_libraries() noexcept {
    // The bridge and its providers remain loaded for the lifetime of the process.
    static const bool verified = verified_pair();
    return verified;
}

void probe_versions(afs_hixl_capabilities_t &out) noexcept {
    utsname kernel{};
    if (uname(&kernel) == 0) {
        store(out.linux_kernel, {kernel.release, strnlen(kernel.release, sizeof(kernel.release))});
    }
    read_driver(out.hdk);
    char runtime[] = "runtime";
    char hixl_package[] = "hixl";
    query(runtime, out.cann_runtime);
    query(hixl_package, out.hixl);
}

void probe_features(afs_hixl_capabilities_t &out) noexcept {
    // Linux Itanium ABI (GCC and Clang). Only trust GetCapability when it
    // belongs to the same library as the required Hixl::RegisterMem method.
    const auto register_entry = dlsym(RTLD_DEFAULT, "_ZN4hixl4Hixl11RegisterMemERKNS_7MemDescENS_7MemTypeERPv");
    const auto entry = dlsym(RTLD_DEFAULT, capability_symbol);
    Dl_info owner{}, provider{};
    if (register_entry && entry && dladdr(register_entry, &owner) && dladdr(entry, &provider) &&
        owner.dli_fbase == provider.dli_fbase) {
        const auto check = reinterpret_cast<GetCapability>(entry);
        out.auto_connect = capability(check, hixl::AUTO_CONNECT);
        out.client_server_comm = capability(check, hixl::CLIENT_SERVER_COMM);
    }
}
} // namespace afs_hixl_capabilities
