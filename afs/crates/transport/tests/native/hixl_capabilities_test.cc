// Standalone Linux fixture: compile this translation unit alone with -rdynamic -ldl.
// Include the implementation to exercise the private driver metadata parser.
#include "../../native/hixl_capabilities.cc"

#include <sys/mman.h>
#include <unistd.h>
#include <cassert>
#include <string>

namespace {
#ifndef AFS_TEST_NO_OPTIONAL_SYMBOLS
const char *reported = "9.2.0";
int mode = 0;
#endif
}

#ifndef AFS_TEST_NO_OPTIONAL_SYMBOLS
extern "C" aclError aclsysGetVersionStr(char *name, char *out) {
    if (std::strcmp(name, "runtime") == 0) {
        std::strcpy(out, "9.2.0.P257");
    } else {
        assert(std::strcmp(name, "hixl") == 0);
        if (!reported) { return 1; }
        if (mode == 3) { std::memset(out, 'x', 128); } // Reject unterminated values.
        else { std::strcpy(out, reported); }
    }
    return 0;
}

// Define the SDK methods against the same public declarations as the module.
namespace hixl {
#ifndef AFS_TEST_NO_REGISTER_SYMBOL
Status Hixl::RegisterMem(const MemDesc &, MemType, MemHandle &) { return SUCCESS; }
#endif
#ifndef AFS_TEST_NO_CAPABILITY_SYMBOL
Status Hixl::GetCapability(FeatureType feature, int32_t &value) {
    assert(feature == AUTO_CONNECT || feature == CLIENT_SERVER_COMM);
    if (mode == 1) {
        value = feature == AUTO_CONNECT ? 0 : 7;
        return feature == AUTO_CONNECT ? 1 : 0;
    }
    if (mode == 2 && feature == AUTO_CONNECT) { throw 1; }
    value = feature == AUTO_CONNECT ? 1 : 0;
    return 0;
}
#endif
} // namespace hixl
#endif

int main() {
    using namespace afs_hixl_capabilities;
    // Use a memfd for the positive control: an overlayfs executable can have a
    // different device in /proc/self/maps than its path, which must not match.
    File file(fdopen(memfd_create("hixl-test", MFD_CLOEXEC), "w+b"), std::fclose);
    File unrelated(std::tmpfile(), std::fclose);
    assert(file && unrelated);
    assert(ftruncate(fileno(file.get()), 4096) == 0 && ftruncate(fileno(unrelated.get()), 4096) == 0);
    void *base = mmap(nullptr, 4096, PROT_READ, MAP_PRIVATE, fileno(file.get()), 0);
    assert(base != MAP_FAILED);
    assert(mapping_matches(file.get(), base, 4096));
    assert(!mapping_matches(file.get(), base, 4095));
    assert(!mapping_matches(unrelated.get(), base, 4096));
    assert(!mapping_matches(nullptr, base, 4096));
    assert(munmap(base, 4096) == 0);
    assert(ftruncate(fileno(unrelated.get()), 0) == 0);
    assert(!verified_ub_libraries());
    assert(std::fwrite("abc", 1, 3, unrelated.get()) == 3);
    std::rewind(unrelated.get());
    Library crypto(dlopen("libcrypto.so.3", RTLD_LOCAL | RTLD_NOW), dlclose);
    if (crypto) {
        assert(digest_matches(crypto.get(), unrelated.get(),
                              "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"));
        std::rewind(unrelated.get());
        assert(!digest_matches(crypto.get(), unrelated.get(),
                               "ca7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"));
    }
    assert(driver_version("Innerversion=1\nVersion=25.3.RC1\r\n") == "25.3.RC1");
    assert(driver_version("Innerversion=1\nOtherVersion=2").empty());
    assert(driver_version("Version=1\nVersion=2").empty());
    assert(driver_version("Version=1\t2").empty());
    assert(driver_version("Version=1\xff").empty());
    assert(driver_version("Version=" + std::string(128, 'x')).empty());
    auto read = [] {
        afs_hixl_capabilities_t out{};
        out.allocator = 42;
        std::strcpy(out.soc, "reserved");
        probe_versions(out);
        probe_features(out);
        assert(out.allocator == 42 && std::strcmp(out.soc, "reserved") == 0);
        return out;
    };
    auto out = read();
    assert(out.linux_kernel[0]);
#ifdef AFS_TEST_NO_OPTIONAL_SYMBOLS
    assert(!out.cann_runtime[0] && !out.hixl[0] && !out.auto_connect && !out.client_server_comm);
#else
    assert(std::strcmp(out.cann_runtime, "9.2.0.P257") == 0);
    assert(std::strcmp(out.hixl, "9.2.0") == 0);
#if defined(AFS_TEST_NO_REGISTER_SYMBOL) || defined(AFS_TEST_NO_CAPABILITY_SYMBOL)
    // Missing HIXL symbols must not hide the independent ACL package versions.
    assert(!out.auto_connect && !out.client_server_comm);
#else
    assert(out.auto_connect == 1 && out.client_server_comm == 2);
    mode = 1;
    out = read();
    assert(!out.auto_connect && !out.client_server_comm);
    mode = 2;
    out = read();
    assert(!out.auto_connect && out.client_server_comm == 2);
    mode = 3;
    assert(!read().hixl[0]);
    mode = 0;
    reported = "9.1.0";
    assert(std::strcmp(read().hixl, "9.1.0") == 0);
    reported = "bad\nversion";
    assert(!read().hixl[0]);
    reported = nullptr;
    out = read();
    assert(!out.hixl[0] && std::strcmp(out.cann_runtime, "9.2.0.P257") == 0);
    assert(out.auto_connect == 1 && out.client_server_comm == 2);
#endif
#endif
}
