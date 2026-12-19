// Standalone Linux fixture: compile this translation unit alone with -rdynamic -ldl.
// Include the implementation to exercise the private driver metadata parser.
#include "../../native/hixl_capabilities.cc"

#include <cassert>
#include <string>

namespace {
#ifndef AFS_TEST_NO_OPTIONAL_SYMBOLS
const char *reported = "9.2.0";
int mode = 0;
#endif
}

#ifndef AFS_TEST_NO_OPTIONAL_SYMBOLS
extern "C" int aclsysGetVersionStr(char *name, char *out) {
    if (std::strcmp(name, "runtime") == 0) {
        std::strcpy(out, "9.2.0-beta.1");
    } else {
        assert(std::strcmp(name, "hixl") == 0);
        if (!reported) { return 1; }
        if (mode == 3) { std::memset(out, 'x', 128); } // Reject unterminated values.
        else { std::strcpy(out, reported); }
    }
    return 0;
}

// Let the compiler emit the real Itanium symbol rather than copying its spelling.
namespace hixl {
enum FeatureType : int32_t { AUTO_CONNECT = 0, CLIENT_SERVER_COMM = 1 };
struct MemDesc {};
enum MemType { MEM_DEVICE, MEM_HOST };
class Hixl {
public:
    uint32_t RegisterMem(const MemDesc &, MemType, void *&);
    static uint32_t GetCapability(FeatureType, int32_t &);
};
#ifndef AFS_TEST_NO_REGISTER_SYMBOL
uint32_t Hixl::RegisterMem(const MemDesc &, MemType, void *&) { return 0; }
#endif
uint32_t Hixl::GetCapability(FeatureType feature, int32_t &value) {
    assert(feature == AUTO_CONNECT || feature == CLIENT_SERVER_COMM);
    if (mode == 1) {
        value = feature == AUTO_CONNECT ? 0 : 7;
        return feature == AUTO_CONNECT ? 1 : 0;
    }
    if (mode == 2 && feature == AUTO_CONNECT) { throw 1; }
    value = feature == AUTO_CONNECT ? 1 : 0;
    return 0;
}
}
#endif

int main() {
    using namespace afs_hixl_capabilities;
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
        probe(out);
        assert(out.allocator == 42 && std::strcmp(out.soc, "reserved") == 0);
        return out;
    };
    auto out = read();
    assert(out.linux_kernel[0]);
#ifdef AFS_TEST_NO_OPTIONAL_SYMBOLS
    assert(!out.cann_runtime[0] && !out.hixl[0] && !out.auto_connect && !out.client_server_comm);
#else
    assert(std::strcmp(out.cann_runtime, "9.2.0-beta.1") == 0);
    assert(std::strcmp(out.hixl, "9.2.0") == 0);
#ifdef AFS_TEST_NO_REGISTER_SYMBOL
    // A missing SDK anchor prevents trusting the feature bits, not ACL package queries.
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
    assert(!out.hixl[0] && std::strcmp(out.cann_runtime, "9.2.0-beta.1") == 0);
    assert(out.auto_connect == 1 && out.client_server_comm == 2);
#endif
#endif
}
