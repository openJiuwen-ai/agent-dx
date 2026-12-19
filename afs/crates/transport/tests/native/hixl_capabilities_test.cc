// Standalone Linux fixture: compile this translation unit alone with -rdynamic -ldl.
// Include the implementation to exercise the private driver metadata parser.
#include "../../native/hixl_capabilities.cc"

#include <cassert>
#include <string>

namespace {
const char register_anchor = 0;
std::string loaded = "9.2.0";
bool throw_metadata = false;
#ifndef AFS_TEST_NO_OPTIONAL_SYMBOLS
const char *reported = "9.2.0";
int mode = 0;
#endif
}

std::string afs_hixl_fabric::loaded_hixl_version(const void *entry) {
    assert(entry == &register_anchor || entry == nullptr);
    if (throw_metadata) { throw 1; }
    return entry == nullptr ? "" : loaded;
}

#ifndef AFS_TEST_NO_OPTIONAL_SYMBOLS
extern "C" int aclsysGetVersionStr(char *name, char *out) {
    if (std::strcmp(name, "runtime") == 0) {
        std::strcpy(out, "9.2.0-beta.1");
    } else if (std::strcmp(name, "hcomm") == 0) {
        if (mode == 1) { std::strcpy(out, "9.1.1"); }
        else { std::memset(out, 'x', 128); } // No terminator: reject rather than truncate.
    } else {
        assert(std::strcmp(name, "hixl") == 0);
        if (!reported) { return 1; }
        std::strcpy(out, reported);
    }
    return 0;
}

// Let the compiler emit the real Itanium symbol rather than copying its spelling.
namespace hixl {
enum FeatureType : int32_t { AUTO_CONNECT = 0, CLIENT_SERVER_COMM = 1 };
class Hixl {
public:
    static uint32_t GetCapability(FeatureType, int32_t &);
};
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
    auto read = [](const void *entry = &register_anchor) {
        afs_hixl_capabilities_t out{};
        out.allocator = 42;
        std::strcpy(out.soc, "reserved");
        probe(out, entry);
        assert(out.allocator == 42 && std::strcmp(out.soc, "reserved") == 0);
        return out;
    };
    auto out = read();
    assert(out.linux_kernel[0] && !out.hcomm[0]);
    assert(std::strcmp(out.hixl, "9.2.0") == 0);
    const auto missing = read(nullptr);
    assert(!missing.hixl[0] && !missing.auto_connect && !missing.client_server_comm);
#ifdef AFS_TEST_NO_OPTIONAL_SYMBOLS
    assert(!out.cann_runtime[0] && !out.auto_connect && !out.client_server_comm);
#else
    assert(std::strcmp(out.cann_runtime, "9.2.0-beta.1") == 0);
    assert(out.auto_connect == 1 && out.client_server_comm == 2);
    mode = 1;
    out = read();
    assert(!out.auto_connect && !out.client_server_comm);
    assert(std::strcmp(out.hcomm, "9.1.1") == 0);
    mode = 2;
    out = read();
    assert(!out.auto_connect && out.client_server_comm == 2);
    reported = "9.1.0";
    assert(!read().hixl[0]);
    reported = "bad\nversion";
    assert(!read().hixl[0]);
    reported = nullptr;
    assert(std::strcmp(read().hixl, "9.2.0") == 0);
#endif
    loaded = "9.2.0\n";
    assert(!read().hixl[0]);
    throw_metadata = true;
    assert(!read().hixl[0]);
}
