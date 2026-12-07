// Linux placement preference for the ACL owner thread's pinned host allocations.
#pragma once

#include <cstdint>
#include <sched.h>

namespace afs_hixl_numa {
struct HostNode {
    int id;
    const char *source;
};

// Called on the allocating ACL owner thread. An unknown node has id -1.
HostNode preferred_node(int32_t user_device);

// Narrow only the allocating thread's existing CPU mask, never its memory policy.
// A negative device skips discovery (external VMM selects physical pages itself).
class ScopedDeviceCpus {
public:
    explicit ScopedDeviceCpus(int32_t user_device);
    ~ScopedDeviceCpus();
    ScopedDeviceCpus(const ScopedDeviceCpus &) = delete;
    ScopedDeviceCpus &operator=(const ScopedDeviceCpus &) = delete;
    int node() const { return node_; }
    bool local() const { return local_; }
    bool restore();
private:
    cpu_set_t original_{};
    int node_ = -1;
    bool local_ = false;
    bool changed_ = false;
};

class ScopedPreference {
public:
    explicit ScopedPreference(int node);
    ~ScopedPreference();
    ScopedPreference(const ScopedPreference &) = delete;
    ScopedPreference &operator=(const ScopedPreference &) = delete;
    bool applied() const { return applied_; }
    bool restore();
private:
    bool applied_ = false;
};
}  // namespace afs_hixl_numa
