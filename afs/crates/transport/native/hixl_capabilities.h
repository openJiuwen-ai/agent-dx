#pragma once

#include "hixl.h"

namespace afs_hixl_capabilities {
// After ACL initialization, on a zeroed record. The caller owns soc and allocator.
void probe_versions(afs_hixl_capabilities_t &out) noexcept;
void probe_features(afs_hixl_capabilities_t &out) noexcept;
// An unknown library pair leaves the original SDK options untouched.
bool verified_ub_libraries() noexcept;
} // namespace afs_hixl_capabilities
