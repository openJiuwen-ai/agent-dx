#pragma once

#include "hixl.h"

namespace afs_hixl_capabilities {
// After ACL initialization, on a zeroed record. The caller owns soc and allocator.
void probe(afs_hixl_capabilities_t &out, const void *register_entry) noexcept;
} // namespace afs_hixl_capabilities
