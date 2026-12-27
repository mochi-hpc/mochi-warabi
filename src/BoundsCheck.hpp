/*
 * (C) 2026 The University of Chicago
 *
 * See COPYRIGHT in top-level directory.
 */
#ifndef __WARABI_BOUNDS_CHECK_HPP
#define __WARABI_BOUNDS_CHECK_HPP

#include <warabi/Result.hpp>
#include <fmt/format.h>
#include <utility>
#include <vector>

namespace warabi {

/**
 * @brief Check that all the (offset, size) segments fit in a region
 * of the specified size.
 */
static inline Result<bool> checkBounds(
        const std::vector<std::pair<size_t, size_t>>& regionOffsetSizes,
        size_t regionSize) {
    Result<bool> result;
    for(const auto& [offset, size] : regionOffsetSizes) {
        // written this way to be immune to overflows in offset + size
        if(offset > regionSize || size > regionSize - offset) {
            result.success() = false;
            result.error() = fmt::format(
                "Out of bounds access (offset {}, size {}) in region of size {}",
                offset, size, regionSize);
            break;
        }
    }
    return result;
}

}

#endif
