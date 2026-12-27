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
 * of the specified size, and that they do not add up to more than it.
 * The latter bounds the memory needed to serve a request, since the
 * same segment may be listed many times.
 */
static inline Result<bool> checkBounds(
        const std::vector<std::pair<size_t, size_t>>& regionOffsetSizes,
        size_t regionSize) {
    Result<bool> result;
    size_t total = 0;
    for(const auto& [offset, size] : regionOffsetSizes) {
        // written this way to be immune to overflows in offset + size
        if(offset > regionSize || size > regionSize - offset) {
            result.success() = false;
            result.error() = fmt::format(
                "Out of bounds access (offset {}, size {}) in region of size {}",
                offset, size, regionSize);
            break;
        }
        // written this way to be immune to overflows in total + size
        if(size > regionSize - total) {
            result.success() = false;
            result.error() = fmt::format(
                "Segment sizes add up to more than the size of the region ({})",
                regionSize);
            break;
        }
        total += size;
    }
    return result;
}

/**
 * @brief Implemented by the regions that know their size, so that a request
 * can be checked before memory gets allocated to serve it.
 */
class SizedRegion {

    public:

    virtual ~SizedRegion() = default;

    /**
     * @brief Check the segments of a request. If the check fails, the
     * region must not be used any further.
     */
    virtual Result<bool> checkAccess(
            const std::vector<std::pair<size_t, size_t>>& regionOffsetSizes) = 0;
};

/**
 * @brief Call checkAccess on the region if it implements SizedRegion.
 */
template<typename RegionType>
static inline Result<bool> checkRequest(
        RegionType& region,
        const std::vector<std::pair<size_t, size_t>>& regionOffsetSizes) {
    auto sized = dynamic_cast<SizedRegion*>(&region);
    return sized ? sized->checkAccess(regionOffsetSizes) : Result<bool>{};
}

}

#endif
