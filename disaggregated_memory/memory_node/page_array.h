#ifndef NEON_DISAGGREGATED_MEMORY_PAGE_ARRAY_H
#define NEON_DISAGGREGATED_MEMORY_PAGE_ARRAY_H

#include <cstddef>
#include <cstring>
#include <memory>
#include <shared_mutex>
#include <mutex>

#include "disaggregated_memory_page.h"

namespace disaggregated_memory {

/* Stable, contiguous storage suitable for later RDMA memory registration. */
class PageArray {
public:
    explicit PageArray(size_t slots) : slots_(slots), pages_(new NeonDisaggregatedPageSlot[slots]()), locks_(new std::shared_mutex[slots]) {}

    size_t size() const { return slots_; }
    size_t bytes() const { return slots_ * sizeof(NeonDisaggregatedPageSlot); }
    NeonDisaggregatedPageSlot* data() { return pages_.get(); }

    void apply_flush(size_t index, const NeonDisaggregatedPageSlot& slot) {
        std::unique_lock<std::shared_mutex> guard(locks_[index]);
        std::memcpy(&pages_[index], &slot, sizeof(slot));
    }

    DMPageKey PageID(size_t index) {
        // RAT sync copies PageID under the same slot lock as apply_flush().
        // One-sided RDMA page reads do not acquire this CPU lock.
        std::shared_lock<std::shared_mutex> guard(locks_[index]);
        return pages_[index].key;
    }

private:
    const size_t slots_;
    std::unique_ptr<NeonDisaggregatedPageSlot[]> pages_;
    std::unique_ptr<std::shared_mutex[]> locks_;
};

} // namespace disaggregated_memory

#endif
