#include "mempool_lru.h"
#include "ThreadPool.h"
#include "page_array.h"
#include <chrono>
#include <atomic>
#include <future>
#include <cstdio>
#include <vector>

using namespace disaggregated_memory;
using namespace std::chrono_literals;

static DMPageKey Collision(DMPageKey key) {
    uint32_t shard = DMPageKeyHash(&key, 0) >> 25;
    do { key.rel_number++; } while ((DMPageKeyHash(&key, 0) >> 25) != shard);
    return key;
}

int main() {
    DMPageKey a{};
    a.rel_number = 42;
    auto b = Collision(a), c = Collision(b);
    ShardedLRUCache cache(256);
    auto handle = cache.LookupInsert(a);
    size_t a_slot = handle->offset;
    cache.Release(handle);
    handle = cache.LookupInsert(b);
    size_t b_slot = handle->offset;
    cache.Release(handle);
    handle = cache.Lookup(a); // access makes a newer than b
    cache.Release(handle);
    handle = cache.LookupInsert(c);
    assert(handle->offset == b_slot && handle->offset != a_slot);
    cache.Release(handle);
    assert(!cache.Lookup(b));

    // A pinned slot must not be overwritten, even under capacity pressure.
    ShardedLRUCache one(128);
    handle = one.LookupInsert(a);
    size_t slot = handle->offset;
    auto pending = std::async(std::launch::async, [&] { return one.LookupInsert(b); });
    assert(pending.wait_for(20ms) == std::future_status::timeout);
    one.Release(handle);
    auto reused = pending.get();
    assert(reused->offset == slot);
    one.Release(reused);
    assert(!one.Lookup(a));

    // Each resident copy contributes a reference to the shared page.
    ShardedLRUCache centralized(128);
    size_t registered_slot, other_slot;
    bool exists;
    assert(centralized.Register(a, &registered_slot, &exists) && !exists);
    assert(centralized.Register(a, &other_slot, &exists) && exists && registered_slot == other_slot);
    assert(!centralized.Register(b, &other_slot, &exists));
    centralized.Unregister(a);
    assert(!centralized.Register(b, &other_slot, &exists));
    centralized.Unregister(a);
    assert(centralized.Register(b, &other_slot, &exists) && !exists && registered_slot == other_slot);
    centralized.Unregister(a);
    assert(!centralized.Register(a, &registered_slot, &exists));
    centralized.Unregister(b);
    assert(centralized.Register(a, &registered_slot, &exists));
    centralized.Unregister(a);

    // The handler pool actually executes multiple jobs concurrently. This also
    // exercises separate-shard allocation and page locks under concurrent writes.
    PageArray pages(256);
    std::atomic<size_t> entered{0};
    std::promise<void> release;
    auto start = release.get_future().share();
    std::vector<std::future<void>> done;
    {
        ThreadPool pool(20);
        for (size_t i = 0; i < 20; i++) {
            auto finish = std::make_shared<std::promise<void>>();
            done.push_back(finish->get_future());
            pool.Schedule([&, i, finish] {
                entered++;
                start.wait();
                DMPageKey key = a;
                key.block_num = i;
                uint8_t page[NEON_DISAGGREGATED_PAGE_SIZE]{};
                NeonDisaggregatedPageSlot packed;
                page[100] = i;
                PackDisaggregatedPage(&packed, page, &key);
                auto h = cache.LookupInsert(key);
                pages.apply_flush(h->offset, packed);
                assert(DMPageKeyEquals(&key, &packed.key));
                cache.Release(h);
                finish->set_value();
            });
        }
        auto deadline = std::chrono::steady_clock::now() + 5s;
        while (entered != 20 && std::chrono::steady_clock::now() < deadline) std::this_thread::yield();
        assert(entered == 20);
        release.set_value();
        for (auto& job : done) job.get();
    }
    for (size_t i = 0; i < pages.size(); i++) {
        auto key = pages.PageID(i);
        DMPageKey empty{};
        if (!DMPageKeyEquals(&key, &empty)) assert(VerifyDisaggregatedPage(&pages.data()[i], &key));
    }
    fprintf(stderr, "Memory tests passed: sharded LRU order, pinned slot reuse, centralized register/unregister, concurrent handlers/page writes\n");
}
