#pragma once
#include "disaggregated_memory_page.h"
#include <array>
#include <atomic>
#include <thread>
#include <cassert>
#include <condition_variable>
#include <list>
#include <mutex>
#include <unordered_map>
#include <vector>

namespace disaggregated_memory {

// SpinMutex: short shard-index critical sections busy-poll.
class SpinMutex {
public:
    bool try_lock() {
        bool locked = locked_.load(std::memory_order_relaxed);
        return !locked && locked_.compare_exchange_weak(locked, true, std::memory_order_acquire,
                                                        std::memory_order_relaxed);
    }
    void lock() {
        for (size_t tries = 0; !try_lock(); tries++) {
#if defined(__x86_64__) || defined(__i386__)
            __builtin_ia32_pause();
#endif
            if (tries > 10000) std::this_thread::yield();
        }
    }
    void unlock() { locked_.store(false, std::memory_order_release); }
private:
    std::atomic<bool> locked_{false};
};

// LRU semantics: 128 shards, referenced handles cannot be evicted;
// releasing the final external reference moves a handle to the MRU end.
class ShardedLRUCache {
public:
    static constexpr size_t kNumShards = 128;
    struct Handle {
        DMPageKey page_id;
        size_t offset;
        size_t refs = 0;
        std::list<Handle*>::iterator lru_pos;
    };
    explicit ShardedLRUCache(size_t capacity) {
        for (size_t i = 0; i < capacity; i++) free_slots_.push_back(capacity - i - 1);
        for (size_t i = 0; i < kNumShards; i++)
            shards_[i].capacity = capacity / kNumShards + (i < capacity % kNumShards);
    }
    ~ShardedLRUCache() {
        for (auto& shard : shards_)
            for (auto& entry : shard.table) delete entry.second;
    }
    Handle* LookupInsert(const DMPageKey& key, bool wait_for_slot = true) {
        auto& shard = Shard(key);
        std::unique_lock<SpinMutex> lock(shard.mutex);
        return LookupInsertLocked(shard, key, lock, wait_for_slot);
    }
    bool Register(const DMPageKey& key, size_t* offset, bool* exists) {
        auto& shard = Shard(key);
        std::unique_lock<SpinMutex> lock(shard.mutex);
        *exists = shard.table.find(key) != shard.table.end();
        auto handle = LookupInsertLocked(shard, key, lock, false);
        if (!handle) return false;
        *offset = handle->offset;
        return true;
    }
    void Unregister(const DMPageKey& key) {
        auto& shard = Shard(key);
        std::lock_guard<SpinMutex> lock(shard.mutex);
        auto entry = shard.table.find(key);
        if (entry != shard.table.end() && entry->second->refs > 0)
            ReleaseLocked(shard, entry->second);
    }
    Handle* Lookup(const DMPageKey& key) {
        auto& shard = Shard(key);
        std::lock_guard<SpinMutex> lock(shard.mutex);
        auto e = shard.table.find(key);
        return e == shard.table.end() ? nullptr : Ref(shard, e->second);
    }
    void Release(Handle* handle) {
        auto& shard = Shard(handle->page_id);
        std::lock_guard<SpinMutex> lock(shard.mutex);
        ReleaseLocked(shard, handle);
    }
private:
    struct LRUCache {
        size_t capacity = 0;
        SpinMutex mutex;
        std::condition_variable_any released;
        std::list<Handle*> lru;
        std::unordered_map<DMPageKey, Handle*, KeyTypeHashFunction, KeyTypeEqualFunction> table;
    };
    Handle* LookupInsertLocked(LRUCache& shard, const DMPageKey& key,
                               std::unique_lock<SpinMutex>& lock, bool wait_for_slot) {
        if (!shard.capacity) return nullptr;
        for (;;) {
            auto e = shard.table.find(key);
            if (e != shard.table.end()) return Ref(shard, e->second);
            if (shard.table.size() < shard.capacity || !shard.lru.empty()) break;
            if (!wait_for_slot) return nullptr;
            shard.released.wait(lock);
        }
        size_t offset;
        if (shard.table.size() == shard.capacity) {
            auto old = shard.lru.front();
            assert(old->refs == 0);
            offset = old->offset;
            shard.table.erase(old->page_id);
            shard.lru.pop_front();
            delete old;
        } else {
            std::lock_guard<std::mutex> free_lock(free_mutex_);
            assert(!free_slots_.empty());
            offset = free_slots_.back();
            free_slots_.pop_back();
        }
        auto handle = new Handle{key, offset, 1, {}};
        shard.table.emplace(key, handle);
        return handle;
    }
    void ReleaseLocked(LRUCache& shard, Handle* handle) {
        assert(handle->refs > 0);
        if (--handle->refs == 0) {
            shard.lru.push_back(handle);
            handle->lru_pos = std::prev(shard.lru.end());
            shard.released.notify_all();
        }
    }
    LRUCache& Shard(const DMPageKey& key) { return shards_[DMPageKeyHash(&key, 0) >> (32 - 7)]; }
    Handle* Ref(LRUCache& shard, Handle* handle) {
        if (handle->refs++ == 0) shard.lru.erase(handle->lru_pos);
        return handle;
    }
    std::array<LRUCache, kNumShards> shards_;
    std::mutex free_mutex_;
    std::vector<size_t> free_slots_;
};

} // namespace disaggregated_memory
