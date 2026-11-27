#pragma once
#include <condition_variable>
#include <deque>
#include <functional>
#include <mutex>
#include <thread>
#include <vector>

namespace disaggregated_memory {

// OpenAurora's shared work queue, using std::thread in place of port::Thread.
class ThreadPool {
public:
    explicit ThreadPool(size_t threads) {
        for (size_t i = 0; i < threads; i++)
            bgthreads_.emplace_back([this] { BGThread(); });
    }
    ~ThreadPool() {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            exit_ = true;
        }
        cv_.notify_all();
        for (auto& thread : bgthreads_) thread.join();
    }
    void Schedule(std::function<void()> function) {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            items_.push_back(std::move(function));
        }
        cv_.notify_one();
    }
private:
    void BGThread() {
        for (;;) {
            std::function<void()> function;
            {
                std::unique_lock<std::mutex> lock(mutex_);
                cv_.wait(lock, [this] { return exit_ || !items_.empty(); });
                if (exit_ && items_.empty()) return;
                function = std::move(items_.front());
                items_.pop_front();
            }
            function();
        }
    }
    std::mutex mutex_;
    std::condition_variable cv_;
    std::deque<std::function<void()>> items_;
    std::vector<std::thread> bgthreads_;
    bool exit_ = false;
};

} // namespace disaggregated_memory
