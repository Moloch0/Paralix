#pragma once
#include <condition_variable>
#include <cstddef>
#include <exception>
#include <functional>
#include <mutex>
#include <thread>
#include <vector>

namespace paralix::detail {
// The caller participates alongside the resident helpers.
class NativeTeam {
    std::mutex mutex_;
    std::condition_variable ready_, idle_;
    bool stopping_ = false;
    std::size_t generation_ = 0, outstanding_ = 0;
    std::function<void()> task_;
    std::vector<std::thread> helpers_;

    void serve() noexcept {
        std::size_t seen = 0;
        std::unique_lock lock(mutex_);
        for (;;) {
            ready_.wait(lock, [&] { return stopping_ || generation_ != seen; });
            if (stopping_) return;
            seen = generation_;
            lock.unlock();
            task_();
            lock.lock();
            if (--outstanding_ == 0) idle_.notify_one();
        }
    }
    void shutdown() noexcept {
        {
            std::lock_guard lock(mutex_);
            stopping_ = true;
        }
        ready_.notify_all();
        for (auto& thread : helpers_) thread.join();
    }
public:
    explicit NativeTeam(std::size_t width) {
        helpers_.reserve(width - 1);
        try {
            for (std::size_t r = 1; r < width; ++r)
                helpers_.emplace_back([this] { serve(); });
        } catch (...) {
            shutdown();
            throw;
        }
    }
    ~NativeTeam() { shutdown(); }

    void run(auto& worker) {
        // The per-call worker is noexcept. Its captures stay alive until all
        // helpers have left the call, including on stop or timeout.
        std::unique_lock lock(mutex_);
        task_ = std::ref(worker);
        outstanding_ = helpers_.size();
        ++generation_;
        lock.unlock();
        ready_.notify_all();
        worker();
        lock.lock();
        idle_.wait(lock, [&] { return !outstanding_; });
        task_ = {};
    }
};
} // namespace paralix::detail
