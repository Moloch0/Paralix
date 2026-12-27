#pragma once
#include "data_pool.hpp"
#include "execution.hpp"

namespace paralix {
// One reader per source. A credit covers reading, preparing the destination
// and publishing the item. A blocked read never holds the execution lock.
template<class Value> class InputFeed {
    using Read = std::function<std::optional<Value>(std::size_t)>;
    Read read_;
    std::function<void()> interrupt_;
    std::function<void(std::size_t)> prepare_;
    const bool asynchronous_;
    std::optional<Value> first_;
    std::optional<std::size_t>* total_ = nullptr;
    FlowLimits limits_{};
    std::size_t accepted_ = 0;
    std::thread reader_;
    std::mutex cursor_; // Only synchronous callers can share the reader.

    bool admit(Execution& run, auto& pool, std::optional<Value> value) {
        if (run.stopped) return false;
        if (!value) {
            run.update([&]{
                if (total_) {
                    if (*total_ && **total_ != accepted_) throw std::invalid_argument("Input length changed");
                    *total_ = accepted_;
                }
                pool.close();
            });
            return false;
        }
        if (accepted_ == SIZE_MAX) throw std::length_error("Too many inputs");
        if (prepare_) prepare_(accepted_);
        return run.update([&]{
            pool.put(accepted_, std::move(*value));
            ++accepted_;
        });
    }
    bool read_batch(Execution& run, auto& pool, std::size_t remaining) {
        while (remaining--) {
            if (run.stopped || !admit(run, pool, read_(accepted_))) return false;
        }
        return true;
    }
    void produce(Execution& run, auto& pool, bool demand_first) noexcept {
        try {
            std::size_t consumed = 0, remaining = limits_.batch - 1;
            while (read_batch(run, pool, remaining)) {
                if (!run.await([&]{
                    const auto q = pool.size();
                    remaining = limits_.grant(q, demand_first && run.demand(q),
                                               !demand_first || accepted_ - q > consumed);
                    if (remaining) consumed = accepted_ - q;
                    return remaining != 0;
                })) return;
            }
        } catch (...) { run.stop({std::current_exception(), {}}); }
    }
public:
    InputFeed(bool asynchronous, Read read, std::function<void()> interrupt = {})
        : read_(std::move(read)), interrupt_(std::move(interrupt)), asynchronous_(asynchronous) {}
    bool prime(std::optional<std::size_t>* total = nullptr) {
        total_ = total;
        first_ = read_(0);
        if (total && *total && first_.has_value() != (**total != 0))
            throw std::invalid_argument("Input length changed");
        if (!first_ && total) *total = 0;
        return first_.has_value();
    }
    void start(Execution& run, auto& pool, FlowLimits limits,
               std::function<void(std::size_t)> prepare = {}, bool demand_first = false) {
        limits_ = limits;
        prepare_ = std::move(prepare);
        if (asynchronous_ && admit(run, pool, std::move(first_))) {
            first_.reset();
            reader_ = std::thread([&, demand_first]{ produce(run, pool, demand_first); });
        }
    }
    // A synchronous range fills one grant before the next selection. Its
    // caller is either the sole remote driver or a member holding cursor_.
    void refill(Execution& run, auto& pool) {
        if (asynchronous_) return;
        if (first_) {
            if (!admit(run, pool, std::move(first_))) return;
            first_.reset();
            read_batch(run, pool, limits_.batch - 1);
            return;
        }
        auto grant = run.inspect([&]{ return pool.closed() ? 0 : limits_.grant(pool.size()); });
        read_batch(run, pool, grant);
    }
    template<class Pool, class Index = std::identity>
    auto take(Execution& run, Pool& pool, Index index = {}) {
        if (asynchronous_) return run.take(pool, index);
        std::lock_guard guard(cursor_);
        try {
            refill(run, pool);
            return run.take(pool, index);
        } catch (...) {
            // A failed read may already have advanced the source. Stop before
            // another consumer can reuse its still-uncommitted position.
            run.stop({std::current_exception(), {}});
            return decltype(run.take(pool, index)){};
        }
    }
    bool asynchronous() const noexcept { return asynchronous_; }
    void cancel() noexcept { if (interrupt_) try { interrupt_(); } catch (...) {} }
    void finish() noexcept { if (reader_.joinable()) reader_.join(); }
    ~InputFeed() { finish(); }
};
} // namespace paralix
