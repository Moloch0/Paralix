#pragma once
#include <algorithm>
#include <cstddef>
#include <deque>
#include <limits>
#include <iterator>
#include <map>
#include <optional>
#include <stdexcept>
#include <type_traits>
#include <utility>
#include <vector>

namespace paralix {
struct FlowLimits {
    std::size_t batch, threshold;
    static FlowLimits resolve(std::size_t width, std::optional<std::size_t> k = {},
                              std::optional<std::size_t> l = {}) {
        const auto max = std::numeric_limits<std::size_t>::max();
        const auto batch = k.value_or(width), threshold = l.value_or(batch / 10);
        if (!width || !batch || threshold > max - batch) throw std::invalid_argument("Invalid input limits");
        return {batch, threshold};
    }
    std::size_t capacity() const noexcept { return batch + threshold; }
    std::size_t grant(std::size_t queued, bool demand = false, bool prefetch = true) const noexcept {
        if (queued >= capacity() || (!demand && (!prefetch || queued > threshold))) return 0;
        return std::min(batch, capacity() - queued);
    }
};

// Storage determines selection. Its owner synchronizes admission and removal
// with claims (Execution) or transfers (the distributed scheduler).
// A host may own the close flag beyond the lifetime of the inventory.
// Borrow it read-only so only the host can close and notify its readers.
template<class Storage, class Closed = bool> class DataPool {
    Storage items_;
    Closed closed_;
    static constexpr bool indexed = requires { typename Storage::mapped_type; };
    auto remove() {
        if constexpr (indexed) return items_.extract(items_.begin());
        else {
            auto item = std::move(items_.front());
            if constexpr (requires { items_.pop_front(); }) items_.pop_front();
            else items_.pop();
            return item;
        }
    }
public:
    DataPool() requires std::is_same_v<Closed, bool> : closed_(false) {}
    explicit DataPool(Storage storage) requires std::is_same_v<Closed, bool>
        : items_(std::move(storage)), closed_(false) {}
    template<class Flag> explicit DataPool(Flag& flag) requires std::is_same_v<Closed, const Flag&>
        : closed_(flag) {}
    bool empty() const noexcept { return items_.empty(); }
    bool closed() const noexcept { return closed_; }
    bool exhausted() const noexcept { return closed_ && empty(); }
    std::size_t size() const noexcept { return items_.size(); }
    void close() noexcept requires std::is_same_v<Closed, bool> { closed_ = true; }
    void put(std::size_t i, auto&& value) {
        if (closed_) throw std::logic_error("Input already closed");
        if constexpr (indexed) {
            if (!empty() && i <= items_.rbegin()->first) throw std::logic_error("Unordered input");
            items_.emplace_hint(items_.end(), i, std::forward<decltype(value)>(value));
        } else if constexpr (requires { items_.emplace_back(i, std::move(value)); }) {
            items_.emplace_back(i, std::forward<decltype(value)>(value));
        } else items_.emplace(i, std::forward<decltype(value)>(value));
    }
    const auto& front() const requires indexed { return *items_.begin(); }
    auto take() {
        std::optional<decltype(remove())> item;
        if (!empty()) item.emplace(remove());
        return item;
    }
    auto take(std::size_t n) {
        std::vector<decltype(remove())> batch;
        batch.reserve(std::min(n, size()));
        while (n-- && !empty()) batch.push_back(remove());
        return batch;
    }
    bool withdraw(std::size_t i) requires indexed { return items_.erase(i) != 0; }
    // The prefix belongs to immediate local demand. A rejected item stays put.
    void take_extra(std::size_t prefix, std::size_t n, auto accept) requires indexed {
        if (prefix >= size()) return;
        auto it = std::next(items_.begin(), prefix);
        while (n && it != items_.end() && accept(it->first, it->second)) {
            it = items_.erase(it);
            --n;
        }
    }
};
} // namespace paralix
