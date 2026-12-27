#pragma once

#include <concepts>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <stdexcept>
#include <string>
#include <type_traits>
#include <utility>

namespace paralix::detail {

template <typename Function>
class ScopeExit {
public:
    explicit ScopeExit(Function function) noexcept(
        std::is_nothrow_move_constructible_v<Function>)
        : function_(std::move(function)) {}

    ScopeExit(const ScopeExit&) = delete;
    ScopeExit& operator=(const ScopeExit&) = delete;

    ~ScopeExit() noexcept {
        if (active_) function_();
    }

    void release() noexcept { active_ = false; }

private:
    Function function_;
    bool active_{true};
};

}  // namespace paralix::detail
