#pragma once
#include <cstddef>
#include <exception>
#include <string>
#include <type_traits>
#include <variant>
#include <vector>
#include <deque>
#include <mutex>
#include <optional>
#include <stdexcept>

namespace paralix {
struct Failure {
    std::string message;
    std::string trace;
    bool fatal = false;
};
template<class R> using FunctionResult = std::variant<
    std::conditional_t<std::is_void_v<R>, std::monostate, std::remove_cvref_t<R>>, Failure>;
namespace detail {
inline std::string exception_message(const std::exception_ptr& error) {
    try { std::rethrow_exception(error); }
    catch (const std::exception& e) { return e.what(); }
    catch (...) { return "Non-standard exception"; }
}

template<class R, class Error = Failure>
auto result_slots(std::size_t count) {
    using V = std::conditional_t<std::is_void_v<R>, std::monostate, std::remove_cvref_t<R>>;
    std::vector<std::variant<V, Error>> slots;
    slots.reserve(count);
    for (std::size_t i = 0; i < count; ++i) slots.emplace_back(std::in_place_index<1>);
    return slots;
}

// deque growth preserves references. Only lookup and growth touch the directory;
// workers construct values in independent slots after leaving the lock.
template<class R, class Error = Failure> class ResultBuffer {
    using Vector = decltype(result_slots<R, Error>(0));
    using Slot = typename Vector::value_type;
    Vector fixed_;
    std::deque<Slot> growing_;
    std::mutex mutex_;
    bool known_;
public:
    explicit ResultBuffer(std::optional<std::size_t> size)
        : fixed_(result_slots<R, Error>(size.value_or(0))), known_(size.has_value()) {}
    void prepare(std::size_t index) {
        if (known_) {
            if (index >= fixed_.size()) throw std::invalid_argument("Input exceeds declared length");
            return;
        }
        std::lock_guard lock(mutex_);
        growing_.emplace_back(std::in_place_index<1>);
    }
    Slot& operator[](std::size_t index) {
        if (known_) return fixed_[index];
        std::lock_guard lock(mutex_);
        return growing_[index];
    }
    Vector finish() {
        if (!known_) {
            fixed_.reserve(growing_.size());
            while (!growing_.empty()) {
                fixed_.push_back(std::move(growing_.front()));
                growing_.pop_front();
            }
        }
        return std::move(fixed_);
    }
};
}
} // namespace paralix
