#pragma once
#include <concepts>
#include <exception>
#include <variant>
#include <functional>
#include <memory>
#include <ranges>
#include <stdexcept>
#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>

namespace paralix::detail {
template<class T> inline constexpr bool argument_tuple = false;
template<class... A> inline constexpr bool argument_tuple<std::tuple<A...>> = true;

template<std::size_t I, class Row>
decltype(auto) argument(Row&& row) {
    // T&& tuple members still refer to external objects.
    using Element = std::tuple_element_t<I, std::remove_cvref_t<Row>>;
    if constexpr (std::is_reference_v<Element>) return std::get<I>(row);
    else return std::get<I>(std::forward<Row>(row));
}

template<class F, class Row>
decltype(auto) invoke_row(F&& function, Row&& row) {
    if constexpr (argument_tuple<std::remove_cvref_t<Row>>)
        return [&]<std::size_t... I>(std::index_sequence<I...>) -> decltype(auto) {
            return std::invoke(std::forward<F>(function), argument<I>(std::forward<Row>(row))...);
        }(std::make_index_sequence<std::tuple_size_v<std::remove_cvref_t<Row>>>{});
    else
        return std::invoke(std::forward<F>(function), std::forward<Row>(row));
}

} // namespace paralix::detail

#include <chrono>
#include <optional>
#include <cstdint>
namespace paralix {
namespace detail {
using InvocationClock = std::chrono::steady_clock;
inline auto start_timing(bool measure) {
    return measure ? InvocationClock::now() : InvocationClock::time_point{};
}
inline std::uint64_t elapsed_ns(InvocationClock::time_point start) {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(InvocationClock::now() - start).count();
}
} // namespace detail
// Invocation ends before handing the result to the receiver. Keep a native
// value on the stack (including references and void); never retry delivery.
template<class Prepare, class Begin, class Invoke, class Failure, class Complete>
void invoke_one(bool measure, Prepare&& prepare, Begin&& begin, Invoke&& invoke,
                Failure&& failure, Complete&& complete) {
    const auto start = detail::start_timing(measure);
    auto elapsed = [&]() -> std::optional<std::uint64_t> {
        if (measure) return detail::elapsed_ns(start);
        return {};
    };
    bool outside_call = false;
    try {
        prepare();
        outside_call = true; // Permission and transport faults are resource errors.
        if (!begin()) return;
        outside_call = false;
        if constexpr (std::is_void_v<decltype(invoke())>) {
            invoke();
            outside_call = true;
            complete(elapsed(), std::exception_ptr{}, std::in_place_index<0>);
        } else {
            decltype(auto) value = invoke();
            outside_call = true;
            complete(elapsed(), std::exception_ptr{}, std::in_place_index<0>,
                     std::forward<decltype(value)>(value));
        }
    } catch (...) {
        if (outside_call) throw;
        if constexpr (std::same_as<std::remove_cvref_t<Failure>, std::nullptr_t>) throw;
        else {
            auto error = std::current_exception();
            auto payload = failure(error);
            complete(elapsed(), error, std::in_place_index<1>, std::move(payload));
        }
    }
}
} // namespace paralix
