#pragma once
#include "cpp.hpp"
#include "../execution.hpp"
#include "../function.hpp"

namespace paralix {
// A remote take and receive use the same loop in the destination process.
template<class Take, class Execute>
void consume(Take&& take, Execute&& execute) {
    while (auto item = take()) execute(*item);
}

namespace backend {
// Bind once per team. A local member borrows its inventory directly.
template<class B, class Take, class Execute>
auto bind_member(const B&, Execution&, Take& take, Execute& execute) {
    return [&]{ consume(take, execute); };
}
} // namespace backend

namespace detail {
template<class Backend, class Ready, class Member>
void run_acquired(const Backend& backend, Execution& run, bool inlined,
                    Ready ready, Member member) {
    auto fail = [&](std::exception_ptr error) {
        if (!error) error = std::make_exception_ptr(std::runtime_error("Worker lost"));
        run.stop({error, {}});
    };
    detail::ScopeExit finish([&]{ run.finish(); });
    try {
        run_team(backend, run, inlined, ready, member, fail);
    } catch (...) { fail(std::current_exception()); }
}

// A bad selector is an inventory error. Resolve it before entering invoke_one.
template<class Fn, std::integral Index>
std::size_t check_entry(const Fn& fn, Index f) {
    std::size_t count = 1;
    if constexpr (runtime_binding<std::remove_cvref_t<Fn>>) count = fn.size();
    if (f < 0 || static_cast<std::size_t>(f) >= count) throw std::out_of_range("Invalid function index");
    return static_cast<std::size_t>(f);
}

template<class Fn, class Row>
decltype(auto) invoke_entry(Fn& fn, std::size_t f, Row&& row) {
    if constexpr (runtime_binding<std::remove_cvref_t<Fn>>) return fn.entry(f)(std::forward<Row>(row));
    else return invoke_row(fn, std::forward<Row>(row));
}

template<class Fn, class Item>
using BorrowedReturn = decltype(invoke_entry(std::declval<Fn&>(), 0, std::get<2>(std::declval<Item&&>())));

inline auto native_failure(std::exception_ptr e) {
    return Failure{exception_message(e), {}, false};
}

template<class Fn, class Item, class Receive, class Classify>
void execute_borrowed(Execution& run, Fn& fn, Item& item, Receive& receive, bool measure, Classify classify) {
    auto& [i, key, row] = item;
    auto begin = [&]{ return run.begin(i); };
    try {
        if constexpr (!std::integral<std::remove_cvref_t<decltype(key)>>) {
            // A pre-resolved host binding already returns FunctionResult.
            invoke_one(measure, []{}, begin, [&]{ return fn(key, std::move(row)); }, nullptr,
                [&](auto ns, std::exception_ptr, auto, auto&& result) {
                    run.completed(i);
                    run.publish_result(i, std::move(result), ns, receive);
                });
        } else {
            auto f = check_entry(fn, key);
            auto call = [&]() -> decltype(auto) { return invoke_entry(fn, f, std::get<2>(std::move(item))); };
            using Result = FunctionResult<decltype(call())>;
            invoke_one(measure, []{}, begin, call, classify,
                [&](auto ns, std::exception_ptr error, auto tag, auto&&... value) {
                    run.completed(i);
                    run.publish_result(i, Result(tag, std::forward<decltype(value)>(value)...), ns, receive, error);
                });
        }
    } catch (...) { run.stop({std::current_exception(), i}); }
}
} // namespace detail

namespace backend {
template<class B, class Runtime, class Take, class Receive>
auto bind_member(const B& pool, Execution& run, Runtime& runtime, Take& take, Receive& receive, bool measure) {
    return [&, measure] {
        auto execute = [&](auto& item, auto classify) {
            detail::execute_borrowed(run, runtime, item, receive, measure, classify);
        };
        if constexpr (requires { consume_typed(pool, runtime, take, execute); })
            consume_typed(pool, runtime, take, execute);
        else consume(take, [&](auto& item){ execute(item, detail::native_failure); });
    };
}
} // namespace backend

template<class Backend, class Runtime, class Take, class Receive, class Ready>
void serve_acquired(const Backend& backend, Execution& run, bool inlined, Runtime&& runtime,
                    Take&& take, Receive&& receive, Ready&& ready, bool measure = false) {
    auto serve = [&]{
        detail::run_acquired(backend, run, inlined, std::ref(ready),
            bind_member(backend, run, runtime, take, receive, measure || bool(run.on_timing)));
    };
    if constexpr (requires { release_caller(backend, serve); }) release_caller(backend, serve);
    else serve();
}

template<class Backend, class Runtime, class Take, class Receive, class Ready>
void serve(const Backend& backend, Execution& run, Runtime&& runtime, Take&& take,
           Receive&& receive, Ready&& ready, bool measure = false) {
    bool inlined;
    auto release = acquire_team(backend, inlined, run);
    serve_acquired(backend, run, inlined, runtime, take, receive, ready, measure);
}
} // namespace paralix
