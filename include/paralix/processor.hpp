#pragma once
#include "function.hpp"
#include "execution.hpp"
#include "input_feed.hpp"
#include "backend/borrowed.hpp"

namespace paralix {
// One admission and completion path for every team.
template<class Backend, class Read, class... Operations>
void process(const Backend& backend, Execution& run, Read read, Operations... operations) {
    using Pointer = decltype(read(std::size_t{}));
    DataPool<std::deque<std::pair<std::size_t, Pointer>>> inputs;
    InputFeed<Pointer> feed(true, [&](std::size_t i) -> std::optional<Pointer> {
        auto row = read(i);
        if (!row) return {};
        return std::move(row);
    });
    auto start = [&](std::size_t width) {
        auto limits = FlowLimits::resolve(width, backend.pull_batch_size, backend.pull_threshold);
        run.start(width);
        feed.start(run, inputs, limits, {}, true);
    };
    auto take = [&]{ return feed.take(run, inputs, [](auto& item){ return item.first; }); };
    try {
        run.validate();
        FlowLimits::resolve(1, backend.pull_batch_size, backend.pull_threshold);
        bool inlined;
        auto release = acquire_team(backend, inlined, run);
        try {
            if (feed.prime()) {
                detail::run_acquired(backend, run, inlined, start, bind_member(backend, run, take, operations...));
                run.verify(inputs);
            }
        } catch (...) { run.stop({std::current_exception(), {}}); }
        feed.finish();
    } catch (...) { run.stop({std::current_exception(), {}}); }
    run.rethrow();
}

namespace detail {
template<class Inputs>
constexpr bool owns_rows = !std::is_lvalue_reference_v<Inputs> &&
    !std::is_const_v<std::remove_reference_t<Inputs>> && !std::ranges::view<std::remove_cvref_t<Inputs>> &&
    !std::ranges::borrowed_range<Inputs>;
template<class Inputs>
constexpr bool borrow_rows = !owns_rows<Inputs> && std::ranges::forward_range<Inputs> &&
    std::is_lvalue_reference_v<std::ranges::range_reference_t<Inputs>>;
template<class Inputs>
using RowArgument = std::conditional_t<borrow_rows<Inputs>, std::ranges::range_reference_t<Inputs>,
                                       std::ranges::range_value_t<Inputs>&&>;
}

namespace backend {
template<class B, class F> auto bind_function(const B& b, F&& fn) {
    if constexpr (requires { b.identity; }) detail::LocalAccess::attach(b);
    return std::move(fn);
}

// Binding adapters select how local objects are accessed or transported.
// Every adapter enters process() exactly once.
template<class B, class Fn, class Read, class Consume, class Receive, class Return>
void execute_rows(const B& b, Execution& run, Fn&, Read& read, Consume& call,
                  Receive&, std::type_identity<Return>) {
    process(b, run, read, [&](auto& item){
        call(item.first, *item.second, detail::native_failure);
    });
}
} // namespace backend

template<class Function, class Backend = backend::Serial>
class Processor {
    Backend backend_;
    using Binding = decltype(bind_function(std::declval<Backend&>(), std::declval<Function>()));
    Binding function_;
    Function& function() {
        if constexpr (std::same_as<Binding, Function>) return function_;
        else return *function_;
    }
    template<class Inputs> using Return = decltype(detail::invoke_bound(std::declval<Function&>(),
                                                    std::declval<detail::RowArgument<Inputs>>()));
    template<class Inputs, class Receive>
    void execute(Inputs&& inputs, Receive receive,
                 std::optional<detail::ResultBuffer<Return<Inputs>>>* results = nullptr) {
        using Row = std::ranges::range_value_t<Inputs>;
        using Ref = std::ranges::range_reference_t<Inputs>;
        constexpr bool borrow = detail::borrow_rows<Inputs>;
        using Stored = std::conditional_t<borrow, std::reference_wrapper<std::remove_reference_t<Ref>>, Row>;
        Execution run(fail_fast, timeout);
        run.notify_stop = on_stop;
        run.on_timing = on_timing;
        std::optional<std::ranges::iterator_t<Inputs>> cursor;
        std::optional<std::size_t> size;
        auto read = [&](std::size_t i) -> std::unique_ptr<Stored> {
            if (!cursor) {
                // Even size() may read a user range. The first probe runs
                // under the team's lease, before the supply thread exists.
                if (results) {
                    if constexpr (std::ranges::sized_range<Inputs>) size = std::ranges::size(inputs);
                    results->emplace(size);
                }
                cursor.emplace(std::ranges::begin(inputs));
            } else ++*cursor;
            if (*cursor == std::ranges::end(inputs)) {
                if (size && i != *size) throw std::invalid_argument("Input shorter than declared length");
                return {};
            }
            auto row = [&] {
                if constexpr (detail::owns_rows<Inputs>) return std::make_unique<Stored>(std::ranges::iter_move(*cursor));
                else return std::make_unique<Stored>(**cursor);
            }();
            if constexpr (detail::runtime_binding<Function>) {
                if constexpr (borrow) function().validate(row->get());
                else function().validate(*row);
            }
            if (results) results->value().prepare(i);
            return row;
        };
        auto consume = [&](std::size_t i, Stored& row, auto failure) {
            auto invoke = [&]() -> decltype(auto) {
                if constexpr (borrow) return detail::invoke_bound(function(), row.get());
                else return detail::invoke_bound(function(), std::move(row));
            };
            invoke_one(run, i, invoke, [&](auto tag, auto&&... value){
                receive(i, tag, std::forward<decltype(value)>(value)...);
            }, failure);
        };
        using Result = std::type_identity<Return<Inputs>>;
        execute_rows(backend_, run, function(), read, consume, receive, Result{});
    }
public:
    bool fail_fast = false;
    std::optional<double> timeout;
    std::function<void(const Stop&)> on_stop;
    std::function<void(std::size_t, std::uint64_t)> on_timing;
    explicit Processor(Function function, Backend backend = {})
        : backend_(std::move(backend)), function_(bind_function(backend_, std::move(function))) {}
    template<std::ranges::input_range Inputs, class Receive>
    void for_each(Inputs&& inputs, Receive receive) {
        execute(std::forward<Inputs>(inputs), [&](auto i, auto tag, auto&&... value){
            receive(i, FunctionResult<Return<Inputs>>(tag, std::forward<decltype(value)>(value)...));
        });
    }
    template<std::ranges::input_range Inputs>
    auto operator()(Inputs&& inputs) {
        std::optional<detail::ResultBuffer<Return<Inputs>>> results;
        execute(std::forward<Inputs>(inputs),
            [&]<std::size_t N>(auto i, std::in_place_index_t<N>, auto&&... value){
                (*results)[i].template emplace<N>(std::forward<decltype(value)>(value)...);
            }, &results);
        return results->finish();
    }
};
} // namespace paralix
