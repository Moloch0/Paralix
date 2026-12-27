#pragma once
#include "invocation.hpp"
#include "result.hpp"
#include <string_view>
#include <unordered_map>

namespace paralix {
// A prepared table is immutable. Copying a binding retains the original
// callable (including its instance), even across later registrations.
template<class... Signature> class FunctionModule;
template<class Signature> class Runtime;
template<class Signature> struct FunctionCall;
namespace detail {
template<class F, class Row> decltype(auto) invoke_bound(F&, Row&&);
}

template<class R, class Row>
class Runtime<R(Row)> {
public:
    using Invoker = std::function<R(Row)>;
    struct Function {
        std::string name;
        std::shared_ptr<const Invoker> invoke;
    };
    struct Table {
        std::vector<Function> functions;
        std::unordered_map<std::string, std::size_t> indices;
    };
private:
    std::shared_ptr<const Table> entries_;
    friend class FunctionModule<R(Row)>;
    explicit Runtime(std::shared_ptr<const Table> entries) : entries_(std::move(entries)) {}
public:
    const void* identity() const noexcept { return entries_.get(); }
    std::size_t size() const noexcept { return entries_->functions.size(); }
    std::size_t index(const std::string& name) const { return entries_->indices.at(name); }
    const Invoker& entry(std::size_t f) const { return *entries_->functions.at(f).invoke; }
    FunctionCall<R(Row)> call(std::size_t f, Row args) const {
        if (f >= entries_->functions.size()) throw std::out_of_range("Invalid function index");
        return {entries_, f, std::forward<Row>(args)};
    }
    void validate(const FunctionCall<R(Row)>& call) const {
        if (entries_ != call.table || call.f >= entries_->functions.size())
            throw std::invalid_argument("Foreign or invalid function binding");
    }
private:
    template<class F, class Args> friend decltype(auto) detail::invoke_bound(F&, Args&&);
    R invoke_bound(auto&& call) const {
        return (*entries_->functions[call.f].invoke)(std::forward<decltype(call)>(call).args);
    }
public:
    R operator()(auto&& call) const {
        validate(call);
        return invoke_bound(std::forward<decltype(call)>(call));
    }
};

namespace detail {
// Only a framework binding participates in admission. Never probe arbitrary
// user callables for methods with reserved-looking names.
template<class F> inline constexpr bool runtime_binding = false;
template<class S> inline constexpr bool runtime_binding<Runtime<S>> = true;
template<class F, class Row>
decltype(auto) invoke_bound(F& fn, Row&& row) {
    if constexpr (runtime_binding<std::remove_cvref_t<F>>) return fn.invoke_bound(std::forward<Row>(row));
    else return invoke_row(fn, std::forward<Row>(row));
}
}

template<class R, class Row>
struct FunctionCall<R(Row)> {
    const std::shared_ptr<const typename Runtime<R(Row)>::Table> table;
    const std::size_t f;
    Row args;
};

template<class R, class Row>
class FunctionModule<R(Row)> {
    using Bound = Runtime<R(Row)>;
    using Table = typename Bound::Table;
    std::shared_ptr<Table> entries_ = std::make_shared<Table>();
public:
    std::size_t add(std::string name, auto&& function) {
        if (name.empty() || entries_->indices.contains(name))
            throw std::invalid_argument("Invalid or duplicate function name");
        auto entry = std::make_shared<typename Bound::Invoker>(std::forward<decltype(function)>(function));
        if (!*entry) throw std::invalid_argument("Empty function");
        if (!entries_.unique()) entries_ = std::make_shared<Table>(*entries_);
        const auto f = entries_->functions.size();
        entries_->functions.push_back({name, std::move(entry)});
        try { entries_->indices.emplace(std::move(name), f); }
        catch (...) { entries_->functions.pop_back(); throw; }
        return f;
    }
    Bound prepare() const { return Bound(entries_); }
};

// A heterogeneous module uses a tagged argument tuple and result alternative
// per signature. It prepares the same immutable table as the one-signature
// form. No language runtime or serialization is involved for native entries.
namespace detail {
template<class R, class... A> auto parameters(R (*)(A...)) -> std::tuple<A...>;
template<class S> using Parameters = decltype(parameters(static_cast<S*>(nullptr)));
template<class R, class... A> auto returned(R (*)(A...)) ->
    std::conditional_t<std::is_void_v<R>, std::monostate, std::remove_cvref_t<R>>;
template<class S> using Returned = decltype(returned(static_cast<S*>(nullptr)));
}
template<class First, class Second, class... More>
class FunctionModule<First, Second, More...> {
    using Signatures = std::tuple<First*, Second*, More*...>;
public:
    using Arguments = std::variant<detail::Parameters<First>, detail::Parameters<Second>, detail::Parameters<More>...>;
    using Value = std::variant<detail::Returned<First>, detail::Returned<Second>, detail::Returned<More>...>;
private:
    FunctionModule<Value(Arguments)> entries_;
public:
    template<std::size_t N>
    std::size_t add(std::string name, auto&& fn) {
        using Signature = std::remove_pointer_t<std::tuple_element_t<N, Signatures>>;
        std::function<Signature> bound(std::forward<decltype(fn)>(fn));
        if (!bound) throw std::invalid_argument("Empty function");
        return entries_.add(std::move(name), [fn = std::move(bound)](Arguments args) -> Value {
            auto&& row = std::get<N>(std::move(args));
            if constexpr (std::is_void_v<decltype(std::apply(fn, std::move(row)))>) {
                std::apply(fn, std::move(row));
                return Value(std::in_place_index<N>);
            } else return Value(std::in_place_index<N>, std::apply(fn, std::move(row)));
        });
    }
    auto prepare() const { return entries_.prepare(); }
};
} // namespace paralix
