#pragma once
#include "paralix/backend/state.hpp"
#include "paralix/backend/team.hpp"
#include <concepts>
#include <memory>
#include <optional>
#include <tuple>
#include <variant>

namespace paralix::detail {
struct LocalAccess;
// Preserve the sign until validation. A conversion straight to size_t would
// quietly turn negative capacities into effectively unlimited prefetch.
class FlowValue {
    std::size_t value_;
    bool negative_;
public:
    template<std::integral T> requires (!std::same_as<T, bool> && sizeof(T) <= sizeof(std::size_t))
    constexpr FlowValue(T value) : value_(std::size_t(value)), negative_(value < 0) {}
    constexpr bool operator==(const FlowValue&) const = default;
    constexpr operator std::size_t() const {
        if (negative_) throw std::invalid_argument("Negative flow limit");
        return value_;
    }
};
template<class Config>
struct LocalState : BackendState {
    std::optional<Config> config;
    void verify(Config fields) {
        if (config && *config != fields)
            throw std::invalid_argument("Conflicting configuration for shared backend");
        if (!config) config = fields;
    }
};
template<class Config>
struct NativeState : LocalState<Config> {
    std::unique_ptr<NativeTeam> team;
};

// Preserve aggregate initialization and designated fields without exposing
// the control block or a pointer to the live team through the public handle.
template<class State>
class LocalIdentity {
    std::shared_ptr<State> state_ = std::make_shared<State>();
    friend struct LocalAccess;
};
} // namespace paralix::detail

namespace paralix::backend {
using FlowFields = std::tuple<std::optional<detail::FlowValue>, std::optional<detail::FlowValue>>;
struct Serial {
    std::optional<detail::FlowValue> pull_batch_size = {};
    std::optional<detail::FlowValue> pull_threshold = {};
    detail::LocalIdentity<detail::LocalState<FlowFields>> identity{};
    bool hold_gil = false;
};
// Keep the identity before flow settings so callers name those fields explicitly.
struct Native {
    enum class Nested { inline_current, reject };
    std::size_t parallelism = 0;
    Nested nested = Nested::inline_current;
    detail::LocalIdentity<detail::NativeState<std::tuple<std::size_t, Nested, FlowFields>>> identity{};
    std::optional<detail::FlowValue> pull_batch_size = {};
    std::optional<detail::FlowValue> pull_threshold = {};
    bool hold_gil = false;
};
struct OpenMP {
    std::size_t parallelism = 0;
    detail::LocalIdentity<detail::LocalState<std::tuple<std::size_t, FlowFields>>> identity{};
    std::optional<detail::FlowValue> pull_batch_size = {};
    std::optional<detail::FlowValue> pull_threshold = {};
    bool hold_gil = false;
};

// A copy borrows the Worker team's identity. Only the host selects and closes it.
class Local {
    friend struct detail::LocalAccess;
    std::variant<Native, OpenMP> backend_;
    explicit Local(auto backend) : backend_(std::move(backend)) {}
public:
    std::size_t parallelism() const {
        return std::visit([](const auto& b) { return b.parallelism; }, backend_);
    }
};
} // namespace paralix::backend

namespace paralix::detail {
struct LocalAccess {
    template<class B>
    static auto fields(const B& b) {
        backend::FlowFields flow{b.pull_batch_size, b.pull_threshold};
        if constexpr (std::same_as<B, backend::Serial>) return flow;
        else if constexpr (std::same_as<B, backend::Native>) return std::tuple{b.parallelism, b.nested, flow};
        else return std::tuple{b.parallelism, flow};
    }
    static auto handle(const auto& backend) { return backend::Local(backend); }
    static auto& state(const auto& b) {
        if (!b.identity.state_) throw std::logic_error("Invalid backend handle");
        return *b.identity.state_;
    }
    static void attach(const auto& b) {
        auto& s = state(b);
        s.add([&]{ s.verify(fields(b)); });
    }
    static void close(const auto& b) {
        auto& s = state(b);
        if (!s.close()) return;
        if constexpr (requires { s.team; }) s.team.reset();
    }
    static decltype(auto) visit(const backend::Local& local, auto&& fn) {
        return std::visit(std::forward<decltype(fn)>(fn), local.backend_);
    }
};
} // namespace paralix::detail

#include "custom.hpp"
#include "../scope.hpp"
#include <climits>
#ifdef _OPENMP
#include <omp.h>
#ifdef __linux__
#include <sched.h>
#endif
#endif
namespace paralix {
class Execution;
namespace detail {
inline thread_local const void* current_native = nullptr;
}
template<class B>
auto& team_state(const B& b) {
    if constexpr (std::same_as<B, backend::Custom>) {
        if (!b.state || !b.parallelism || !b.run) throw std::invalid_argument("Invalid custom executor");
        return *b.state;
    } else return detail::LocalAccess::state(b);
}

template<class B>
auto acquire_team(const B& b, bool& inlined, Execution&) {
    inlined = false;
    if constexpr (std::same_as<B, backend::Native>) {
        if (!b.parallelism || b.parallelism > std::size_t(PTRDIFF_MAX)) throw std::invalid_argument("Invalid Native width");
        if (detail::current_native) {
            if (b.nested == B::Nested::reject) throw std::logic_error("Team reentry");
            inlined = true;
        }
    } else if constexpr (std::same_as<B, backend::OpenMP>) {
#ifdef _OPENMP
        if (omp_get_level()) throw std::logic_error("Nested OpenMP execution rejected");
        if (b.parallelism > INT_MAX) throw std::invalid_argument("Invalid OpenMP width");
#else
        throw std::runtime_error("OpenMP is unavailable in this build");
#endif
    }
    auto& state = team_state(b);
    state.acquire(inlined, [&]{
        if constexpr (requires { b.identity; }) state.verify(detail::LocalAccess::fields(b));
    });
    return detail::ScopeExit([&state, inlined]{ if (!inlined) state.release(); });
}

// The caller keeps the lease until workers and stop notifications have left.
template<class Backend, class Start, class Work, class Report>
void run_team(const Backend& config, Execution&, bool inlined, Start start, Work& work, Report report) {
    constexpr bool custom = std::same_as<Backend, backend::Custom>;
    constexpr bool native = std::same_as<Backend, backend::Native>;
    auto& state = team_state(config);
    auto member = [&]() noexcept {
        const auto previous = detail::current_native;
        if constexpr (native) detail::current_native = &state;
        detail::ScopeExit restore([&]{ detail::current_native = previous; });
        try { work(); } catch (...) { report(std::current_exception()); }
    };
    if constexpr (custom) {
        start(config.parallelism);
        config.run(member, report);
    } else if constexpr (std::same_as<Backend, backend::Serial>) {
        start(1);
        member();
    } else if constexpr (native) {
        auto width = inlined ? 1 : config.parallelism;
        if (width == 1) { start(1); return member(); }
        if (!state.team) state.team = std::make_unique<detail::NativeTeam>(width);
        start(width);
        state.team->run(member);
    } else {
#ifdef _OPENMP
        int width = config.parallelism ? int(config.parallelism) : omp_get_max_threads();
#ifdef __linux__
        cpu_set_t mask;
        if (!config.parallelism && !sched_getaffinity(0, sizeof(mask), &mask) && CPU_COUNT(&mask))
            width = std::min(width, CPU_COUNT(&mask));
#endif
        bool ready = false;
        #pragma omp parallel num_threads(width)
        {
            #pragma omp single
            {
                try { start(std::size_t(omp_get_num_threads())); ready = true; }
                catch (...) { report(std::current_exception()); }
            }
            if (ready) member();
        }
#else
        throw std::runtime_error("OpenMP is unavailable in this build");
#endif
    }
}
} // namespace paralix
