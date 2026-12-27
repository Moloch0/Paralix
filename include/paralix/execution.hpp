#pragma once
#include "scope.hpp"
#include "invocation.hpp"
#include "result.hpp"
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <condition_variable>
#include <exception>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <system_error>
#include <thread>
#include <unordered_map>
#include <variant>

namespace paralix {
// An inline consumer owns its item on its stack. Only externally addressable
// items need a directory.
class InFlight {
    std::size_t width_ = 1;
    std::optional<std::size_t> count_;
public:
    struct Entry {
        bool delivering = false;
        // A local clock reading or the clock of the assigned process pipe.
        std::variant<std::monostate, double, double*> start;
    };
private:
    std::unordered_map<std::size_t, Entry> items_;
public:
    void width(std::size_t p, bool indexed = true) {
        if (!p || !empty()) throw std::logic_error("Invalid team width change");
        width_ = p;
        if (indexed) count_.reset(); else count_ = 0;
    }
    bool contains(std::size_t i) const { return items_.contains(i); }
    auto& at(std::size_t i) { return items_.at(i); }
    auto& entries() { return items_; }
    bool empty() const { return available() == width_; }
    std::size_t available() const { return width_ - count_.value_or(items_.size()); }
    std::size_t demand(std::size_t q) const { return available() > q ? available() - q : 0; }
    void claim(std::size_t i) {
        if (!available()) throw std::logic_error("No execution capacity");
        if (count_) ++*count_;
        else if (!items_.try_emplace(i).second) throw std::logic_error("Duplicate claim");
    }
    void reserve(std::size_t i) {
        if (count_) {
            if (!*count_) throw std::logic_error("No item to deliver");
        } else if (std::exchange(at(i).delivering, true)) throw std::logic_error("Duplicate delivery");
    }
    void release(std::size_t i) {
        if (count_) {
            if (!*count_) throw std::logic_error("Unknown in-flight item");
            --*count_;
            return;
        }
        if (!items_.erase(i)) throw std::logic_error("Unknown in-flight item");
    }
};

struct Stop {
    std::exception_ptr error;
    std::optional<std::size_t> index;
    bool task = false;
    bool timed_out = false;
    bool cancelled = false;
};

class Execution {
    using Clock = std::chrono::steady_clock;
    static double now() {
        return std::chrono::duration<double>(Clock::now().time_since_epoch()).count();
    }
    std::condition_variable timer_;
    std::jthread observer_;
    Stop cause_;
    void clear_deadline_locked(std::size_t i) {
        if (!timeout) return;
        auto& start = active.at(i).start;
        if (!start.index()) return;
        start = {};
        timer_.notify_one();
    }
    void observe(std::stop_token token) noexcept try {
        std::unique_lock lock(mutex);
        while (!token.stop_requested() && !stopped) {
            std::optional<double> delay;
            const auto current = now();
            for (auto& [i, item] : active.entries())
                if (review_deadline(lock, i, item, current, delay)) return;
            if (delay) timer_.wait_for(lock, std::chrono::duration<double>(*delay));
            else timer_.wait(lock);
        }
    } catch (...) { stop({std::current_exception(), {}}); }
    mutable std::mutex mutex;
    std::condition_variable changed;
    bool notifying_ = false;
    InFlight active;
    unsigned char* permission = nullptr;
public:
    std::atomic<bool> stopped{false};
    bool fail_fast;
    const std::optional<double> timeout;
    // commit_stop only updates host counters. No Python, waits or I/O here.
    std::function<void(const Stop&)> commit_stop, notify_stop;
    std::function<void(std::size_t, std::uint64_t)> on_timing;
    // Only the calling thread may have a host event loop (e.g. Python signals).
    std::function<void()> check_events;
    const std::thread::id caller = std::this_thread::get_id();
    bool handles_events() const { return check_events && std::this_thread::get_id() == caller; }
private:
    template<class Ready>
    void wait(std::unique_lock<std::mutex>& lock, Ready ready) {
        if (!handles_events()) return changed.wait(lock, ready);
        while (!changed.wait_for(lock, std::chrono::milliseconds(100), ready)) {
            lock.unlock();
            check_events();
            lock.lock();
        }
    }
public:
    // Runs at release, serialized with admission and stop. Only short host
    // bookkeeping (counts or a demand snapshot) belongs here.
    std::function<void(bool)> commit_result;
    // A transport can acknowledge the winning failure before general cancellation.
    std::function<void(std::size_t, Failure, std::optional<std::uint64_t>)> on_terminal;
    explicit Execution(bool fast = false, std::optional<double> seconds = {})
        : fail_fast(fast), timeout(seconds) {}
    // Restoration can refine the exception after the first notification.
    Stop cause() const { std::lock_guard lock(mutex); return cause_; }
    void validate() const {
        if (timeout && (!std::isfinite(*timeout) || *timeout <= 0))
            throw std::invalid_argument("Invalid timeout");
    }
    void start(std::size_t width, bool indexed = false) {
        validate();
        std::lock_guard lock(mutex);
        if (observer_.joinable()) throw std::logic_error("Deadline observer already running");
        active.width(width, indexed || timeout.has_value());
        if (timeout) observer_ = std::jthread([this](std::stop_token token) { observe(token); });
    }
    void finish() {
        if (observer_.joinable()) {
            { std::lock_guard lock(mutex); observer_.request_stop(); }
            timer_.notify_all();
            observer_.join();
        }
        std::unique_lock lock(mutex);
        changed.wait(lock, [&]{ return !notifying_; });
    }
    ~Execution() { finish(); }
private:
    bool stop_locked(Stop cause) noexcept {
        if (stopped) return false;
        cause_ = std::move(cause);
        if (permission) std::atomic_ref(*permission).store(1);
        if (commit_stop) try { commit_stop(cause_); } catch (...) {}
        stopped = true;
        changed.notify_all();
        timer_.notify_all();
        return true;
    }
    // Only the winner publishes a terminal receipt. Queue it before the
    // general notification so a transport failure cannot overtake the reply.
    template<class Terminal = std::nullptr_t>
    bool confirm(std::unique_lock<std::mutex>& lock, Stop reason, Terminal terminal = nullptr) noexcept {
        const bool first = stop_locked(std::move(reason));
        if (first) notifying_ = true;
        lock.unlock();
        if (!first) return false;
        if constexpr (!std::same_as<Terminal, std::nullptr_t>) try { terminal(); } catch (...) {}
        if (notify_stop) try { notify_stop(cause_); } catch (...) {}
        {
            std::lock_guard guard(mutex);
            notifying_ = false;
            changed.notify_all();
        }
        return true;
    }
public:
    // Only a winning receipt can replace its own summary after decoding.
    void restore(const std::exception_ptr& summary, std::exception_ptr original) {
        std::lock_guard guard(mutex);
        if (original && cause_.error == summary) cause_.error.swap(original);
    }
    template<class Commit = std::nullptr_t>
    bool stop(Stop reason, Commit commit = nullptr) {
        std::unique_lock lock(mutex);
        if constexpr (!std::same_as<Commit, std::nullptr_t>) if (!stopped) commit();
        return confirm(lock, std::move(reason));
    }
    void rethrow() const { if (auto error = cause().error) std::rethrow_exception(error); }
    // These projections are valid inside the callbacks below, under this
    // execution's lock. No inventory owner needs to access the directory.
    bool idle() const { return active.empty(); }
    std::size_t available() const { return active.available(); }
    std::size_t demand(std::size_t q) const { return active.demand(q); }
    auto inspect(auto read) const {
        std::lock_guard lock(mutex);
        return read();
    }
    bool update(auto apply) {
        std::lock_guard lock(mutex);
        if (stopped) return false;
        apply();
        changed.notify_all();
        return true;
    }
    bool await(auto ready) {
        std::unique_lock lock(mutex);
        wait(lock, [&]{ return stopped || ready(); });
        return !stopped;
    }
    void verify(const auto& pool) const {
        std::lock_guard lock(mutex);
        if (!stopped && (!pool.exhausted() || !idle()))
            throw std::logic_error("Backend returned before all results were delivered");
    }
    void wait_delivery(std::size_t i) { await([&]{ return !active.contains(i); }); }
    void attach(unsigned char& byte) {
        std::lock_guard lock(mutex);
        if (permission) throw std::logic_error("Team already attached");
        permission = &byte;
        std::atomic_ref(byte).store(stopped ? 1 : 0);
    }
    void detach() {
        std::lock_guard lock(mutex);
        permission = nullptr;
        if (timeout) for (auto& [i, item] : active.entries())
            if (std::holds_alternative<double*>(item.start)) item.start = {};
    }
private:
    // select() may return empty at a host boundary, e.g. a node-only entry.
    template<class Select, class Index, class Claimed>
    auto claim(Select select, Index index, Claimed claimed) -> decltype(select()) {
        if (stopped || !available()) return {};
        auto item = select();
        if (item) {
            active.claim(std::invoke(index, *item));
            changed.notify_all();
            if constexpr (!std::same_as<Claimed, std::nullptr_t>) claimed();
        }
        return item;
    }
public:
    template<class Select, class Index = std::identity, class Claimed = std::nullptr_t>
    auto try_take(Select select, Index index = {}, Claimed claimed = nullptr) {
        std::lock_guard lock(mutex);
        return claim(select, index, claimed);
    }
    template<class Ready, class Done, class Select, class Index = std::identity, class Claimed = std::nullptr_t>
    auto take(Ready ready, Done done, Select select, Index index = {}, Claimed claimed = nullptr)
            -> decltype(select()) {
        std::unique_lock lock(mutex);
        wait(lock, [&]{ return stopped || (available() && ready()) || (done() && (!handles_events() || idle())); });
        if (stopped || done()) return {};
        return claim(select, index, claimed);
    }
    template<class Pool, class Index = std::identity>
    auto take(Pool& pool, Index index = {}) {
        return take([&]{ return !pool.empty(); }, [&]{ return pool.exhausted(); },
                    [&]{ return pool.take(); }, index);
    }
    bool begin(std::size_t i, std::optional<double> when = {}) {
        std::unique_lock lock(mutex);
        if (stopped) return false;
        if (when && (!timeout || !std::isfinite(*when))) throw std::logic_error("Invalid start event");
        if (!timeout) return true;
        auto& item = active.at(i);
        if (item.start.index() || item.delivering) throw std::logic_error("Duplicate start");
        const auto current = now();
        item.start = when.value_or(current);
        std::optional<double> delay;
        if (when && review_deadline(lock, i, item, current, delay)) return false;
        timer_.notify_one();
        return true;
    }
    // Before sending a row, associate this pipe's clock with its sole claim.
    // The child writes the clock after decoding, just before entering the call.
    void watch(std::size_t i, double& clock) {
        std::lock_guard lock(mutex);
        if (stopped) return;
        auto& item = active.at(i);
        if (!timeout || item.start.index() || item.delivering) throw std::logic_error("Invalid assignment");
        std::atomic_ref(clock).store(0.);
        item.start = &clock;
        timer_.notify_one();
    }
    void completed(std::size_t i) {
        if (!timeout) return;
        std::lock_guard lock(mutex);
        if (stopped) return;
        clear_deadline_locked(i);
    }
private:
    bool review_deadline(std::unique_lock<std::mutex>& lock, std::size_t i, InFlight::Entry& item,
                         double current, std::optional<double>& delay) {
        if (!item.start.index() || item.delivering) return false;
        if (auto slot = std::get_if<double*>(&item.start)) {
            const auto when = std::atomic_ref(**slot).load();
            if (!when) {
                // An unstarted call cannot expire within the next timeout.
                delay = std::min(delay.value_or(86400.), *timeout);
                return false;
            }
            item.start = when;
        }
        const double left = std::get<double>(item.start) + *timeout - current;
        if (left > 0) {
            delay = std::min(delay.value_or(86400.), left);
            return false;
        }
        auto error = std::make_exception_ptr(std::system_error(
            std::make_error_code(std::errc::timed_out), "Input " + std::to_string(i)
            + " exceeded " + std::to_string(*timeout) + " seconds"));
        return confirm(lock, {error, i, false, true});
    }
public:
    static bool terminal_failure(bool fatal, bool fast) noexcept { return fatal || fast; }
    bool terminal_failure(bool fatal) const noexcept { return terminal_failure(fatal, fail_fast); }
    template<class Error, class Deliver, class Terminal = std::nullptr_t>
    bool publish(std::size_t i, bool failed, bool fatal, Error&& cause, Deliver&& deliver,
                 Terminal receipt = nullptr, std::optional<std::uint64_t> ns = {}) {
        const bool halt = failed && terminal_failure(fatal);
        std::exception_ptr error;
        if (halt) {
            if (stopped) return false;
            try { error = cause(); } catch (...) { error = std::current_exception(); }
        }
        {
            std::unique_lock lock(mutex);
            if (stopped) return false;
            active.reserve(i);
            clear_deadline_locked(i);
            if (halt) {
                confirm(lock, {error, i, !fatal}, std::move(receipt));
                if (ns && on_timing) try { on_timing(i, *ns); } catch (...) {}
                return false;
            }
        }
        try {
            if (ns && on_timing) on_timing(i, *ns);
            deliver();
            std::lock_guard lock(mutex);
            active.release(i);
            changed.notify_all();
            if (stopped) return false;
            if (commit_result) commit_result(failed);
        }
        catch (...) { stop({std::current_exception(), i}); return false; }
        return true;
    }
    template<class Deliver>
    bool publish(std::size_t i, Deliver&& deliver, std::optional<std::uint64_t> ns = {}) {
        return publish(i, false, false, []{ return std::exception_ptr{}; },
                       std::forward<Deliver>(deliver), nullptr, ns);
    }
    // Ordinary delivery and a winning terminal receipt are mutually exclusive.
    template<class Deliver>
    bool publish_failure(std::size_t i, Failure& failure, std::optional<std::uint64_t> ns,
                         Deliver&& deliver, std::exception_ptr error = {}) {
        return publish(i, true, failure.fatal, [&]{
            return error ? error : std::make_exception_ptr(std::runtime_error(failure.message));
        }, std::forward<Deliver>(deliver), [&]{
            if (on_terminal) on_terminal(i, std::move(failure), ns);
        }, ns);
    }
    template<class Result, class Receive>
    bool publish_result(std::size_t i, Result&& result, std::optional<std::uint64_t> ns,
                        Receive&& receive, std::exception_ptr error = {}) {
        auto deliver = [&]{ receive(i, std::move(result), ns); };
        if (auto* failure = std::get_if<1>(&result))
            return publish_failure(i, *failure, ns, deliver, error);
        return publish(i, deliver, ns);
    }
};
// Shared-memory delivery uses the same invocation as the process entry.
template<class Invoke, class Store, class Failure>
void invoke_one(Execution& run, std::size_t i, Invoke&& invoke, Store&& store, Failure&& failure) {
    invoke_one(bool(run.on_timing), []{}, [&]{ return run.begin(i); }, invoke, failure,
        [&]<std::size_t N>(auto ns, std::exception_ptr error, std::in_place_index_t<N> tag, auto&&... values) {
            if constexpr (N == 0) {
                run.publish(i, [&]{ store(tag, std::forward<decltype(values)>(values)...); }, ns);
            } else {
                auto& value = (values, ...);
                run.publish_failure(i, value, ns, [&]{ store(tag, std::move(value)); }, error);
            }
        });
}
} // namespace paralix
