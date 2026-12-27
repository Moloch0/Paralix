#pragma once
#include "../processor.hpp"
#include "replies.hpp"
#include <pybind11/pybind11.h>
#include <pybind11/stl.h>

namespace paralix::python {
namespace py = pybind11;
inline void check_signals() {
    py::gil_scoped_acquire gil;
    if (PyErr_CheckSignals() < 0) throw py::error_already_set();
}
inline bool fatal(const py::error_already_set& error) {
    return !error.matches(PyExc_Exception);
}
inline std::exception_ptr exception(py::handle error) {
    PyErr_SetObject(reinterpret_cast<PyObject*>(Py_TYPE(error.ptr())), error.ptr());
    return std::make_exception_ptr(py::error_already_set());
}
// The same byte is mapped in every child. The acquire load is the start
// permission. Its matching store occurs during the winning stop confirmation.
inline unsigned char* gate(py::buffer_info& buffer) {
    static_assert(std::atomic_ref<unsigned char>::is_always_lock_free);
    if (buffer.size != 1 || buffer.itemsize != 1 || !buffer.ptr || buffer.readonly)
        throw py::value_error("Invalid executor stop flag");
    return static_cast<unsigned char*>(buffer.ptr);
}

inline double* clocks(py::buffer_info& buffer, std::size_t count) {
    static_assert(std::atomic_ref<double>::is_always_lock_free);
    if (!buffer.ptr || buffer.readonly || buffer.ndim != 1 || buffer.size != py::ssize_t(count) ||
        buffer.itemsize != sizeof(double) || buffer.strides[0] != sizeof(double) ||
        reinterpret_cast<std::uintptr_t>(buffer.ptr) % std::atomic_ref<double>::required_alignment)
        throw py::value_error("Invalid executor clocks");
    return static_cast<double*>(buffer.ptr);
}

struct Arguments { py::tuple args; py::dict kwargs; };
inline py::object invoke(py::handle fn, py::handle row) {
    if (py::isinstance<Arguments>(row)) {
        auto& call = row.cast<const Arguments&>();
        return fn(*call.args, **call.kwargs);
    }
    if (PyDict_Check(row.ptr())) return fn(**row);
    if (PyTuple_Check(row.ptr())) return fn(*row);
    return fn(row);
}

// Decoding and transport are the only process-specific steps. A business
// MemoryError follows the same policy in either address space.
template<bool Isolated, class Prepare, class Begin, class Complete>
void invoke_python(bool measure, py::handle entry, Prepare prepare, Begin begin, Complete complete) {
    py::object row;
    invoke_one(measure, [&]{ row = prepare(); }, begin, [&]{ return invoke(entry, row); },
        [&](std::exception_ptr error) {
            try { std::rethrow_exception(error); }
            catch (py::error_already_set& e) {
                if (!row && e.matches(PyExc_MemoryError)) throw;
                return py::module_::import("paralix._worker").attr("_failure")(e.value(), Isolated);
            }
        }, [&]<std::size_t N>(auto ns, std::exception_ptr, std::in_place_index_t<N>, py::object value) {
            if constexpr (N == 0) complete(value, py::none(), ns);
            else {
                auto pair = value.cast<py::tuple>();
                complete(pair[0], pair[1], ns);
            }
        });
}

template<class Deliver>
void invoke_local(Execution& run, std::size_t i, bool measure, py::handle entry,
                  py::handle row, Deliver& deliver) {
    invoke_python<false>(measure, entry, [&]{ return py::reinterpret_borrow<py::object>(row); },
        [&]{ return run.begin(i); }, [&](py::handle value, py::handle error, auto ns) {
            run.completed(i);
            deliver(i, py::make_tuple(value, error), ns);
        });
}

inline py::object bindings(py::handle pool) { return pool.attr("_bindings"); }

inline void check_index(py::handle table, py::handle f) {
    if (!PyLong_CheckExact(f.ptr()) || f.cast<std::size_t>() >= py::len(table))
        throw py::value_error("Invalid function index");
}
inline py::object lookup(py::handle table, py::handle f) {
    check_index(table, f);
    return table[f];
}

inline Failure native_summary(py::handle value, bool fatal = false) {
    auto trace = value.attr("traceback");
    return {py::str(value.attr("message")), trace.is_none() ? std::string{} : trace.cast<std::string>(), fatal};
}

// Python adapters only convert the envelope. The public receiver retains
// the status bit even when a successful value happens to be a TaskFailure.
template<class Success, class Fail>
bool dispatch_reply(Execution& r, std::size_t i, py::handle reply, std::optional<std::uint64_t> ns,
                    Success&& success, Fail&& fail) {
    if (r.stopped) return false;
    auto pair = py::cast<py::tuple>(reply);
    if (pair.size() != 2) throw py::value_error("Invalid Worker reply");
    auto value = pair[0];
    const bool ok = pair[1].is_none();
    if (ok) return success(value, ns);
    auto failure = pair[1].cast<py::tuple>();
    if (failure.size()!=2 || !PyBool_Check(failure[0].ptr())) throw py::value_error("Invalid failure");
    const bool fatal = failure[0].cast<bool>();
    if (!r.terminal_failure(fatal)) return fail(value);
    // Transported terminal failures have already won or lost at reception.
    return r.publish(i, true, fatal, [&]{ return exception(failure[1]); }, []{}, [&]{
        if (r.on_terminal) r.on_terminal(i, native_summary(value, fatal), ns);
    }, ns);
}

template<class Store>
bool publish(Execution& r, std::size_t i, py::handle reply, std::optional<std::uint64_t> ns, Store&& store) {
    return dispatch_reply(r, i, reply, ns, [&](py::handle value, auto ns){
        return r.publish(i, [&]{ store(true, value); }, ns);
    }, [&](py::handle value){ return r.publish(i, true, false, []{ return std::exception_ptr{}; },
        [&]{ store(false, value); }, nullptr, ns); });
}

// The generic pybind11 variant caster infers the first convertible alternative.
// Runtime signatures can be identical, so both directions carry the tag.
template<class T> inline constexpr bool variant = false;
template<class... T> inline constexpr bool variant<std::variant<T...>> = true;
template<class T> py::object copy_value(const T& value) {
    if constexpr (std::derived_from<T, py::handle>) return py::reinterpret_borrow<py::object>(value);
    else {
        auto result = py::cast(value, py::return_value_policy::copy);
        if (!result && PyErr_Occurred()) throw py::error_already_set();
        if (!result) throw py::cast_error("Cannot convert native value to Python");
        return result;
    }
}
template<class T> py::object pack(const T& value) {
    if constexpr (variant<T>) {
        return py::make_tuple(value.index(), std::visit([](const auto& v){ return pack(v); }, value));
    } else return copy_value(value);
}
template<class T, std::size_t N = 0> T unpack(py::handle value) {
    if constexpr (!variant<T>) return value.cast<T>();
    else if constexpr (N == std::variant_size_v<T>) throw py::value_error("Invalid signature tag");
    else {
        auto pair = py::reinterpret_borrow<py::tuple>(value);
        if (!PyTuple_Check(value.ptr()) || pair.size() != 2) throw py::value_error("Missing signature tag");
        if (pair[0].cast<std::size_t>() != N) return unpack<T, N+1>(value);
        return T(std::in_place_index<N>, unpack<std::variant_alternative_t<N, T>>(pair[1]));
    }
}

// A Python handle may also be inside a row, a result or a signature.
template<class T> inline constexpr bool uses_python = std::derived_from<T, py::handle>;
template<template<class...> class C, class... T>
inline constexpr bool uses_python<C<T...>> = std::derived_from<C<T...>, py::handle> ||
    (uses_python<std::remove_cvref_t<T>> || ...);
template<class R, class... A> inline constexpr bool uses_python<R(A...) noexcept> = uses_python<R(A...)>;
template<class R, class... A> inline constexpr bool uses_python<R(A...)> =
    uses_python<std::remove_cvref_t<R>> || (uses_python<std::remove_cvref_t<A>> || ...);

template<class T> inline constexpr bool uses_python<T*> = uses_python<T>;

template<class... T>
bool needs_gil(const auto& pool) {
    return pool.hold_gil || (uses_python<std::remove_cvref_t<T>> || ...);
}

inline auto native_failure(std::exception_ptr cause) {
    try { std::rethrow_exception(cause); }
    catch (const py::error_already_set& e) {
        py::gil_scoped_acquire gil;
        return Failure{e.what(), {}, fatal(e)};
    } catch (...) {
        return detail::native_failure(cause);
    }
}

// Queued rows can be discarded by the reader, a Worker or the caller.
// Keep the original allocation and acquire the GIL for the final decref.
template<class Read>
auto read_row(Read& read, std::size_t i) {
    using T = typename decltype(read(i))::element_type;
    py::gil_scoped_acquire gil;
    auto destroy = [](T* row){ py::gil_scoped_acquire held; delete row; };
    return std::unique_ptr<T, decltype(destroy)>(read(i).release(), destroy);
}

// Resource callbacks are scoped to this borrow. Python joins all participating
// threads before returning. Waiting never monopolizes the interpreter.
inline auto failure_callback(Execution& run) {
    return py::cpp_function([&run](py::handle error, std::optional<std::size_t> index) {
        Stop reason{exception(error), index};
        // Only the coordinating thread can report a caller interruption here.
        // Business exceptions travel in the per-item result.
        reason.cancelled = run.handles_events() && PyErr_GivenExceptionMatches(error.ptr(), PyExc_KeyboardInterrupt);
        py::gil_scoped_release release;
        run.stop(std::move(reason));
    }, py::arg("error"), py::arg("index") = py::none());
}

template<class Ready, class Member>
void threads(py::handle config, Execution& run, Ready ready, Member& member, auto& fail) {
    py::gil_scoped_acquire gil;
    auto start = py::cpp_function([&](std::size_t p){ py::gil_scoped_release release; ready(p); });
    auto enter = py::cpp_function([&]{
        py::gil_scoped_release release;
        try { if (!run.stopped) member(); }
        catch (...) { fail(std::current_exception()); }
    });
    py::module_::import("paralix.execution").attr("run_threads")(
        config, start, enter, failure_callback(run));
}

template<class Ready, class Take, class Deliver>
void processes(py::handle config, Execution& run, Ready& ready, Take& take, Deliver& deliver,
               bool measure, auto& fail) {
    py::gil_scoped_acquire gil;
    std::optional<py::buffer_info> flag, slots;
    std::vector<std::atomic<std::size_t>> expected(config.attr("parallelism").cast<std::size_t>());
    for (auto& i : expected) i = SIZE_MAX;
    std::atomic<bool> ending{false};
    detail::ScopeExit detach([&]{
        if (flag) run.detach();
    });
    auto start = py::cpp_function([&](std::size_t p, py::buffer stop, py::buffer times){
        if (run.timeout) {
            slots.emplace(times.request(true));
            clocks(*slots, p);
        }
        auto buffer = stop.request(true);
        auto* byte = gate(buffer);
        run.attach(*byte);
        flag.emplace(std::move(buffer));
        py::gil_scoped_release release;
        ready(p);
    });
    auto next = py::cpp_function([&]() -> py::object {
        try { if (!run.stopped) return take(); }
        // Let the Python coordinator report its own interrupts with their origin.
        catch (const py::error_already_set&) { throw; }
        catch (...) { fail(std::current_exception()); }
        return py::none();
    });
    auto put = py::cpp_function([&](std::size_t i, py::handle reply, std::optional<std::uint64_t> ns){
        try { if (!run.stopped) deliver(i, reply, ns); }
        catch (...) { run.stop({std::current_exception(), i}); }
    });
    auto watch = py::cpp_function([&](std::size_t i, std::size_t slot){
        if (slot >= expected.size() || expected[slot] != SIZE_MAX || i == SIZE_MAX)
            throw py::value_error("Invalid Worker assignment");
        if (slots) run.watch(i, static_cast<double*>(slots->ptr)[slot]);
        expected[slot] = i;
    });
    auto position = py::cpp_function([&](std::size_t slot) -> std::optional<std::size_t> {
        auto i = expected.at(slot).load();
        if (i == SIZE_MAX) return {};
        return i;
    });
    auto read = py::cpp_function([&](const std::vector<detail_io::Socket>& sockets, py::handle opened, py::handle handoff){
        if (sockets.size() != expected.size()) throw py::value_error("Invalid Worker channels");
        auto failure_type = py::module_::import("paralix.failure").attr("TaskFailure");
        auto as_failure = [&](const Failure& f){
            return failure_type(f.message, f.trace.empty() ? py::object(py::none()) : py::object(py::str(f.trace)));
        };
        std::optional<detail_io::Frame> winner;
        std::exception_ptr summary;
        // receive() joins the reader even on a broken pipe. Restore only the
        // winner, on this thread, after reacquiring the GIL outside all locks.
        detail::ScopeExit restore([&]{
            if (!winner) return;
            auto& frame = *winner;
            auto i = frame.header[1];
            try {
                auto payload = py::bytes(frame.data.substr(frame.header[4] + frame.header[5]));
                auto cause = py::module_::import("paralix.execution").attr("restore")(
                    payload, as_failure(frame.failure()), i);
                run.restore(summary, exception(cause));
            } catch (...) {} // The native summary is always usable.
            if (auto ns = frame.duration(); ns && run.on_timing) try { run.on_timing(i, *ns); } catch (...) {}
        });
        py::gil_scoped_release release;
        detail_io::receive(run, sockets, expected, ending, [&]{
            py::gil_scoped_acquire held;
            opened();
        }, [&](auto slot, const detail_io::Frame& frame){
            py::gil_scoped_acquire held;
            py::object reply;
            if (frame.failed()) reply = py::make_tuple(as_failure(frame.failure()), py::make_tuple(false, py::none()));
            else reply = py::bytes(frame.data);
            handoff(slot, frame.header[1], reply, frame.duration());
        }, [&](std::size_t i, detail_io::Frame& frame){
            auto failure = frame.failure();
            auto error = std::make_exception_ptr(std::runtime_error(failure.message));
            run.publish(i, true, failure.fatal, [&]{ return error; }, []{}, [&]{
                summary = error;
                winner.emplace(std::move(frame));
                if (run.on_terminal) run.on_terminal(i, std::move(failure), winner->duration());
            });
        });
    });
    py::module_::import("paralix.execution").attr("run_processes")(
        config, start, next, put, failure_callback(run), bool(run.timeout), measure,
        watch, position, read, py::cpp_function([&](bool close){
            if (close) ending = true;
            return ending.load();
        }));
}

} // namespace paralix::python

namespace paralix::backend {
namespace py = pybind11;
struct ThreadPool {
    const py::object config;
    bool hold_gil = false;
    const std::size_t parallelism;
    const std::optional<std::size_t> pull_batch_size, pull_threshold;
    explicit ThreadPool(py::object pool)
        : config(std::move(pool)), parallelism(config.attr("parallelism").cast<std::size_t>()),
          pull_batch_size(config.attr("pull_batch_size").cast<std::optional<std::size_t>>()),
          pull_threshold(config.attr("pull_threshold").cast<std::optional<std::size_t>>()) {
        if (!parallelism) throw py::value_error("Empty executor");
    }
    explicit ThreadPool(std::size_t p) : ThreadPool(py::module_::import("paralix").attr("ThreadPool")(p)) {}
    void close() { config.attr("close")(); }
};
struct ProcessPool : ThreadPool {
    std::size_t binding = 0;
    explicit ProcessPool(py::object pool) : ThreadPool(std::move(pool)) {}
    template<class Fn> py::object callable(const std::shared_ptr<Fn>& fn) const {
        if constexpr (std::derived_from<Fn, py::handle>) return py::reinterpret_borrow<py::object>(*fn);
        else {
            using Signature = py::detail::function_signature_t<Fn>;
            auto wrap = [&]<class R, class... A>(R (*)(A...)) -> py::object {
                auto call = [fn](A... args) -> R { return std::invoke(*fn, std::forward<A>(args)...); };
                if (hold_gil || python::uses_python<Signature>) return py::cpp_function(std::move(call));
                return py::cpp_function(std::move(call), py::call_guard<py::gil_scoped_release>());
            };
            return wrap(static_cast<Signature*>(nullptr));
        }
    }
    template<class R, class A> py::tuple callable(const std::shared_ptr<Runtime<R(A)>>& owner) const {
        const auto& table = *owner;
        py::tuple entries(table.size());
        for (std::size_t f = 0; f < table.size(); ++f) {
            const bool keep = hold_gil || python::uses_python<R(A)>;
            entries[f] = py::cpp_function([table, f, keep](py::object payload) -> py::object {
                auto args = python::unpack<std::remove_cvref_t<A>>(payload);
                auto call = [&]() -> R {
                    std::optional<py::gil_scoped_release> release;
                    if (!keep) release.emplace();
                    return table.entry(f)(std::forward<A>(args));
                };
                if constexpr (std::is_void_v<R>) { call(); return py::none(); }
                else return python::pack(call());
            });
        }
        return entries;
    }
    explicit ProcessPool(std::size_t p)
        : ThreadPool(py::module_::import("paralix").attr("ProcessPool")(p)) {}
    ProcessPool(std::size_t p, std::string method)
        : ThreadPool(py::module_::import("paralix").attr("ProcessPool")(p, py::arg("process_start_method")=method)) {}
    template<class Fn> py::object install(const std::shared_ptr<Fn>& fn) const {
        if constexpr (detail::runtime_binding<Fn>) {
            auto key = py::make_tuple(reinterpret_cast<std::uintptr_t>(fn->identity()), hold_gil);
            return config.attr("_install_table")(py::cpp_function([this, fn]{ return callable(fn); }),
                                                    py::arg("native_key") = key);
        } else if constexpr (std::is_function_v<std::remove_pointer_t<Fn>> || std::is_empty_v<Fn>) {
            // Function pointers have a stable target. Stateless closures of the
            // same type have no instance state. Never key on a stack address.
            std::uintptr_t target = 0;
            if constexpr (std::is_pointer_v<Fn>) target = reinterpret_cast<std::uintptr_t>(*fn);
            auto key = py::make_tuple(typeid(Fn).name(), target, hold_gil);
            return config.attr("_install_table")(py::cpp_function([this, fn]{ return py::make_tuple(callable(fn)); }),
                                                  py::arg("native_key") = key);
        } else return config.attr("_install_table")(py::make_tuple(callable(fn)));
    }
};
template<class Fn> auto bind_function(ProcessPool& pool, Fn&& fn) {
    auto owner = std::make_shared<Fn>(std::move(fn));
    pool.binding = pool.install(owner).template cast<std::size_t>();
    return owner;
}

template<class Pool> requires std::derived_from<Pool, ThreadPool>
auto acquire_team(const Pool& pool, bool& inlined, Execution& run) {
    inlined = false;
    py::gil_scoped_acquire gil;
    pool.config.attr("_reserve")();
    return detail::ScopeExit([&pool, &run]{
        py::gil_scoped_acquire held;
        try { pool.config.attr("_release")(); }
        catch (...) {
            run.stop({std::current_exception(), {}});
            try { pool.config.attr("_retire")(); } catch (...) {}
        }
    });
}

// No team wait may retain the interpreter lock held by its caller.
void release_caller(const auto&, auto&& work) {
    std::optional<py::gil_scoped_release> release;
    if (Py_IsInitialized() && PyGILState_Check()) release.emplace();
    work();
}

template<class B, class Fn, class Take, class Execute>
void consume_typed(const B& pool, Fn&, Take& take, Execute& execute) {
    using Item = typename std::invoke_result_t<Take&>::value_type;
    using Key = std::remove_cvref_t<std::tuple_element_t<1, Item>>;
    const bool protect_row = python::needs_gil<Item>(pool);
    bool protect_call = python::needs_gil<Fn>(pool);
    if constexpr (std::integral<Key>) protect_call |= python::needs_gil<detail::BorrowedReturn<Fn, Item>>(pool);
    // A Python-bearing item must also be taken and destroyed under the GIL.
    std::optional<py::gil_scoped_acquire> access;
    if (protect_row) access.emplace();
    consume(take, [&](auto& item){
        std::optional<py::gil_scoped_acquire> gil;
        if (protect_call && !protect_row) gil.emplace();
        execute(item, python::native_failure);
    });
}

// Validate a borrowed selector before either dispatch path starts the call.
inline py::object checked_item(Execution& run, py::handle table, auto& take) {
    if (run.stopped) return py::none();
    py::object item = take();
    if (item.is_none()) return item;
    auto row = item.cast<py::tuple>();
    if (!row.size()) throw py::value_error("Missing input position");
    const auto i = row[0].cast<std::size_t>();
    try {
        if (row.size() != 3) throw py::value_error("Invalid input record");
        python::check_index(table, row[1]);
        return row;
    } catch (...) { run.stop({std::current_exception(), i}); return py::none(); }
}

template<class B, class Take, class Receive>
auto bind_member(const B& pool, Execution& run, py::object& table, Take& take,
                 Receive& receive, bool measure) {
    py::gil_scoped_acquire gil;
    auto next = [&]{ return checked_item(run, table, take); };
    auto deliver = [&](std::size_t i, py::handle reply, std::optional<std::uint64_t> ns) {
        python::publish(run, i, reply, ns, [&](bool ok, py::handle value){ receive(i, ok, value, ns); });
    };
    if constexpr (std::same_as<B, ProcessPool>) {
        if (!table.is(python::bindings(pool.config))) throw py::value_error("Foreign process table");
        return std::tuple{next, deliver, measure};
    } else {
        if constexpr (std::derived_from<B, ThreadPool>) pool.config.attr("_freeze_registration")();
        return [&, measure, next, deliver] {
            py::gil_scoped_acquire held;
            consume([&]() -> std::optional<py::tuple> {
                auto item = next();
                if (item.is_none()) return {};
                return py::reinterpret_borrow<py::tuple>(item);
            }, [&](py::tuple& item) {
                const auto i = item[0].cast<std::size_t>();
                try { python::invoke_local(run, i, measure, table[item[1]], item[2], deliver); }
                catch (...) { run.stop({std::current_exception(), i}); }
            });
        };
    }
}

// Both inventories use the same tagged publication. Keep the original
// exception for local conversions, including failures before handoff.
template<class R, class Receive>
auto native_emitter(const ProcessPool& pool, Execution& run, Receive receive) {
    return [&, receive]<std::size_t N>(std::size_t i, std::optional<std::uint64_t> ns,
            std::exception_ptr error, std::in_place_index_t<N> tag, auto&&... values) {
        std::optional<py::gil_scoped_release> release;
        if (!python::needs_gil<R>(pool)) release.emplace();
        auto deliver = [&]{ receive(i, ns, tag, std::forward<decltype(values)>(values)...); };
        if constexpr (N == 0) return run.publish(i, deliver, ns);
        else return run.publish_failure(i, (values, ...), ns, deliver, error);
    };
}

template<class Emit>
bool conversion_failed(std::size_t i, std::optional<std::uint64_t> ns, Emit& emit) {
    auto error = std::current_exception();
    return emit(i, ns, error, std::in_place_index<1>, python::native_failure(error));
}

template<class Return, bool Tagged, class Emit>
void native_reply(Execution& run, std::size_t i, py::handle reply,
                  std::optional<std::uint64_t> ns, Emit& emit) {
    python::dispatch_reply(run, i, reply, ns, [&](py::handle value, auto duration){
        if constexpr (std::is_void_v<Return>) return emit(i, duration, {}, std::in_place_index<0>);
        else {
            using Value = std::remove_cvref_t<Return>;
            std::optional<Value> decoded;
            try {
                if constexpr (Tagged) decoded.emplace(python::unpack<Value>(value));
                else decoded.emplace(value.cast<Value>());
            } catch (const std::bad_alloc&) { throw; }
            catch (...) { return conversion_failed(i, duration, emit); }
            return emit(i, duration, {}, std::in_place_index<0>, std::move(*decoded));
        }
    }, [&](py::handle value){
        return emit(i, ns, {}, std::in_place_index<1>, python::native_summary(value));
    });
}

template<bool Tagged, class Row, class Emit>
py::object native_request(std::size_t i, std::size_t entry, Row& row, Emit& emit) {
    try {
        if constexpr (Tagged) return py::make_tuple(i, entry, py::make_tuple(python::pack(row)));
        else {
            auto args = python::copy_value(row);
            if constexpr (!detail::argument_tuple<std::remove_cvref_t<Row>>) args = py::make_tuple(args);
            return py::make_tuple(i, entry, args);
        }
    } catch (const std::bad_alloc&) { throw; }
    catch (...) { conversion_failed(i, {}, emit); return {}; }
}

// A conversion failure may consume an item locally. Keep the same idle pipe
// until there is a request to send or the inventory is exhausted.
template<class Take, class Encode, class Deliver>
auto process_member(Execution& run, Take& take, Encode encode, Deliver deliver, bool measure, bool hold) {
    auto next = [&, encode, hold]() -> py::object {
        while (!run.stopped) {
            auto item = [&]{
                std::optional<py::gil_scoped_release> release;
                if (!hold) release.emplace();
                return take();
            }();
            if (!item || run.stopped) break;
            auto i = std::get<0>(*item);
            try {
                py::object request = encode(i, *item);
                if (request) return request;
            } catch (...) { run.stop({std::current_exception(), i}); }
        }
        return py::none();
    };
    return std::tuple{next, deliver, measure};
}

template<class Fn, class Take, class Receive> requires (!std::same_as<std::remove_cvref_t<Fn>, py::object>)
auto bind_member(const ProcessPool& pool, Execution& run, Fn& fn, Take& take,
                 Receive& receive, bool measure) {
    using Item = typename std::invoke_result_t<Take&>::value_type;
    using R = detail::BorrowedReturn<Fn, Item>;
    constexpr bool tagged = detail::runtime_binding<std::remove_cvref_t<Fn>>;
    py::gil_scoped_acquire gil;
    auto binding = pool.install(std::make_shared<std::decay_t<Fn>>(fn));
    auto offset = binding.template cast<std::size_t>();
    auto emit = native_emitter<R>(pool, run, [&](auto i, auto ns, auto tag, auto&&... values) {
        receive(i, FunctionResult<R>(tag, std::forward<decltype(values)>(values)...), ns);
    });
    auto encode = [&, offset, emit](std::size_t i, Item& item){
        auto f = detail::check_entry(fn, std::get<1>(item));
        return native_request<tagged>(i, offset + f, std::get<2>(item), emit);
    };
    auto deliver = [&, emit](std::size_t i, py::handle reply, std::optional<std::uint64_t> ns) {
        native_reply<R, tagged>(run, i, reply, ns, emit);
    };
    return process_member(run, take, encode, deliver, measure, python::needs_gil<Item>(pool));
}

template<class Take, class Encode, class Deliver>
auto bind_member(const ProcessPool&, Execution& run, Take& take, Encode& encode, Deliver& deliver) {
    return process_member(run, take, [&](auto i, auto& item){ return encode(i, *item.second); },
                          std::ref(deliver), bool(run.on_timing), false);
}

template<class Start, class Member, class Report>
void run_team(const ThreadPool& pool, Execution& run, bool, Start start, Member& member, Report report) {
    python::threads(pool.config, run, start, member, report);
}

template<class Start, class Member, class Report>
void run_team(const ProcessPool& pool, Execution& run, bool, Start start, Member& member, Report report) {
    auto& [take, deliver, measure] = member;
    python::processes(pool.config, run, start, take, deliver, measure, report);
}

// This optional header adds interpreter access to the native call site.
template<class B, class Fn, class Read, class Consume, class Receive, class Return>
void execute_rows(B& backend, Execution& run, Fn&, Read& read, Consume& call,
                  Receive&, std::type_identity<Return>) {
    using Stored = typename decltype(read(0))::element_type;
    const bool python_row = python::needs_gil<Stored>(backend);
    const bool python_call = python_row || python::needs_gil<Fn, Return>(backend);
    if (Py_IsInitialized() && PyGILState_Check()) run.check_events = python::check_signals;
    auto execute = [&](auto& item){
        std::optional<py::gil_scoped_acquire> gil;
        if (python_call) gil.emplace();
        call(item.first, *item.second, python::native_failure);
    };
    release_caller(backend, [&]{
        if (python_row) process(backend, run, [&](auto i){ return python::read_row(read, i); }, execute);
        else process(backend, run, read, execute);
    });
}

template<class Fn, class Read, class Consume, class Receive, class Return>
void execute_rows(ProcessPool& pool, Execution& run, Fn&, Read& read, Consume&,
                  Receive& receive, std::type_identity<Return>) {
    const auto offset = pool.binding;
    run.check_events = python::check_signals;
    using Stored = typename decltype(read(0))::element_type;
    auto emit = native_emitter<Return>(pool, run, [&](auto i, auto, auto tag, auto&&... values){
        receive(i, tag, std::forward<decltype(values)>(values)...);
    });
    auto encode = [&](std::size_t i, Stored& row) -> py::object {
        std::unwrap_reference_t<Stored>& value = row;
        if constexpr (detail::runtime_binding<Fn>)
            return native_request<true>(i, offset + value.f, value.args, emit);
        else return native_request<false>(i, offset, value, emit);
    };
    auto deliver = [&](std::size_t i, py::handle reply, std::optional<std::uint64_t> duration){
        native_reply<Return, detail::runtime_binding<Fn>>(run, i, reply, duration, emit);
    };
    py::gil_scoped_release release;
    if (python::needs_gil<Stored>(pool)) {
        process(pool, run, [&](std::size_t i){ return python::read_row(read, i); }, encode, deliver);
    } else process(pool, run, read, encode, deliver);
}
} // namespace paralix::backend

namespace paralix {
// Decode a Python backend handle once, before starting any member.
template<class Take, class Receive, class Ready>
void serve_acquired(const pybind11::object& config, Execution& run, bool inlined,
                    pybind11::object table, Take&& take, Receive&& receive, Ready&& ready, bool measure = false) {
    auto dispatch = [&](const auto& pool) {
        serve_acquired(pool, run, inlined, table, take, receive, ready, measure);
    };
    if (pybind11::hasattr(config, "process_start_method")) dispatch(backend::ProcessPool(config));
    else dispatch(backend::ThreadPool(config));
}
} // namespace paralix
