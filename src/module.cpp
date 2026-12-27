#include <paralix/paralix.hpp>
#include <paralix/backend/python.hpp>
#include <pybind11/functional.h>

namespace py = pybind11;
using namespace paralix;
namespace {
using python::Arguments;
py::object run_python(py::object inputs, py::object target, py::object runtime, py::object backend,
                      std::optional<std::size_t> offset, py::object receive, bool fast, std::optional<double> timeout, py::object timing) {
    Execution run(fast, timeout);
    run.check_events = python::check_signals;
    if (!timing.is_none()) {
        if (!PyCallable_Check(timing.ptr())) throw py::type_error("on_timing must be callable");
        run.on_timing = [&](std::size_t i, std::uint64_t ns){ timing(i, ns); };
    }
    py::object iterator;
    py::list results;
    const bool mixed = !runtime.is_none();
    auto call_type = py::module_::import("paralix").attr("FunctionCall");
    auto read = [&](std::size_t) -> std::unique_ptr<py::object> {
        if (!iterator) iterator = py::iter(inputs);
        auto row = py::reinterpret_steal<py::object>(PyIter_Next(iterator.ptr()));
        if (!row) {
            if (PyErr_Occurred()) throw py::error_already_set();
            return {};
        }
        if (mixed) {
            if (!py::isinstance(row, call_type) || row.attr("runtime").ptr()!=runtime.ptr())
                throw py::value_error("Foreign function table");
            python::check_index(target, row.attr("f"));
        }
        if (receive.is_none()) results.append(py::none());
        return std::make_unique<py::object>(std::move(row));
    };
    auto complete = [&](std::size_t i, py::handle reply, std::optional<std::uint64_t> ns){
        python::publish(run, i, reply, ns, [&](bool ok, py::handle value){
            auto result = py::make_tuple(ok, value);
            if (receive.is_none()) results[i] = result;
            else receive(i, result);
        });
    };
    auto consume = [&](auto& item) {
        py::gil_scoped_acquire gil;
        const auto i = item.first;
        auto& row = *item.second;
        try {
            if (mixed) python::invoke_local(run, i, bool(run.on_timing), target[row.attr("f")], row.attr("row"), complete);
            else python::invoke_local(run, i, bool(run.on_timing), target, row, complete);
        } catch (...) { run.stop({std::current_exception(), i}); }
    };
    auto encode = [&](std::size_t i, py::object& row) -> py::tuple {
        if (!mixed) return py::make_tuple(i, *offset, row);
        auto f = row.attr("f").cast<std::size_t>();
        auto entry = *offset + f;
        return py::make_tuple(i, entry, row.attr("row"));
    };
    auto dispatch = [&](auto& team, auto&... operations){
        py::gil_scoped_release release;
        process(team, run, [&](std::size_t i){ return python::read_row(read, i); }, operations...);
    };
    try {
        if (py::isinstance<backend::Serial>(backend)) dispatch(backend.cast<backend::Serial&>(), consume);
        else if (py::isinstance<backend::Native>(backend)) dispatch(backend.cast<backend::Native&>(), consume);
        else if (py::isinstance<backend::OpenMP>(backend)) dispatch(backend.cast<backend::OpenMP&>(), consume);
        else if (offset) {
            backend::ProcessPool team(backend);
            dispatch(team, encode, complete);
        } else {
            backend::ThreadPool team(backend);
            dispatch(team, consume);
        }
    } catch (const std::system_error& error) {
        if (error.code() != std::errc::timed_out) throw;
        PyErr_SetString(PyExc_TimeoutError, error.what());
        throw py::error_already_set();
    }
    if (!receive.is_none()) return py::none();
    return results;
}

// All bindings are local to this interpreter. The caller in the parent owns
// the inventory and the only Execution, including the deadline observer.
void consume_process(py::object pipe, py::tuple functions, py::buffer flag,
                     py::object clock, bool measure) {
    std::optional<py::buffer_info> slot;
    double* start = nullptr;
    if (!clock.is_none()) {
        slot.emplace(clock.cast<py::buffer>().request(true));
        start = python::clocks(*slot, 1);
    }
    auto buffer = flag.request(true);
    std::atomic_ref<unsigned char> stop(*python::gate(buffer));
    auto worker = py::module_::import("paralix._worker");
    auto decode = py::module_::import("pickle").attr("loads");
    auto send = worker.attr("send_result");
    auto load = py::module_::import("pickle").attr("load");
    auto take = [&]() -> std::optional<py::tuple> {
        auto frame = load(pipe);
        if (frame.is_none()) return {};
        return frame.cast<py::tuple>();
    };
    consume(take, [&](py::tuple& item){
        if (stop.load()) return;
        const auto i = item[0].cast<std::size_t>();
        auto entry = python::lookup(functions, item[1]);
        python::invoke_python<true>(measure, entry, [&]{ return decode(item[2]); }, [&]{
            if (stop.load()) return false;
            if (start) {
                auto now = detail::InvocationClock::now().time_since_epoch();
                std::atomic_ref(*start).store(std::chrono::duration<double>(now).count());
            }
            return true;
        }, [&](py::handle value, py::handle error, auto ns){
            send(i, py::make_tuple(value, error), ns);
        });
    });
}

template<class B> void bind_team(py::module_& m, const char* name) {
    py::class_<B>(m, name).def(py::init([](std::size_t p, std::optional<std::size_t> k,
                                         std::optional<std::size_t> l) {
        B b;
        if constexpr (!std::same_as<B, backend::Serial>) b.parallelism = p;
        else if (p != 1) throw py::value_error("Serial requires width 1");
        if (k) b.pull_batch_size = *k;
        if (l) b.pull_threshold = *l;
        detail::LocalAccess::attach(b);
        return b;
    }), py::arg("parallelism") = 1, py::kw_only(), py::arg("pull_batch_size") = py::none(),
        py::arg("pull_threshold") = py::none())
    .def("close", [](B& b){ detail::LocalAccess::close(b); });
}
} // namespace
PYBIND11_MODULE(_paralix, m) {
    py::class_<Arguments>(m, "Arguments").def(py::init<py::tuple, py::dict>())
        .def(py::pickle([](const Arguments& a){ return py::make_tuple(a.args, a.kwargs); },
                        [](py::tuple data){ return Arguments{data[0].cast<py::tuple>(), data[1].cast<py::dict>()}; }));
    m.def("run", &run_python);
    m.def("consume", &consume_process);
    m.def("stopped", [](py::buffer flag){
        auto buffer = flag.request(true);
        return std::atomic_ref(*python::gate(buffer)).load() != 0;
    });
    bind_team<backend::Serial>(m, "Serial");
    bind_team<backend::Native>(m, "Native");
    bind_team<backend::OpenMP>(m, "OpenMP");
    py::class_<Execution>(m, "Execution")
        .def(py::init([](bool fast, std::optional<double> timeout){
            auto run = std::make_unique<Execution>(fast, timeout);
            run->check_events = python::check_signals;
            return run;
        }))
        .def("start", [](Execution& run, std::size_t width){run.start(width,true);})
        .def("take", [](Execution& run, std::size_t i){
            py::gil_scoped_release release;
            try { return run.take([]{return true;}, []{return false;}, [i]{return std::optional{i};}); }
            catch (...) { run.stop({std::current_exception(), {}}); throw; }
        })
        .def("publish", [](Execution& run, std::size_t i, py::function receive){
            return run.publish(i, [&]{ receive(i); });
        })
        .def("started", [](Execution& run, std::size_t i, double when){ run.begin(i, when); })
        .def("completed", &Execution::completed)
        .def("available", [](Execution& run){ return run.inspect([&]{ return run.available(); }); })
        .def("serve", [](Execution& run, py::object config, py::object claim, py::object deliver, bool measure){
            serve_acquired(config, run, false, paralix::python::bindings(config),
                [&]{ return claim(); }, [&](std::size_t i, bool ok, py::handle value, auto ns){ deliver(i, ok, value, ns); },
                [&](std::size_t width){ run.start(width, true); }, measure);
            run.rethrow();
        })
        .def_property_readonly("index", [](Execution& run){return run.cause().index;})
        .def_property_readonly("stopped", [](Execution& run){return run.stopped.load();});
}
