"""Local backends own their executors for the lifetime of the pool."""
from functools import partial
import multiprocessing as mp
import os
import sys
import threading
from time import monotonic
from concurrent.futures import FIRST_COMPLETED, ProcessPoolExecutor, ThreadPoolExecutor, wait

from ._base import _Backend


_STARTUP_SECONDS = 30
_DRAIN_SECONDS = 2


def _check_startup(deadline):
    if monotonic() >= deadline:
        raise TimeoutError('Worker team startup timed out')


def _discard(executor):
    # submit() may have scheduled a task without returning its Future. Retire
    # the entire executor, including fork children created before its manager.
    kill = getattr(executor, 'kill_workers', None)
    if callable(kill):
        kill()
        return
    try:
        if isinstance(executor, ProcessPoolExecutor):
            # Before kill_workers was available, shutdown alone could leave
            # children blocked in an initializer or an unfinished call.
            children = tuple((getattr(executor, '_processes', None) or {}).values())
            for child in children:
                try:
                    child.kill()
                except ProcessLookupError:
                    pass
            deadline = monotonic() + _DRAIN_SECONDS
            for child in children:
                child.join(timeout=max(0, deadline - monotonic()))
    finally:
        executor.shutdown(wait=False, cancel_futures=True)


def _finished(pending):
    # A Future cancelled before it was scheduled can already be done without
    # having been acknowledged by the executor's waiters.
    done, _ = wait(pending, timeout=.1, return_when=FIRST_COMPLETED)
    return done or {member for member in pending if member.done()}


def _in_jupyter_kernel():
    # Check the active shell without importing IPython into ordinary scripts.
    get_shell = getattr(sys.modules.get('IPython'), 'get_ipython', None)
    return ('ipykernel' in sys.modules and get_shell is not None
            and mp.parent_process() is None and getattr(get_shell(), 'kernel', None) is not None)


def _check_fork_host(pool):
    if threading.current_thread() is not threading.main_thread():
        raise RuntimeError('fork requires the main thread')
    # A live kernel has background threads by design. Allow its main thread
    # to fork local pools only. SubmitPP worker pools retain the strict check.
    if type(pool) is ProcessPool and _in_jupyter_kernel():
        return
    if threading.active_count() != 1:
        raise RuntimeError('fork requires a single-threaded Python host')
    if sys.platform == 'linux':
        # Native libraries can own threads invisible to threading.enumerate().
        try:
            tasks = os.listdir('/proc/self/task')
        except OSError as error:
            raise RuntimeError('Cannot verify a single-threaded host for fork') from error
        if tasks != [str(os.getpid())]:
            raise RuntimeError('fork requires a single-threaded host including native threads')


class _Pool(_Backend):
    __slots__ = ('_parallelism', '_executor', '_factory', '_pull_batch_size', '_pull_threshold')

    def __init__(self, parallelism: int = 16, *,
                 pull_batch_size: int | None = None,
                 pull_threshold: int | None = None) -> None:
        super().__init__()
        self._parallelism = parallelism
        self._pull_batch_size = pull_batch_size
        self._pull_threshold = pull_threshold
        self._executor = None
        self._factory = None

    @property
    def parallelism(self):
        return self._parallelism

    @property
    def pull_batch_size(self):
        return self._pull_batch_size

    @property
    def pull_threshold(self):
        return self._pull_threshold

    def _create(self, default, **kwargs):
        factory = default if self._factory is None else self._factory
        executor = factory(max_workers=self.parallelism, **kwargs)
        if getattr(executor, '_max_workers', self.parallelism) < self.parallelism:
            _discard(executor)
            raise ValueError('Executor cannot start the requested team')
        return executor

    def _shutdown(self):
        executor, self._executor = self._executor, None
        if executor is not None:
            if self._busy:
                _discard(executor)
            else:
                executor.shutdown(wait=True, cancel_futures=True)


class ThreadPool(_Pool):
    """Reuse threads across successive calls, including different functions."""
    __slots__ = ()

    def _prepare(self):
        if self._executor is None:
            self._executor = self._create(ThreadPoolExecutor)
        return self._executor


class ProcessPool(_Pool):
    """Install every registered function once per child process."""
    __slots__ = ('_method', '_stop', '_starts', '_pipes')

    def __init__(self, parallelism: int = 16, *, process_start_method: str = 'fork',
                 pull_batch_size: int | None = None, pull_threshold: int | None = None) -> None:
        super().__init__(parallelism, pull_batch_size=pull_batch_size, pull_threshold=pull_threshold)
        self._method = process_start_method
        self._stop = self._starts = None
        self._pipes = []

    @property
    def process_start_method(self):
        return self._method

    def _install_table(self, functions, *, native_key=None):
        # Reuse remains legal after child startup. For a native table the
        # factory is called only on a miss, before freezing registration.
        with self._lock:
            if self._closed:
                raise RuntimeError('ProcessPool is closed')
            if native_key is None:
                for offset in range(len(self._bindings) - len(functions) + 1):
                    if all(self._bindings[offset + i] is fn for i, fn in enumerate(functions)):
                        return offset
            else:
                for offset, fn in enumerate(self._bindings):
                    if type(fn) is partial and getattr(fn, '_paralix_table', None) == native_key:
                        return offset
            self._check_registration_locked()
            if native_key is not None:
                functions = list(functions())
                if not functions:
                    raise ValueError('Empty native function table')
                # The wrapper keeps the original table alive, so its address
                # cannot be reused while this binding is installed.
                functions[0] = partial(functions[0])
                functions[0]._paralix_table = native_key
            offset = len(self._bindings)
            self._bindings.extend(functions)
            return offset

    def _installation(self):
        return tuple(self._bindings)

    def _check_locked(self):
        super()._check_locked()
        if self._executor is not None:
            return
        if mp.current_process().daemon:
            raise RuntimeError('A daemon process cannot start a process pool')

    def _check_start(self):
        if self._executor is None and self._method == 'fork':
            _check_fork_host(self)

    def _prepare(self):
        if self._executor is not None:
            return self._executor

        from . import _worker as worker
        context = mp.get_context(self._method)
        stop = context.RawArray('B', 1)
        starts = context.RawArray('d', self.parallelism)
        startup = context.Semaphore(0), context.Event()
        executor = self._create(ProcessPoolExecutor, mp_context=context, initializer=worker.install,
                                initargs=(self._installation(), stop, starts, startup, len(self._bindings)))
        try:
            if getattr(executor, '_max_tasks_per_child', None) is not None:
                raise ValueError('ProcessPool requires persistent worker processes')
            if self._method == 'fork':
                _check_fork_host(self)
            # Keep all probes outstanding together until each process has
            # bound its own channel, including on lazily started executors.
            ready, release = startup
            try:
                probes = [executor.submit(worker.started, slot) for slot in range(self.parallelism)]
                deadline = monotonic() + _STARTUP_SECONDS
                for probe in probes:
                    while not ready.acquire(timeout=0.1):
                        _check_startup(deadline)
                        for member in probes:
                            if member.done():
                                member.result()
                                raise RuntimeError('Worker exited during startup')
            finally:
                release.set()
            pending = set(probes)
            pipes = {}
            while pending:
                _check_startup(deadline)
                for probe in _finished(pending):
                    pipes[probe] = probe.result()
                    pending.remove(probe)
            # Probe order identifies the shared clock, regardless of exit order.
            self._pipes.extend(pipes[probe] for probe in probes)
            self._executor, self._stop, self._starts = executor, stop, starts
        except BaseException as error:
            self._executor = None
            try:
                _discard(executor)
            except BaseException as cleanup:
                error.add_note(f'Executor shutdown failed: {cleanup}')
            raise
        return executor

    def _cancel_prefork(self):
        # Invalid costs or other preparation errors must leave registration
        # open. Never reuse a snapshot that may now lack new bindings.
        try:
            self._shutdown()
        finally:
            with self._lock:
                self._frozen = False

    def _shutdown(self):
        for pipe in self._pipes:
            pipe.close()
        self._pipes.clear()
        self._stop = self._starts = None
        super()._shutdown()


def Custom(parallelism, executor_factory, *, process_start_method=None,
           pull_batch_size=None, pull_threshold=None):
    """Supply an executor factory for the shared or isolated member entry."""
    if not callable(executor_factory):
        raise TypeError('Expected an executor factory')
    flow = dict(pull_batch_size=pull_batch_size, pull_threshold=pull_threshold)
    pool = (ThreadPool(parallelism, **flow) if process_start_method is None else
            ProcessPool(parallelism, process_start_method=process_start_method, **flow))
    pool._factory = executor_factory
    return pool
