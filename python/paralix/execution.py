"""Team startup, joining and process pipes. The caller owns all reservations."""
import multiprocessing as mp
from multiprocessing.connection import wait
import pickle
from queue import Empty, SimpleQueue
import socket
from threading import Condition, Thread
from time import monotonic

from .backend import ProcessPool, _finished, _check_startup, _STARTUP_SECONDS, _DRAIN_SECONDS
from . import _worker as worker
from ._paralix import stopped


def validate(config):
    if isinstance(config, ProcessPool):
        method = config.process_start_method
        if not isinstance(method, str):
            raise TypeError('process_start_method must be a string')
        if method not in mp.get_all_start_methods():
            raise ValueError(f'Unsupported process start method {method!r}')


def prefork(config):
    if isinstance(config, ProcessPool) and config.process_start_method == 'fork':
        return config._activate(initial_only=True) is not None
    return False


def _join(config, members, fail, retire):
    # Once borrowed callbacks have left, an unfulfilled Future must not
    # prevent retirement. Failed launches may not even have all Futures.
    if not retire:
        try:
            pending = set(members)
            deadline = monotonic() + _DRAIN_SECONDS
            while pending:
                for member in _finished(pending):
                    pending.remove(member)
                    member.result()
                if pending and monotonic() >= deadline:
                    raise TimeoutError('Executor did not finish its member Future')
            return
        except BaseException as exc:
            fail(exc)
    config._retire()


def run_threads(config, ready, consume, fail):
    gate = Condition()
    members = []
    entered = 0
    launch = None

    def member():
        nonlocal entered
        with gate:
            entered += 1
            gate.notify_all()
            gate.wait_for(lambda: launch is not None)
        try:
            if launch:
                consume()
        except BaseException as exc:
            fail(exc)
        finally:
            with gate:
                entered -= 1
                gate.notify_all()

    try:
        executor = config._activate(freeze=False)
        for _ in range(config.parallelism):
            members.append(executor.submit(member))
        deadline = monotonic() + _STARTUP_SECONDS
        with gate:
            while entered != len(members):
                gate.wait(.1)
                _check_startup(deadline)
                for future in members:
                    if future.done():
                        future.result()
                        raise RuntimeError('Worker exited during startup')
        ready(config.parallelism)
        launch = True
    except BaseException as exc:
        fail(exc)
    finally:
        # A submit interrupted after enqueue may have no corresponding Future.
        # Even a late entrant sees the closed gate and never touches consume.
        with gate:
            if launch is None:
                launch = False
            gate.notify_all()
        # Only borrowed callbacks require a real join. A stuck Future cannot
        # extend this lifetime after its callback has returned.
        while launch and entered:
            try:
                with gate:
                    gate.wait_for(lambda: not entered, timeout=.1)
            except BaseException as exc:
                fail(exc)
        _join(config, members, fail, not launch)


def _decode(data):
    try:
        return pickle.loads(data), None
    except MemoryError:
        raise
    except BaseException as exc:
        return worker._failure(exc, False)


class _ExecutorIO:
    """One outstanding position per duplex pipe. Only idle pipes can pull."""
    def __init__(self, config, fail, position, ending):
        self.config = config
        self.fail = fail
        self.position = position
        self.idle = SimpleQueue()
        self.members = []
        self.callbacks = Condition()
        self.receiving = False
        self.ending = ending
        self.retire = True

    def _exited(self, member):
        # This can run while take() is asleep. Futures become done before
        # their callbacks return, so close() detaches fail under the same lock.
        with self.callbacks:
            if self.fail is None:
                return
            try:
                member.result()
                if not self.ending(False):
                    raise RuntimeError('Worker exited before END')
            except BaseException as exc:
                slot = getattr(exc, '_paralix_slot', None)
                index = None
                if type(slot) is int and 0 <= slot < len(self.config._pipes):
                    index = self.position(slot)
                self.fail(exc, index)
                self._abort()

    def start(self, timed, measure):
        executor = self.config._activate()
        self.stop = self.config._stop
        for _ in self.config._pipes:
            member = executor.submit(worker.consume, timed, measure)
            self.members.append(member)
            member.add_done_callback(self._exited)
        pending = set(self.config._pipes)
        deadline = monotonic() + _STARTUP_SECONDS
        while pending:
            _check_startup(deadline)
            for pipe in wait(pending, .1):
                if pipe.recv(1) != b'R':
                    raise RuntimeError('Missing member readiness')
                pending.remove(pipe)

    def _abort(self):
        self.retire = True
        for pipe in self.config._pipes:
            try:
                pipe.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

    def serve(self, take, deliver, watch, read):
        def handoff(slot, index, data, ns):
            if not stopped(self.stop):
                try:
                    deliver(index, _decode(data) if isinstance(data, bytes) else data, ns)
                    self.idle.put(slot)
                except BaseException as exc:
                    self.fail(exc, index)

        def opened():
            for slot in range(len(self.config._pipes)):
                self.idle.put(slot)

        def receive():
            # A late thread must not enter borrowed callbacks after abort.
            with self.callbacks:
                if not self.receiving:
                    return
            try:
                read([pipe.fileno() for pipe in self.config._pipes], opened, handoff)
            except BaseException as exc:
                self.fail(exc)
                self._abort()
            finally:
                with self.callbacks:
                    self.receiving = False
                    self.callbacks.notify_all()

        with self.callbacks:
            Thread(target=receive).start()
            self.receiving = True
            self.retire = False
        while not stopped(self.stop):
            try:
                slot = self.idle.get(timeout=.1)
            except Empty:
                continue
            item = take()
            if item is None or stopped(self.stop):
                break
            index, entry, row = item
            try:
                try:
                    data = worker._encode(row)
                except MemoryError:
                    raise
                except BaseException as exc:
                    deliver(index, worker._failure(exc, False), None)
                    self.idle.put(slot)
                    continue
                if stopped(self.stop):
                    break
                watch(index, slot)
                try:
                    self.config._pipes[slot].sendall(pickle.dumps((index, entry, data)))
                except BaseException:
                    self.retire = True
                    raise
            except BaseException as exc:
                self.fail(exc, index)
                break

    def close(self):
        slot = None
        try:
            self.ending(True)
            if not self.retire:
                marker = pickle.dumps(None)
                for slot, pipe in enumerate(self.config._pipes):
                    pipe.sendall(marker)
        except BaseException as exc:
            self.retire = True
            self.fail(exc, self.position(slot) if slot is not None else None)
        if self.retire:
            self._abort()
        while self.receiving:
            try:
                with self.callbacks:
                    self.callbacks.wait_for(lambda: not self.receiving, timeout=.1)
            except BaseException as exc:
                self.fail(exc)
        # All replies are accounted for or the pipes have been aborted.
        # From here the caller alone observes exits and owns retirement.
        with self.callbacks:
            fail, self.fail = self.fail, None
            self.position = self.ending = None
        try:
            _join(self.config, self.members, fail, self.retire)
        finally:
            self.members.clear()


def run_processes(config, ready, take, deliver, fail, timed, measure, watch, position, read, ending):
    io = _ExecutorIO(config, fail, position, ending)
    try:
        io.start(timed, measure)
        ready(config.parallelism, io.stop, config._starts)
        io.serve(take, deliver, watch, read)
    except BaseException as exc:
        fail(exc)
    finally:
        io.close()


def restore(cause, failure, index):
    if isinstance(cause, bytes):
        try:
            cause = pickle.loads(cause)
        except BaseException:
            cause = None
    if not isinstance(cause, BaseException):
        cause = RuntimeError(f'Input {index} failed. {failure.message}')
    if failure is not None and cause.__traceback__ is None and failure.traceback:
        cause.add_note(failure.traceback)
    return cause
