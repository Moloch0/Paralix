"""Importable process entry points. Each process receives the complete function table once."""
from io import BytesIO
from socket import socketpair
from struct import Struct
from multiprocessing.reduction import ForkingPickler
import pickle

from . import _paralix
from .backend import _STARTUP_SECONDS
from .failure import execution_failure


# Payload size, position, duration, outcome, message size, traceback size.
_header = Struct('=6Q')


def install(functions, stop, starts, startup, count):
    if len(functions) != count or not all(map(callable, functions)):
        raise RuntimeError('Incomplete or invalid child function table')
    global _functions, _stop, _startup
    _functions, _stop, _startup = functions, stop, (*startup, starts)


def started(slot):
    global _startup, _connection, _clock, _slot, _input
    ready, release, starts = _startup
    _slot = slot
    _clock = memoryview(starts)[slot:slot + 1]
    _startup = None
    # Transfer the parent endpoint once, from the child. Any descriptor
    # sharing helper then belongs to the child and exits with this pool.
    parent, _connection = socketpair()
    _input = _connection.makefile('rb')
    ready.release()
    if not release.wait(timeout=_STARTUP_SECONDS):
        raise TimeoutError('Worker team startup timed out')
    return parent


def _failure(exc, isolated):
    fatal = not isinstance(exc, Exception)
    failure = execution_failure(exc)
    cause = exc
    if isolated:
        try:
            cause = pickle.dumps(cause)
        except BaseException:
            cause = None
    return failure, (fatal, cause)


def _encode(value, protocol=None):
    data = BytesIO()
    ForkingPickler(data, protocol).dump(value)
    return data.getvalue()


def consume(timed, measure):
    """Bracket one borrow with readiness and an explicit end acknowledgement."""
    try:
        _connection.sendall(b'R')
        _paralix.consume(_input, _functions, _stop, _clock if timed else None, measure)
        _connection.sendall(bytes(_header.size))
    except BaseException as exc:
        _input.close()
        _connection.close()
        # The executor can run a borrow in any process. Its submission order
        # does not identify the failing pipe when the Future reports first.
        exc._paralix_slot = _slot
        raise


def send_result(index, reply, ns):
    value, error = reply
    status = message_size = trace_size = 0
    if error is None:
        try:
            data = _encode(value)
        except MemoryError:
            raise
        except BaseException as exc:
            value, error = _failure(exc, True)
    if error is not None:
        fatal, cause = error
        status = 2 if fatal else 1
        message = value.message.encode('utf-8', 'replace')
        trace = (value.traceback or '').encode('utf-8', 'replace')
        message_size, trace_size = len(message), len(trace)
        data = message + trace + (cause or b'')
    duration = (1 << 64) - 1 if ns is None else ns
    _connection.sendall(_header.pack(len(data), index, duration, status, message_size, trace_size))
    _connection.sendall(data)
