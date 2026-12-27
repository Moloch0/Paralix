"""Single-node execution over a prepared function table or a fixed callable."""
from dataclasses import dataclass
from pathlib import Path
from types import MappingProxyType

from . import _paralix
from ._paralix import Serial, Native, OpenMP
from .backend import ThreadPool, ProcessPool, Custom
from .execution import validate
from .failure import TaskFailure


def get_include():
    for root in (Path(_paralix.__file__).parent, Path(__file__).parents[2]):
        if (root / 'include/paralix/paralix.hpp').is_file():
            return str(root / 'include')
    raise RuntimeError('Paralix headers are unavailable')


@dataclass(frozen=True, slots=True)
class FunctionCall:
    runtime: 'Runtime'
    f: int
    row: object


@dataclass(frozen=True, slots=True, eq=False)
class Runtime:
    functions: tuple
    indices: MappingProxyType

    def __init__(self, entries):
        object.__setattr__(self, 'functions', tuple(entries.values()))
        object.__setattr__(self, 'indices', MappingProxyType({name: i for i, name in enumerate(entries)}))

    def call(self, name, *args, **kwargs):
        return FunctionCall(self, self.indices[name], _paralix.Arguments(args, kwargs))


class FunctionModule:
    def __init__(self):
        self._entries = {}
        self._prepared = None

    def add(self, name, function):
        if not isinstance(name, str) or not name or name in self._entries or not callable(function):
            raise ValueError('Invalid or duplicate function')
        self._entries[name] = function
        self._prepared = None
        return len(self._entries) - 1

    def prepare(self):
        if self._prepared is None:
            self._prepared = Runtime(self._entries)
        return self._prepared


class Processor:
    def __init__(self, function, backend=None, *, fail_fast=False, timeout=None, on_timing=None):
        self._backend = backend if backend is not None else Serial()
        self.fail_fast, self.timeout, self.on_timing = fail_fast, timeout, on_timing
        self._runtime = function if isinstance(function, Runtime) else None
        self._target = function.functions if self._runtime is not None else function
        entries = self._target if self._runtime is not None else (function,)
        if not entries or not all(map(callable, entries)):
            raise TypeError('Expected an executable function table')
        validate(self.backend)
        self._offset = self.backend._install_table(entries) if isinstance(self.backend, ProcessPool) else None

    @property
    def backend(self):
        return self._backend

    @property
    def runtime(self):
        return self._runtime

    def __call__(self, inputs, *, receive=None):
        return _paralix.run(inputs, self._target, self.runtime, self.backend, self._offset,
                            receive, self.fail_fast, self.timeout, self.on_timing)


__all__ = ['Serial', 'Native', 'OpenMP', 'ThreadPool', 'ProcessPool', 'Custom', 'Processor',
           'FunctionModule', 'FunctionCall', 'Runtime', 'TaskFailure', 'get_include']
