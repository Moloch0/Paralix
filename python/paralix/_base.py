"""Shared registration and lifetime rules for Python backends."""
from threading import Lock
from typing import Self


class _Backend:
    __slots__ = ('__weakref__', '_lock', '_bindings', '_frozen', '_busy', '_closed')

    def __init__(self):
        self._lock = Lock()
        self._bindings = []
        self._frozen = self._busy = self._closed = False

    def __copy__(self):
        raise TypeError('Backends cannot be copied. Share the original backend instead.')

    def __deepcopy__(self, memo):
        return self.__copy__()

    def _check_registration_locked(self):
        if self._closed or self._frozen:
            raise RuntimeError('Backend registration is closed')

    def _check_registration(self):
        with self._lock:
            self._check_registration_locked()

    def _validate_binding(self, function):
        pass

    def _bind(self, function):
        with self._lock:
            self._check_registration_locked()
            self._validate_binding(function)
            index = len(self._bindings)
            self._bindings.append(function)
            return index

    def _check_locked(self):
        if self._closed:
            raise RuntimeError(f'{type(self).__name__} is closed')
        if self._busy:
            raise RuntimeError(f'{type(self).__name__} is already in use')

    def _check(self):
        with self._lock:
            self._check_locked()

    def _reserve(self):
        with self._lock:
            self._check_locked()
            self._busy = True

    def _freeze_registration(self):
        with self._lock:
            self._frozen = True

    def _check_start(self):
        pass

    def _activate(self, *args, freeze=True, initial_only=False):
        with self._lock:
            if initial_only and self._frozen:
                return None
            self._check_start()
            if freeze:
                self._frozen = True
        try:
            return self._prepare(*args)
        except BaseException as error:
            try:
                self._retire()
            except BaseException as cleanup:
                error.add_note(f'Backend startup cleanup failed: {cleanup}')
            raise

    def _release(self):
        with self._lock:
            self._busy = False

    def _retire(self):
        self._close(active=True)

    def _close(self, *, active):
        with self._lock:
            if self._closed:
                return
            if self._busy and not active:
                raise RuntimeError('Cannot close a backend during an active call')
            self._closed = True
        # Decrefs, executor joins and scheduler calls may run arbitrary code.
        try:
            self._shutdown()
        finally:
            self._bindings.clear()

    def close(self) -> None:
        self._close(active=False)

    def __enter__(self) -> Self:
        with self._lock:
            if self._closed:
                raise RuntimeError(f'{type(self).__name__} is closed')
        return self

    def __exit__(self, exc_type, exc, tb):
        try:
            self.close()
        except BaseException as cleanup:
            if exc is None:
                raise
            exc.add_note(f'Backend close failed: {cleanup}')

    def __del__(self):
        try:
            self.close()
        except BaseException:
            pass
