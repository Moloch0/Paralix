from dataclasses import dataclass
import traceback


@dataclass(frozen=True, slots=True)
class TaskFailure:
    message: str
    traceback: str | None = None


def execution_failure(exc):
    message = type(exc).__name__
    trace = None
    try:
        detail = str(exc)
        if detail:
            message += ': ' + detail
        if exc.__traceback__ is not None:
            trace = ''.join(traceback.format_exception(exc))
    except BaseException:
        pass
    return TaskFailure(message, trace)
