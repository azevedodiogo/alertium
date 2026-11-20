"""Cooperative process shutdown and supervision of non-daemon worker threads."""

from collections.abc import Callable
import threading
import time


POLL_INTERVAL = 0.05


class Runtime:
    """Share one stop signal and preserve the first worker failure for the owner."""

    def __init__(self, stop: threading.Event, deadline: float | None = None):
        self.stop = stop
        self.deadline = deadline
        self._lock = threading.Lock()
        self._threads: list[threading.Thread] = []
        self._failure: Exception | None = None

    def stopping(self) -> bool:
        return self.stop.is_set() or (
            self.deadline is not None and time.monotonic() >= self.deadline
        )

    def wait_until(self, instant: float | None, closed: threading.Event | None = None) -> bool:
        while not self.stopping() and not (closed is not None and closed.is_set()):
            now = time.monotonic()
            if instant is not None and now >= instant:
                return True
            interval = POLL_INTERVAL
            if instant is not None:
                interval = min(interval, max(0.0, instant - now))
            if self.deadline is not None:
                interval = min(interval, max(0.0, self.deadline - now))
            self.stop.wait(interval)
        return False

    def wait(self, seconds: float, closed: threading.Event | None = None) -> bool:
        return self.wait_until(time.monotonic() + seconds, closed)

    def start_thread(self, name: str, action: Callable[[], None]) -> threading.Thread:
        def execute() -> None:
            try:
                action()
            except InterruptedError as exc:
                if not self.stopping():
                    self.fail(exc)
            except Exception as exc:
                self.fail(exc)

        thread = threading.Thread(name=name, target=execute, daemon=False)
        with self._lock:
            self._threads.append(thread)
        thread.start()
        return thread

    def fail(self, error: Exception) -> None:
        with self._lock:
            if self._failure is None:
                self._failure = error
        self.stop.set()

    def raise_failure(self) -> None:
        with self._lock:
            failure = self._failure
        if failure is not None:
            raise failure

    def join_threads(self) -> None:
        with self._lock:
            threads = list(self._threads)
        for thread in threads:
            if thread is not threading.current_thread():
                thread.join()
