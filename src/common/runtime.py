# Paragem cooperativa do processo e supervisão das suas threads.

from collections.abc import Callable
import threading
import time


POLL_INTERVAL = 0.05


# Coordena as threads e guarda a primeira falha em segundo plano.
class Runtime:
    # Inicializa o sinal de paragem, o prazo e a lista de threads.
    def __init__(self, stop: threading.Event, deadline: float | None = None):
        self.stop = stop
        self.deadline = deadline
        self._lock = threading.Lock()
        self._threads: list[threading.Thread] = []
        self._failure: Exception | None = None

    # Verifica se foi pedida a paragem ou se o prazo do processo expirou.
    def stopping(self) -> bool:
        return self.stop.is_set() or (
            self.deadline is not None and time.monotonic() >= self.deadline
        )

    # Espera por um instante monótono, pela paragem ou pelo fecho da sessão.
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

    # Espera um intervalo relativo respeitando as regras de paragem.
    def wait(self, seconds: float, closed: threading.Event | None = None) -> bool:
        return self.wait_until(time.monotonic() + seconds, closed)

    # Inicia e regista uma thread supervisionada.
    def start_thread(self, name: str, action: Callable[[], None]) -> threading.Thread:
        # Executa a tarefa da thread e comunica falhas inesperadas.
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

    # Guarda a primeira falha de uma thread e sinaliza a paragem.
    def fail(self, error: Exception) -> None:
        with self._lock:
            if self._failure is None:
                self._failure = error
        self.stop.set()

    # Propaga ao chamador a primeira falha registada.
    def raise_failure(self) -> None:
        with self._lock:
            failure = self._failure
        if failure is not None:
            raise failure

    # Espera pelas threads registadas, exceto a que fez a chamada.
    def join_threads(self) -> None:
        with self._lock:
            threads = list(self._threads)
        for thread in threads:
            if thread is not threading.current_thread():
                thread.join()
