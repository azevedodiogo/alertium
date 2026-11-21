import time

from src.protocols.eventcast.reliability import SendWindow, WINDOW_SIZE


# Leva a janela de congestionamento ao limite do protocolo e agenda o destino.
def warm_window(sender, address):
    with sender._changed:
        sender._send_windows.setdefault(address, SendWindow()).congestion.cwnd = float(WINDOW_SIZE)
        sender._schedule(address, time.monotonic())


# Reúne as transmissões em fila e em trânsito para as verificações.
def pending_transmissions(transport):
    return [pending for window in transport._send_windows.values() for pending in (*window.queued, *window.inflight.values())]
