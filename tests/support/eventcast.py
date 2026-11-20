import time

from src.protocols.eventcast.reliability import SendWindow, WINDOW_SIZE


def warm_window(sender, address):
    # Model a connection whose congestion window already grew to the protocol cap.
    with sender._changed:
        sender._send_windows.setdefault(address, SendWindow()).congestion.cwnd = float(WINDOW_SIZE)
        sender._schedule(address, time.monotonic())


def pending_transmissions(transport):
    return [pending for window in transport._send_windows.values() for pending in (*window.queued, *window.inflight.values())]
