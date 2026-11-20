import argparse
from pathlib import Path
import signal
import sys
import threading
import time


PROCESS_STARTED = time.monotonic()

if sys.version_info < (3, 10):
    raise SystemExit("Python 3.10 or newer is required")

from .nodes.broker import Broker
from .nodes.publisher import Publisher
from .nodes.subscriber import Subscriber
from .common.config import BrokerConfig, PublisherConfig, SubscriberConfig, read_config
from .protocols.subcontrol.messages import Role
from .common.identifiers import valid_identifier
from .common.runtime import Runtime


def run(role: Role, identifier: str, config: BrokerConfig | PublisherConfig | SubscriberConfig) -> None:
    stop = threading.Event()
    deadline = PROCESS_STARTED + config.duration if isinstance(config, (BrokerConfig, SubscriberConfig)) else None
    runtime = Runtime(stop, deadline)
    previous_handlers = {}

    def handle_signal(signum, frame) -> None:
        stop.set()

    for signum in (signal.SIGTERM, signal.SIGINT):
        previous_handlers[signum] = signal.signal(signum, handle_signal)
    try:
        if role == Role.BROKER:
            application = Broker(identifier, config, runtime)
        elif role == Role.PUBLISHER:
            application = Publisher(identifier, config, runtime)
        else:
            application = Subscriber(identifier, config, runtime)
        try:
            application.run(PROCESS_STARTED)
        except InterruptedError:
            pass
    finally:
        stop.set()
        runtime.join_threads()
        for signum, handler in previous_handlers.items():
            signal.signal(signum, handler)
    runtime.raise_failure()


def main() -> None:
    parser = argparse.ArgumentParser(description="Environmental publish/subscribe system")
    parser.add_argument("role", choices=("broker", "publisher", "subscriber"))
    parser.add_argument("--id", required=True, dest="identifier")
    parser.add_argument("--config", required=True, type=Path)
    arguments = parser.parse_args()
    if not valid_identifier(arguments.identifier):
        parser.error("--id must be a nonempty token without whitespace or NUL")
    role = Role[arguments.role.upper()]
    try:
        config = read_config(arguments.config, role)
        run(role, arguments.identifier, config)
    except (OSError, ValueError, RuntimeError) as exc:
        print(f"{arguments.identifier}: {exc}", file=sys.stderr)
        raise SystemExit(1) from exc


if __name__ == "__main__":
    main()
