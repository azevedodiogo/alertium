import argparse
from pathlib import Path
import signal
import sys
import threading
import time


PROCESS_STARTED = time.monotonic()

if sys.version_info < (3, 10):
    raise SystemExit("Python 3.10 or newer is required")

from .Broker import Broker
from .Publisher import Publisher
from .Subscriber import Subscriber
from .common.Config import BrokerConfig, PublisherConfig, SubscriberConfig, read_config
from .common.Messages import Role, valid_identifier
from .common.Runtime import Runtime
from .common.Validation import validate_run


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
    parser.add_argument("--validate-publisher", nargs=3, action="append", default=[], metavar=("ID", "CONFIG", "LOG"))
    parser.add_argument("--validate-subscriber", nargs=3, action="append", default=[], metavar=("ID", "CONFIG", "LOG"))
    arguments = parser.parse_args()
    if not valid_identifier(arguments.identifier):
        parser.error("--id must be a nonempty token without whitespace or NUL")
    role = Role[arguments.role.upper()]
    validation_requested = bool(arguments.validate_publisher or arguments.validate_subscriber)
    if validation_requested and role != Role.BROKER:
        parser.error("Log validation runs at broker termination")
    if validation_requested and not (arguments.validate_publisher and arguments.validate_subscriber):
        parser.error("Log validation requires both --validate-publisher and --validate-subscriber")
    try:
        config = read_config(arguments.config, role)
        run(role, arguments.identifier, config)
    except (OSError, ValueError, RuntimeError) as exc:
        print(f"{arguments.identifier}: {exc}", file=sys.stderr)
        raise SystemExit(1) from exc
    if validation_requested:
        raise SystemExit(validate_run(arguments.validate_publisher, arguments.validate_subscriber))


if __name__ == "__main__":
    main()
