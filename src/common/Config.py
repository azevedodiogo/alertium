from dataclasses import dataclass
from ipaddress import IPv4Address
import math
from pathlib import Path

from .Messages import Operation, Role, valid_filter, valid_topic


Endpoint = tuple[str, int]


@dataclass(frozen=True)
class PublishFlow:
    topic: str
    qos: int
    count: int
    rate: float


@dataclass(frozen=True)
class Subscription:
    topic_filter: str
    qos: int


@dataclass(frozen=True)
class TimedAction:
    seconds: float
    operation: Operation
    topic_filter: str
    qos: int = 1


@dataclass(frozen=True)
class BrokerConfig:
    bind: str
    control_port: int
    data_port: int
    duration: float
    evict_after: float
    peers: tuple[Endpoint, ...]


@dataclass(frozen=True)
class PublisherConfig:
    broker_control: Endpoint
    log: Path
    start_after: float
    drain: float
    publish: tuple[PublishFlow, ...]


@dataclass(frozen=True)
class SubscriberConfig:
    broker_control: Endpoint
    log: Path
    duration: float
    subscribe: tuple[Subscription, ...]
    actions: tuple[TimedAction, ...]


def number(value: str, *, positive: bool = False) -> float:
    parsed = float(value)
    if not math.isfinite(parsed) or parsed < 0 or (positive and parsed == 0):
        raise ValueError(f"Invalid nonnegative number: {value}")
    return parsed


def port(value: str) -> int:
    parsed = int(value)
    if not 1 <= parsed <= 65535:
        raise ValueError(f"Invalid port: {value}")
    return parsed


def endpoint(value: str) -> Endpoint:
    address, separator, port_text = value.rpartition(":")
    if not separator:
        raise ValueError(f"Expected IPv4:port: {value}")
    return str(IPv4Address(address)), port(port_text)


def qos_value(value: str) -> int:
    parsed = int(value)
    if parsed not in (1, 2):
        raise ValueError("QoS must be 1 or 2")
    return parsed


def options(value: str, names: set[str]) -> tuple[str, dict[str, str]]:
    tokens = value.split()
    if not tokens:
        raise ValueError("Empty configuration value")
    result: dict[str, str] = {}
    for token in tokens[1:]:
        name, separator, content = token.partition("=")
        if not separator or not content or name in result:
            raise ValueError(f"Invalid option: {token}")
        result[name] = content
    if result.keys() != names:
        raise ValueError(f"Expected options: {', '.join(sorted(names))}")
    return tokens[0], result


def read_config(path: Path, role: Role, *, log_override: Path | None = None) -> BrokerConfig | PublisherConfig | SubscriberConfig:
    required = {
        Role.BROKER: {"bind", "control_port", "data_port", "duration", "evict_after"},
        Role.PUBLISHER: {"broker_control", "log", "start_after", "drain"},
        Role.SUBSCRIBER: {"broker_control", "log", "duration"},
    }[role]
    repeated = {
        Role.BROKER: {"peer"},
        Role.PUBLISHER: {"publish"},
        Role.SUBSCRIBER: {"subscribe", "at"},
    }[role]
    values: dict[str, list[str]] = {key: [] for key in required | repeated}
    for line_number, raw in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
        line = raw.partition("#")[0].strip()
        if not line:
            continue
        key, separator, value = line.partition("=")
        key, value = key.strip(), value.strip()
        if not separator or key not in values or not value:
            raise ValueError(f"Invalid configuration line {line_number}")
        if key in required and values[key]:
            raise ValueError(f"Repeated key: {key}")
        values[key].append(value)
    missing = sorted(key for key in required if not values[key])
    if missing:
        raise ValueError(f"Missing configuration keys: {', '.join(missing)}")

    def scalar(key: str) -> str:
        value, _ = options(values[key][0], set())
        return value

    if role == Role.BROKER:
        return BrokerConfig(
            str(IPv4Address(scalar("bind"))), port(scalar("control_port")),
            port(scalar("data_port")), number(scalar("duration")),
            number(scalar("evict_after")), tuple(endpoint(value) for value in values["peer"]),
        )

    broker = endpoint(scalar("broker_control"))
    log = log_override if log_override is not None else Path(scalar("log"))
    if not log.is_absolute() or not log.parent.is_dir():
        raise ValueError("The log path must be absolute and its directory must exist")
    if role == Role.PUBLISHER:
        flows = []
        for value in values["publish"]:
            topic, fields = options(value, {"qos", "count", "rate"})
            count = int(fields["count"])
            if not valid_topic(topic) or count < 0:
                raise ValueError(f"Invalid publication flow: {value}")
            flows.append(PublishFlow(topic, qos_value(fields["qos"]), count, number(fields["rate"], positive=True)))
        return PublisherConfig(broker, log, number(scalar("start_after")), number(scalar("drain")), tuple(flows))

    subscriptions = []
    for value in values["subscribe"]:
        topic_filter, fields = options(value, {"qos"})
        if not valid_filter(topic_filter):
            raise ValueError(f"Invalid subscription filter: {topic_filter}")
        subscriptions.append(Subscription(topic_filter, qos_value(fields["qos"])))
    actions = []
    for value in values["at"]:
        tokens = value.split()
        names = {token.partition("=")[0] for token in tokens[1:]}
        if names not in ({"subscribe", "qos"}, {"unsubscribe"}):
            raise ValueError(f"Invalid timed action: {value}")
        seconds, fields = options(value, names)
        subscribing = "subscribe" in fields
        topic_filter = fields["subscribe" if subscribing else "unsubscribe"]
        if not valid_filter(topic_filter):
            raise ValueError(f"Invalid action filter: {topic_filter}")
        actions.append(TimedAction(
            number(seconds), Operation.SUBSCRIBE if subscribing else Operation.UNSUBSCRIBE,
            topic_filter, qos_value(fields["qos"]) if subscribing else 1,
        ))
    return SubscriberConfig(broker, log, number(scalar("duration")), tuple(subscriptions), tuple(actions))
