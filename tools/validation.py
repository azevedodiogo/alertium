# Compara os registos recolhidos com os filtros estáticos e o QoS efetivo.

from collections import Counter
from dataclasses import dataclass
from pathlib import Path

from src.common.config import PublisherConfig, SubscriberConfig, read_config
from src.protocols.subcontrol.messages import Role
from src.common.identifiers import valid_identifier
from src.common.topics import matching_qos, valid_topic


PublicationKey = tuple[str, str]


# Guarda as entregas esperadas, diferenças e repetições de um subscritor.
@dataclass(frozen=True)
class SubscriberResult:
    identifier: str
    expected: int
    delivered: int
    missing: int
    unexpected: int
    g1_repeats: int
    g2_repeats: int

    # Verifica se o subscritor recebeu as entregas esperadas e respeitou G2.
    @property
    def passed(self) -> bool:
        return self.missing == 0 and self.unexpected == 0 and self.g2_repeats == 0


# Reúne os resultados de subscritores e os erros nos registos de publicadores.
@dataclass(frozen=True)
class ValidationResult:
    subscribers: tuple[SubscriberResult, ...]
    publisher_errors: tuple[str, ...]

    # Verifica se todos os participantes passaram a validação.
    @property
    def passed(self) -> bool:
        return not self.publisher_errors and all(result.passed for result in self.subscribers)


# Valida as linhas e conta-as por tópico e ID de publicação.
def read_log(path: Path, identifier: str) -> Counter[PublicationKey]:
    if not valid_identifier(identifier):
        raise ValueError(f"Invalid participant ID: {identifier}")
    publications: Counter[PublicationKey] = Counter()
    with path.open(encoding="utf-8") as log:
        for number, line in enumerate(log, 1):
            fields = line.split()
            if len(fields) != 4:
                raise ValueError(f"{path}:{number}: expected four log fields")
            timestamp, sender, topic, publication_id = fields
            if sender != identifier or not valid_topic(topic):
                raise ValueError(f"{path}:{number}: invalid participant ID or topic")
            if not timestamp.isascii() or not timestamp.isdecimal() or not publication_id.isascii() or not publication_id.isdecimal() or not 1 <= int(publication_id) < 2 ** 32:
                raise ValueError(f"{path}:{number}: invalid timestamp or publication ID")
            # Preserva o texto original do ID para comparar a mesma representação nos registos.
            publications[topic, publication_id] += 1
    return publications


# Compara os registos de publicadores e subscritores com a configuração e o QoS.
def validate_logs(publishers: dict[str, PublisherConfig], subscribers: dict[str, SubscriberConfig]) -> ValidationResult:
    if not publishers or not subscribers:
        raise ValueError("Provide at least one publisher and one subscriber")
    publications: Counter[PublicationKey] = Counter()
    owners: dict[str, str] = {}
    flow_qos: dict[str, int] = {}
    publisher_errors = []
    for identifier, config in publishers.items():
        expected_counts: Counter[str] = Counter()
        for flow in config.publish:
            owner = owners.get(flow.topic)
            if owner is not None and owner != identifier:
                raise ValueError(f"Topic shared by different publishers: {flow.topic}")
            if flow.topic in flow_qos and flow_qos[flow.topic] != flow.qos:
                raise ValueError(f"Conflicting flow QoS for topic: {flow.topic}")
            owners[flow.topic] = identifier
            flow_qos[flow.topic] = flow.qos
            expected_counts[flow.topic] += flow.count
        rows = read_log(config.log, identifier)
        observed_counts: Counter[str] = Counter()
        for (topic, publication_id), count in rows.items():
            observed_counts[topic] += count
            if count > 1:
                publisher_errors.append(f"{identifier}: publication repeated in source log: {topic} {publication_id}")
        for topic in expected_counts.keys() | observed_counts.keys():
            if expected_counts[topic] != observed_counts[topic]:
                publisher_errors.append(f"{identifier}: {topic}: expected {expected_counts[topic]} publications, logged {observed_counts[topic]}")
        publications.update(rows)

    results = []
    for identifier, config in subscribers.items():
        if config.actions:
            raise ValueError("Timed subscriptions require session/capture evidence; this validator supports static subscriptions only")
        filters: dict[str, int] = {}
        for subscription in config.subscribe:
            filters[subscription.topic_filter] = max(filters.get(subscription.topic_filter, 1), subscription.qos)
        expected: dict[PublicationKey, int] = {}
        for key in publications:
            topic, _ = key
            qos = matching_qos(filters, topic)
            if qos and topic in flow_qos:
                expected[key] = min(flow_qos[topic], qos)
        delivered = read_log(config.log, identifier)
        missing = sum(delivered[key] == 0 for key in expected)
        unexpected = sum(count for key, count in delivered.items() if key not in expected)
        g1_repeats = sum(max(0, delivered[key] - 1) for key, qos in expected.items() if qos == 1)
        g2_repeats = sum(max(0, delivered[key] - 1) for key, qos in expected.items() if qos == 2)
        results.append(SubscriberResult(identifier, len(expected), delivered.total(), missing, unexpected, g1_repeats, g2_repeats))
    return ValidationResult(tuple(results), tuple(publisher_errors))


# Carrega os registos recolhidos e apresenta os resultados no terminal.
def validate_run(publishers: list[list[str]], subscribers: list[list[str]]) -> int:
    try:
        participants = []
        for entries, role in ((publishers, Role.PUBLISHER), (subscribers, Role.SUBSCRIBER)):
            configs = {}
            for identifier, config, log in entries:
                if identifier in configs:
                    raise ValueError(f"Duplicate participant ID in validation arguments: {identifier}")
                configs[identifier] = read_config(Path(config).resolve(), role, log_override=Path(log).resolve())
            participants.append(configs)
        result = validate_logs(*participants)
    except (OSError, ValueError) as exc:
        print(f"VALIDATION ERROR: {exc}")
        return 2
    for error in result.publisher_errors:
        print(f"FAIL: {error}")
    for subscriber in result.subscribers:
        status = "PASS" if subscriber.passed else "FAIL"
        print(f"{status} {subscriber.identifier}: expected={subscriber.expected} delivered={subscriber.delivered} missing={subscriber.missing} unexpected={subscriber.unexpected} G1_repeats={subscriber.g1_repeats} G2_repeats={subscriber.g2_repeats}")
    print("VALIDATION PASSED" if result.passed else "VALIDATION FAILED")
    return 0 if result.passed else 1
