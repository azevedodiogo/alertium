# Mede o tráfego EventCast nas capturas dos emissores da fase 4.

from collections import Counter, defaultdict
from dataclasses import dataclass, field
from ipaddress import IPv4Address
from pathlib import Path
from struct import error as StructError

import dpkt

from src.common.config import BrokerConfig, read_config
from src.common.topic_ids import TopicDictionary, TopicIds
from src.common.topics import matches_filter
from src.protocols.errors import ProtocolError
from src.protocols.eventcast.messages import DATA_HEADER_SIZE, FORWARD_IDS_HEADER_SIZE, EventKind, decode_event
from src.protocols.subcontrol.messages import Function, Operation, Role, decode_control
from src.protocols.subcontrol.peer_messages import PeerPayload, apply_update
from tools.dashboard.experiment import ROOT, archived_phase, load_clients


BROKERS = ("broker1", "broker2", "broker3")
LINKS = tuple(zip(BROKERS, BROKERS[1:]))


# Contabiliza os datagramas enviados num sentido de uma ligação.
@dataclass
class DirectionTraffic:
    forwards: int = 0
    size: int = 0
    sequences: set[int] = field(default_factory=set)
    compact: Counter[TopicIds] = field(default_factory=Counter)


# Reúne as medições dos dois sentidos de uma ligação lógica.
@dataclass(frozen=True)
class LinkTraffic:
    link: str
    forwards: int
    retries: int
    size: int
    text_size: int | None


# Lê os endereços da fase 4, usando as configurações do ensaio quando existem.
def load_brokers(directory: Path) -> dict[str, BrokerConfig]:
    phase = archived_phase(directory)
    source = phase / "config" if phase is not None else (directory / "conf" if (directory / "conf").is_dir() else directory)
    paths = [source / f"{name}.conf" for name in BROKERS]
    if not any(path.exists() for path in paths):
        paths = [ROOT / "core-tests/phase-4/config" / path.name for path in paths]
    brokers = {name: read_config(path, Role.BROKER) for name, path in zip(BROKERS, paths)}
    addresses = {broker.bind for broker in brokers.values()}
    if len(addresses) != len(BROKERS) or "0.0.0.0" in addresses:
        raise ValueError("Os três brokers devem ter endereços IPv4 distintos nas configurações.")
    return brokers


# Lê os pacotes IPv4 de uma captura Ethernet em PCAP ou PCAPNG.
def ip_packets(path: Path):
    try:
        with path.open("rb") as source:
            reader = dpkt.pcapng.Reader(source) if path.suffix.lower() == ".pcapng" else dpkt.pcap.Reader(source)
            if reader.datalink() != dpkt.pcap.DLT_EN10MB:
                raise ValueError("É necessária uma captura Ethernet.")
            for _, raw in reader:
                frame = dpkt.ethernet.Ethernet(raw)
                if isinstance(frame.data, dpkt.ip.IP):
                    yield frame.data
    except (dpkt.UnpackError, ValueError, StructError) as exc:
        raise ValueError(f"{path.name}: {exc}") from exc


# Remonta a parte contínua do fluxo TCP sem repetir bytes retransmitidos.
def control_messages(segments: list[tuple[int, bytes]]):
    start = segments[0][0]
    ordered = sorted((((sequence - start + 2**31) % 2**32 - 2**31, data) for sequence, data in segments), key=lambda item: item[0])
    end = ordered[0][0]
    buffer = bytearray()
    for sequence, data in ordered:
        if sequence > end:
            break
        new = data[end - sequence:]
        buffer.extend(new)
        end += len(new)
        while (decoded := decode_control(buffer)) is not None:
            message, consumed = decoded
            del buffer[:consumed]
            yield message


# Estima o tamanho em texto para os mesmos datagramas, incluindo retransmissões.
def text_size(traffic: DirectionTraffic, dictionary: TopicDictionary) -> int | None:
    header_difference = FORWARD_IDS_HEADER_SIZE - DATA_HEADER_SIZE
    try:
        return traffic.size + sum(
            count * (len(dictionary.resolve(ids).encode("utf-8")) - header_difference)
            for ids, count in traffic.compact.items()
        )
    except ProtocolError:
        return None


# Conta cada FORWARD apenas na interface do respetivo broker emissor.
def measure_captures(directory: Path, brokers: dict[str, BrokerConfig]) -> list[LinkTraffic]:
    names = {IPv4Address(broker.bind).packed: name for name, broker in brokers.items()}
    neighbors = set(LINKS) | {(right, left) for left, right in LINKS}
    directions = defaultdict(DirectionTraffic)
    streams = defaultdict(list)
    capture_directory = directory / "captures" if (directory / "captures").is_dir() else directory
    capture_files = [path for path in capture_directory.iterdir() if path.suffix.lower() in (".pcap", ".pcapng")]
    for local, broker in brokers.items():
        captures = [path for path in capture_files if path.stem == local or path.stem.startswith(f"{local}-")]
        if len(captures) != 1:
            raise ValueError(f"É necessária uma captura .pcap ou .pcapng para {local}. Encontrei {len(captures)}.")
        for ip in ip_packets(captures[0]):
            direction = names.get(ip.src), names.get(ip.dst)
            if direction[0] != local or direction not in neighbors:
                continue
            if ip.mf or ip.offset or len(ip) != ip.len:
                raise ValueError(f"{captures[0].name}: pacote entre brokers fragmentado ou truncado.")
            remote = brokers[direction[1]]
            segment = ip.data
            if isinstance(segment, dpkt.tcp.TCP) and segment.data:
                if segment.sport == broker.control_port or segment.dport == remote.control_port:
                    streams[direction, segment.sport, segment.dport].append((segment.seq, segment.data))
            elif isinstance(segment, dpkt.udp.UDP):
                if (segment.sport, segment.dport) != (broker.data_port, remote.data_port):
                    continue
                event = decode_event(segment.data)
                if event.kind == EventKind.FORWARD:
                    traffic = directions[direction]
                    traffic.forwards += 1
                    traffic.size += len(segment.data)
                    traffic.sequences.add(event.transmission_id)
                    if event.topic_ids:
                        traffic.compact[event.topic_ids] += 1

    dictionaries = defaultdict(TopicDictionary)
    for (direction, _, _), segments in streams.items():
        # Só as declarações são necessárias para reconstruir nomes de tópicos.
        try:
            for message in control_messages(segments):
                if (message.operation == Operation.ANNOUNCE and message.function == Function.REQUEST
                        and message.peer_data[:1] in (bytes([PeerPayload.DEFINE]), bytes([PeerPayload.DEFINE_FILTER]))):
                    apply_update(message.peer_data, dictionaries[direction], withdraw=False)
        except ProtocolError:
            # Uma captura parcial pode começar a meio de uma mensagem de controlo.
            continue

    result = []
    for left, right in LINKS:
        direct, reverse = (left, right), (right, left)
        first, second = directions[direct], directions[reverse]
        forwards = first.forwards + second.forwards
        estimates = (text_size(first, dictionaries[direct]), text_size(second, dictionaries[reverse]))
        result.append(LinkTraffic(
            f"{left}–{right}", forwards, forwards - len(first.sequences) - len(second.sequences),
            first.size + second.size, None if None in estimates else sum(estimates),
        ))
    return result


# Calcula o mínimo seletivo para a carga e os filtros de um cenário estático.
def selective_minimum(directory: Path, brokers: dict[str, BrokerConfig]) -> list[int] | None:
    publishers = load_clients(directory, "pub", Role.PUBLISHER)
    subscribers = load_clients(directory, "sub", Role.SUBSCRIBER)
    if not publishers or not subscribers or any(config.actions for config in subscribers.values()):
        return None
    positions = {(brokers[name].bind, brokers[name].control_port): index for index, name in enumerate(BROKERS)}
    if any(config.broker_control not in positions for config in (*publishers.values(), *subscribers.values())):
        raise ValueError("Uma configuração de cliente indica um broker fora da topologia da fase 4.")
    required = [0] * len(LINKS)
    for publisher in publishers.values():
        source = positions[publisher.broker_control]
        for flow in publisher.publish:
            destinations = [positions[config.broker_control] for config in subscribers.values()
                            if any(matches_filter(item.topic_filter, flow.topic) for item in config.subscribe)]
            left, right = min([source, *destinations]), max([source, *destinations])
            for link in range(left, right):
                required[link] += flow.count
    return required
