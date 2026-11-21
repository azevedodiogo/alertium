# Estado de fiabilidade por vizinho, protegido pelo bloqueio do transporte.

from collections import deque
from collections.abc import Callable
from dataclasses import dataclass, field

from .messages import EventMessage, PreparedEvent
from ..errors import ProtocolError


WINDOW_SIZE = 32
INITIAL_RTO = 1.0
MIN_RTO = 0.2
MAX_RTO = 2.0
CLOCK_GRANULARITY = 0.001
ACK_EVERY = 2
ACK_DELAY = 0.02
FAST_RETRANSMIT_THRESHOLD = 3
INITIAL_CWND = 1.0
INITIAL_SSTHRESH = 16.0


# Estima o RTT dos ACKs e a sua variação para adaptar o prazo de reenvio.
@dataclass
class RtoEstimator:
    srtt: float | None = None
    rttvar: float = 0.0
    rto: float = INITIAL_RTO

    # Atualiza as estimativas de RTT e recalcula o timeout dentro dos limites.
    def observe(self, sample: float) -> None:
        sample = max(sample, CLOCK_GRANULARITY)
        if self.srtt is None:
            self.srtt = sample
            self.rttvar = sample / 2
        else:
            self.rttvar = 0.75 * self.rttvar + 0.25 * abs(self.srtt - sample)
            self.srtt = 0.875 * self.srtt + 0.125 * sample
        # Um ACK agrupado pode produzir uma amostra sem a espera no recetor.
        margin = max(ACK_DELAY + CLOCK_GRANULARITY, 4 * self.rttvar)
        self.rto = min(MAX_RTO, max(MIN_RTO, self.srtt + margin))


# Guarda o estado de Slow Start, AIMD e recuperação de perdas por destino.
@dataclass(slots=True)
class CongestionControl:
    cwnd: float = INITIAL_CWND
    ssthresh: float = INITIAL_SSTHRESH
    recovery_until: int | None = None

    # Devolve o valor inteiro utilizável da janela de congestionamento.
    @property
    def window(self) -> int:
        return max(1, min(WINDOW_SIZE, int(self.cwnd)))

    # Usa novos ACKs para fazer crescer a janela ou concluir a recuperação.
    def acknowledged(self, count: int, cumulative: int) -> None:
        if self.recovery_until is not None:
            if cumulative >= self.recovery_until:
                self.recovery_until = None
            return
        # Aumenta por cada nova transmissão confirmada, mesmo com ACKs agrupados.
        for _ in range(count):
            if self.cwnd >= WINDOW_SIZE:
                break
            increase = 1.0 if self.cwnd < self.ssthresh else 1.0 / self.cwnd
            self.cwnd = min(float(WINDOW_SIZE), self.cwnd + increase)

    # Reduz a janela se Fast Retransmit ou timeout indicar uma perda.
    def lost(self, highest_sent: int, timeout: bool) -> None:
        if self.recovery_until is None:
            self.ssthresh = max(2.0, self.cwnd / 2)
            self.cwnd = 1.0 if timeout else self.ssthresh
            self.recovery_until = highest_sent
        elif timeout:
            # Várias perdas na mesma janela dão origem a uma só redução para metade.
            self.cwnd = 1.0


# Guarda o modelo em fila ou o datagrama numerado e o estado de reenvio.
@dataclass(slots=True)
class PendingTransmission:
    prepared: PreparedEvent | None
    message: EventMessage = field(init=False)
    data: bytes = field(init=False)
    attempts: int = 0
    last_sent_at: float = 0.0
    retry_at: float = 0.0
    retry_interval: float = INITIAL_RTO
    later_ack_count: int = 0
    fast_retransmit_pending: bool = False

    # Inicializa a mensagem e os bytes a partir do modelo preparado.
    def __post_init__(self):
        if self.prepared is None:
            raise ValueError("A queued transmission requires a prepared event")
        self.message = self.prepared.message
        self.data = self.prepared.data

    # Atribui a primeira sequência e liberta a referência ao modelo partilhado.
    def assign_sequence(self, sequence: int) -> None:
        if self.prepared is None:
            raise RuntimeError("A transmission sequence can only be assigned once")
        self.message, self.data = self.prepared.assign_sequence(sequence)
        self.prepared = None


# Gere a FIFO, dados em trânsito e estimativas de fiabilidade de um destino.
@dataclass(slots=True)
class SendWindow:
    queued: deque[PendingTransmission] = field(default_factory=deque)
    inflight: dict[int, PendingTransmission] = field(default_factory=dict)
    estimator: RtoEstimator = field(default_factory=RtoEstimator)
    congestion: CongestionControl = field(default_factory=CongestionControl)
    next_sequence: int = 1
    cumulative_ack: int = 0
    last_progress: float | None = None
    timeout_pending: int | None = None
    pending_bytes: int = 0

    # Conta as transmissões em fila ou já numeradas que continuam pendentes.
    @property
    def pending_count(self) -> int:
        return len(self.queued) + len(self.inflight)

    # Verifica se a FIFO pode avançar respeitando os limites das duas janelas.
    @property
    def can_send(self) -> bool:
        return self.timeout_pending is None and bool(self.queued) and self.next_sequence <= self.cumulative_ack + WINDOW_SIZE and len(self.inflight) < self.congestion.window

    # Coloca o datagrama preparado na FIFO e contabiliza os seus bytes.
    def enqueue(self, prepared: PreparedEvent) -> None:
        self.queued.append(PendingTransmission(prepared))
        self.pending_bytes += len(prepared.data)

    # Remove dados em fila excluídos pelo filtro e preserva os envios numerados.
    def discard_queued(self, keep: Callable[[EventMessage], bool]) -> int:
        remaining = deque()
        count = 0
        for pending in self.queued:
            if keep(pending.message):
                remaining.append(pending)
            else:
                self.pending_bytes -= len(pending.data)
                count += 1
        self.queued = remaining
        if not self.pending_count:
            self.last_progress = None
        return count

    # Atribui a próxima sequência à mensagem mais antiga na fila.
    def start_next(self) -> PendingTransmission:
        if self.next_sequence >= 2 ** 32:
            raise ProtocolError("EventCast transmission ID exhausted")
        pending = self.queued.popleft()
        pending.assign_sequence(self.next_sequence)
        self.inflight[self.next_sequence] = pending
        self.next_sequence += 1
        return pending

    # Aplica um ACK válido e devolve quantas transmissões pendentes confirma.
    def acknowledge(self, cumulative: int, mask: int, now: float) -> int | None:
        if cumulative < 0 or cumulative >= self.next_sequence or not 0 <= mask < 2 ** 32:
            return None
        if mask and cumulative + mask.bit_length() >= self.next_sequence:
            return None
        if not mask and cumulative <= self.cumulative_ack:
            return None
        confirmed = []
        for sequence in self.inflight:
            distance = sequence - cumulative - 1
            if sequence <= cumulative or 0 <= distance < WINDOW_SIZE and mask & (1 << distance):
                confirmed.append(sequence)
        if not confirmed and cumulative <= self.cumulative_ack:
            return None
        if confirmed:
            first_sequence = min(self.inflight)
            new_ack_bits = 0
            unambiguous = True
            latest = self.inflight[max(confirmed)]
            for sequence in confirmed:
                pending = self.inflight.pop(sequence)
                self.pending_bytes -= len(pending.data)
                new_ack_bits |= 1 << (sequence - first_sequence)
                unambiguous = unambiguous and pending.attempts == 1
            if unambiguous:
                self.estimator.observe(now - latest.last_sent_at)
            # As sequências em trânsito ocupam até 32 posições. Conta as confirmações
            # posteriores usando operações de bits em vez de comparar todos os pares.
            for sequence, pending in self.inflight.items():
                if pending.attempts == 1:
                    pending.later_ack_count += (new_ack_bits >> (sequence - first_sequence + 1)).bit_count()
                    if pending.later_ack_count >= FAST_RETRANSMIT_THRESHOLD:
                        pending.fast_retransmit_pending = True
            self.last_progress = now if self.pending_count else None
        self.cumulative_ack = max(self.cumulative_ack, cumulative)
        self.congestion.acknowledged(len(confirmed), self.cumulative_ack)
        if self.timeout_pending in confirmed:
            self.timeout_pending = None
        return len(confirmed)


# Guarda as sequências aceites e o prazo do ACK agrupado de uma origem.
@dataclass(slots=True)
class ReceiveWindow:
    cumulative: int = 0
    mask: int = 0
    unconfirmed_receipts: int = 0
    ack_due_at: float | None = None

    # Verifica se a sequência já foi confirmada de forma cumulativa ou seletiva.
    def contains(self, sequence: int) -> bool:
        distance = sequence - self.cumulative - 1
        return distance < 0 or 0 <= distance < WINDOW_SIZE and bool(self.mask & (1 << distance))


