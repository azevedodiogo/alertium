"""Per-peer reliability state; callers serialize access with the transport lock."""

from collections import deque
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


@dataclass
class RtoEstimator:
    """Estimate the ACK round trip and its variation without ambiguous samples."""
    srtt: float | None = None
    rttvar: float = 0.0
    rto: float = INITIAL_RTO

    def observe(self, sample: float) -> None:
        sample = max(sample, CLOCK_GRANULARITY)
        if self.srtt is None:
            self.srtt = sample
            self.rttvar = sample / 2
        else:
            self.rttvar = 0.75 * self.rttvar + 0.25 * abs(self.srtt - sample)
            self.srtt = 0.875 * self.srtt + 0.125 * sample
        self.rto = min(MAX_RTO, max(MIN_RTO, self.srtt + max(CLOCK_GRANULARITY, 4 * self.rttvar)))


@dataclass(slots=True)
class CongestionControl:
    """Apply the established Slow Start/AIMD policy independently for each peer."""
    cwnd: float = INITIAL_CWND
    ssthresh: float = INITIAL_SSTHRESH
    recovery_until: int | None = None

    @property
    def window(self) -> int:
        return max(1, min(WINDOW_SIZE, int(self.cwnd)))

    def acknowledged(self, count: int, cumulative: int) -> None:
        if self.recovery_until is not None:
            if cumulative >= self.recovery_until:
                self.recovery_until = None
            return
        # Grow per newly acknowledged transmission, independently of ACK grouping.
        for _ in range(count):
            if self.cwnd >= WINDOW_SIZE:
                break
            increase = 1.0 if self.cwnd < self.ssthresh else 1.0 / self.cwnd
            self.cwnd = min(float(WINDOW_SIZE), self.cwnd + increase)

    def lost(self, highest_sent: int, timeout: bool) -> None:
        if self.recovery_until is None:
            self.ssthresh = max(2.0, self.cwnd / 2)
            self.cwnd = 1.0 if timeout else self.ssthresh
            self.recovery_until = highest_sent
        elif timeout:
            # The same flight can contain several losses; do not halve it repeatedly.
            self.cwnd = 1.0


@dataclass(slots=True)
class PendingTransmission:
    """Retain one validated template and the exact bytes of every retry."""

    prepared: PreparedEvent | None
    message: EventMessage = field(init=False)
    data: bytes = field(init=False)
    attempts: int = 0
    last_sent_at: float = 0.0
    retry_at: float = 0.0
    retry_interval: float = INITIAL_RTO
    later_ack_count: int = 0
    fast_retransmit_pending: bool = False

    def __post_init__(self):
        if self.prepared is None:
            raise ValueError("A queued transmission requires a prepared event")
        self.message = self.prepared.message
        self.data = self.prepared.data

    def assign_sequence(self, sequence: int) -> None:
        if self.prepared is None:
            raise RuntimeError("A transmission sequence can only be assigned once")
        self.message, self.data = self.prepared.assign_sequence(sequence)
        self.prepared = None


@dataclass(slots=True)
class SendWindow:
    """Own one peer's FIFO, numbered transmissions, ACK progress and estimators."""

    queued: deque[PendingTransmission] = field(default_factory=deque)
    inflight: dict[int, PendingTransmission] = field(default_factory=dict)
    estimator: RtoEstimator = field(default_factory=RtoEstimator)
    congestion: CongestionControl = field(default_factory=CongestionControl)
    next_sequence: int = 1
    cumulative_ack: int = 0
    last_progress: float | None = None
    timeout_pending: int | None = None

    @property
    def pending_count(self) -> int:
        return len(self.queued) + len(self.inflight)

    @property
    def can_send(self) -> bool:
        return self.timeout_pending is None and bool(self.queued) and self.next_sequence <= self.cumulative_ack + WINDOW_SIZE and len(self.inflight) < self.congestion.window

    def start_next(self) -> PendingTransmission:
        if self.next_sequence >= 2 ** 32:
            raise ProtocolError("EventCast transmission ID exhausted")
        pending = self.queued.popleft()
        pending.assign_sequence(self.next_sequence)
        self.inflight[self.next_sequence] = pending
        self.next_sequence += 1
        return pending

    def acknowledge(self, cumulative: int, mask: int, now: float) -> int | None:
        """Apply valid new feedback; return its count, or None for irrelevant ACKs."""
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
                new_ack_bits |= 1 << (sequence - first_sequence)
                unambiguous = unambiguous and pending.attempts == 1
            if unambiguous:
                self.estimator.observe(now - latest.last_sent_at)
            # All inflight sequences span at most 32 positions. Count new higher
            # receipts with bounded bit operations instead of comparing every pair.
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


@dataclass(slots=True)
class ReceiveWindow:
    """Track transport receipts and a delayed ACK without suppressing G1 delivery."""
    cumulative: int = 0
    mask: int = 0
    unconfirmed_receipts: int = 0
    ack_due_at: float | None = None


