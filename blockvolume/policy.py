"""Victim-selection policies for segment reclamation.

Both policies see the same candidate segments and the same authoritative
mapping snapshot; only the ranking differs.  This isolates the scheduling
decision as the experimental variable.

* :class:`LowUtilPolicy` -- fixed "lowest utilization first" (greedy):
  rank by live-record count ascending, tie-break by segment id (older index
  first).  Minimises the number of records copied per segment freed.

* :class:`BenefitPolicy` -- estimated reclaim-benefit (cost-benefit family,
  cf. Rosenblum & Ousterhout 1992):
  ``score = (dead_slots / max(live_slots, 1)) * age_weight``
  where ``dead/live = (1-u)/u`` is reclaim yield per unit move cost and
  ``age_weight`` is a bounded age urgency factor (older sealed segments have
  garbage that has been stable for longer and their free space is more
  valuable to replenish the headroom pool).  Higher score wins.
"""

from __future__ import annotations

import math
import time
from dataclasses import dataclass


@dataclass
class Candidate:
    idx: int
    live: int          # mapping entries currently pointing into this segment
    cap: int           # records per segment
    sealed_at_ns: int  # monotonic timestamp when segment became sealed

    @property
    def util(self) -> float:
        return self.live / self.cap if self.cap else 0.0

    @property
    def dead(self) -> int:
        return self.cap - self.live


class VictimPolicy:
    name = "base"

    def choose(self, candidates: list[Candidate], now_ns: int) -> Candidate | None:
        raise NotImplementedError


class LowUtilPolicy(VictimPolicy):
    """Fixed lowest-utilization-first rule."""

    name = "lowutil"

    def choose(self, candidates: list[Candidate], now_ns: int) -> Candidate | None:
        if not candidates:
            return None
        return min(candidates, key=lambda c: (c.live, c.idx))


class BenefitPolicy(VictimPolicy):
    """Schedule by estimated reclaim benefit per unit GC work."""

    name = "benefit"

    def __init__(self, age_scale_s: float = 2.0, age_weight_min: float = 0.5,
                 age_weight_max: float = 4.0):
        self.age_scale_s = age_scale_s
        self.age_weight_min = age_weight_min
        self.age_weight_max = age_weight_max

    def age_weight(self, c: Candidate, now_ns: int) -> float:
        age_s = max(0.0, (now_ns - c.sealed_at_ns) / 1e9)
        # log growth so very old segments do not dominate unbounded
        w = 1.0 + math.log1p(age_s / self.age_scale_s)
        return min(self.age_weight_max, max(self.age_weight_min, w))

    def score(self, c: Candidate, now_ns: int) -> float:
        # Estimated reclaim yield: dead slots returned vs live records moved.
        yield_ratio = c.dead / max(c.live, 1)
        return yield_ratio * self.age_weight(c, now_ns)

    def choose(self, candidates: list[Candidate], now_ns: int) -> Candidate | None:
        if not candidates:
            return None
        return max(candidates, key=lambda c: (self.score(c, now_ns), -c.idx))


POLICIES = {
    "lowutil": LowUtilPolicy,
    "benefit": BenefitPolicy,
}


def make_policy(name: str) -> VictimPolicy:
    try:
        return POLICIES[name]()
    except KeyError as exc:
        raise ValueError(f"unknown policy {name!r}; choose from {sorted(POLICIES)}") from exc


def monotonic_ns() -> int:
    return time.monotonic_ns()
