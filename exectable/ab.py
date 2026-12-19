"""A/B validation: build candidate versions of a table next to the live one, then compare.

Every candidate reads the same input snapshots and writes to its own branch, so a difference
in the rows can only come from the code. Readers see the live table until one is promoted.
"""
from __future__ import annotations

from dataclasses import dataclass, field

from pyiceberg.catalog import Catalog

from exectable import sail
from exectable import tablecode as tc
from exectable.bundle import Bundle
from exectable.common import GateFailed, read_pins


@dataclass
class Candidate:
    version: str
    branch: str
    failures: list[str] = field(default_factory=list)  # quality gates it broke
    changed: int | None = None  # rows that are not identical in the live table


def trial(spark, catalog: Catalog, target: str,
          releases: list[tuple[Bundle, dict[str, str]]]) -> list[Candidate]:
    """Build each release on the inputs the live table was built from."""
    pins = read_pins(tc.find(catalog.load_table(target)).properties)
    candidates = []
    for bundle, signed in releases:
        if bundle.targets != [target]:
            raise ValueError(f"{bundle.version} does not build {target}")
        # One branch per exact bundle: the name says what is on it.
        candidate = Candidate(bundle.version, f"try_{bundle.sha256[:12]}")
        try:
            sail.build(spark, catalog, bundle, signed, candidate.branch, pins)
        except GateFailed as exc:
            candidate.failures = exc.failures
        else:
            candidate.changed = changed(spark, target, candidate.branch)
        candidates.append(candidate)
    return candidates


def changed(spark, target: str, branch: str) -> int:
    """Rows on the branch that the live table does not have, or the other way round."""
    ours, live = f"SELECT * FROM {target}.branch_{branch}", f"SELECT * FROM {target}"
    counts = [spark.sql(f"SELECT COUNT(*) AS n FROM (({a}) EXCEPT ALL ({b}))").collect()[0].n
              for a, b in ((ours, live), (live, ours))]
    return max(counts)


def promote(spark, target: str, winner: Candidate, others: list[Candidate]) -> None:
    """One step makes the winner's rows and code live. The others leave no branch behind."""
    if winner.failures:
        raise GateFailed(winner.failures)
    sail.publish(spark, target, winner.branch)
    for candidate in others:
        drop(spark, target, candidate)


def drop(spark, target: str, candidate: Candidate) -> None:
    spark.sql(f"ALTER TABLE {target} DROP BRANCH {candidate.branch}").collect()
