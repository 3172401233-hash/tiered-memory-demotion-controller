"""tiered_memory_demotion_controller.

A crash-safe, anti-thrashing tiered-memory demotion controller with a
deterministic simulator and acceptance validator.
"""

from .config import Config
from .controller import DemotionController, build_lru_baseline
from .journal import Journal
from .model import (
    AccessKind,
    AccessResult,
    Direction,
    FencedAccessError,
    Mapping,
    Metrics,
    Operation,
    StaleMappingError,
    Tier,
    percentile,
)
from .naive import NaiveSystem
from .policy import SmartPolicy, UtilityTracker
from .protocol import CrashHook, CrashInjected, MigrationManager, recover_system
from .registry import AuthorityRegistry
from .simulator import Simulation, SimulationResult
from .tiers import TierStore
from .workload import (
    Client,
    WorkloadSpec,
    maintenance_workload,
    normal_workload,
    thrash_workload,
)

__version__ = "1.0.0"

__all__ = [
    "Config",
    "DemotionController",
    "build_lru_baseline",
    "Journal",
    "AccessKind",
    "AccessResult",
    "Direction",
    "FencedAccessError",
    "Mapping",
    "Metrics",
    "Operation",
    "StaleMappingError",
    "Tier",
    "percentile",
    "NaiveSystem",
    "SmartPolicy",
    "UtilityTracker",
    "CrashHook",
    "CrashInjected",
    "MigrationManager",
    "recover_system",
    "AuthorityRegistry",
    "Simulation",
    "SimulationResult",
    "TierStore",
    "Client",
    "WorkloadSpec",
    "maintenance_workload",
    "normal_workload",
    "thrash_workload",
]
