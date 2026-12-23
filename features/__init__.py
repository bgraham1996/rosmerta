"""Feature sets for ML: registered feature functions, pinned specs and named sets.

Design: ``project/design/feature-sets.md``. Read-only analysis code; nothing
here writes to the database.
"""

from features.build import build, compute, coverage_table
from features.data import FeatureData, UniverseSource, load_source
from features.registry import (
    Feature, FeatureDef, FeatureSet, apply_transforms, feature, get_set,
    list_features, list_sets, register_set,
)
# Importing these registers the features and named sets.
from features import fundamental, price, relative, sets  # noqa: F401  isort: skip

__all__ = [
    "Feature", "FeatureData", "FeatureDef", "FeatureSet", "UniverseSource",
    "apply_transforms", "build", "compute", "coverage_table", "feature", "get_set",
    "list_features", "list_sets", "load_source", "register_set",
]
