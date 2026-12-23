"""Feature sets for ML: registered feature functions, pinned specs and named sets.

Design: ``project/design/feature-sets.md``. Read-only analysis code; nothing
here writes to the database.
"""

from features.registry import (
    Feature, FeatureDef, FeatureSet, apply_transforms, feature, get_set,
    list_features, list_sets, register_set,
)

__all__ = [
    "Feature", "FeatureDef", "FeatureSet", "apply_transforms", "feature",
    "get_set", "list_features", "list_sets", "register_set",
]
