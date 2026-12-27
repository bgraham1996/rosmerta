"""``ModelSpec``: everything that defines a model (feature-sets design D14)."""

import hashlib
import json
from dataclasses import dataclass, field

from features import FeatureSet, get_set
from features.targets import Target

#: Set before the first run on real data and not tuned on the results: shallow,
#: slow-learning, heavily regularised, because monthly returns are mostly noise.
XGB_PARAMS = {"n_estimators": 300, "learning_rate": 0.03, "max_depth": 3,
              "min_child_weight": 50, "subsample": 0.8, "colsample_bytree": 0.5,
              "reg_lambda": 10.0}
RIDGE_PARAMS = {"alpha": 1000.0}
SEED = 0


def _xgb(params):
    from xgboost import XGBRegressor
    return XGBRegressor(tree_method="hist", random_state=SEED, n_jobs=4, **params)


def _ridge(params):
    """The plain linear model a tree model has to beat."""
    from sklearn.impute import SimpleImputer
    from sklearn.linear_model import Ridge
    from sklearn.pipeline import make_pipeline
    from sklearn.preprocessing import StandardScaler
    return make_pipeline(SimpleImputer(strategy="median", keep_empty_features=True),
                         StandardScaler(), Ridge(**params))


#: name -> (builder, default parameters)
MODELS = {"xgb": (_xgb, XGB_PARAMS), "ridge": (_ridge, RIDGE_PARAMS)}


@dataclass(frozen=True)
class ModelSpec:
    """One feature set + one target + one model type + a training scheme.

    ``row_step``: train on every n-th day, since daily rows overlap almost
    entirely. ``rank_target``: train on the target's percentile that day, so a
    few huge moves don't dominate (evaluation always uses real returns).
    """
    feature_set: FeatureSet
    target: Target
    model: str = "xgb"
    params: dict = field(default_factory=dict)
    first_test: str = "2022-01-01"
    test_months: int = 6
    row_step: int = 5
    rank_target: bool = True

    def __post_init__(self):
        if isinstance(self.feature_set, str):
            object.__setattr__(self, "feature_set", get_set(self.feature_set))
        if self.model not in MODELS:
            raise ValueError(f"Unknown model: {self.model}. Choose from {', '.join(MODELS)}")
        if self.target.definition.kind != "regression":
            raise ValueError(f"{self.target.key} is a {self.target.definition.kind} target; "
                             "only regression targets can be trained so far")
        if self.row_step < 1:
            raise ValueError("row_step must be at least 1")

    @property
    def full_params(self):
        return {**MODELS[self.model][1], **self.params}

    @property
    def id(self):
        """Short hash of everything above, universe and versions included."""
        s = self.feature_set
        what = [s.fingerprint, s.rows, s.universe, self.target.key, self.target.definition.version,
                self.model, self.full_params, SEED, self.first_test, self.test_months,
                self.row_step, self.rank_target]
        return hashlib.sha256(json.dumps(what, sort_keys=True).encode()).hexdigest()[:12]

    def estimator(self):
        return MODELS[self.model][0](self.full_params)
