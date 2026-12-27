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
LOGISTIC_PARAMS = {"alpha": 100.0}
SEED = 0


def _xgb(params):
    from xgboost import XGBRegressor
    return XGBRegressor(tree_method="hist", random_state=SEED, n_jobs=4, **params)


def _xgb_classifier(params):
    from xgboost import XGBClassifier
    return XGBClassifier(tree_method="hist", random_state=SEED, n_jobs=4, **params)


def _linear(model):
    """The plain linear model a tree model has to beat."""
    from sklearn.impute import SimpleImputer
    from sklearn.pipeline import make_pipeline
    from sklearn.preprocessing import StandardScaler
    return make_pipeline(SimpleImputer(strategy="median", keep_empty_features=True),
                         StandardScaler(), model)


def _ridge(params):
    from sklearn.linear_model import Ridge
    return _linear(Ridge(**params))


def _logistic(params):
    from sklearn.linear_model import LogisticRegression
    return _linear(LogisticRegression(max_iter=1000, **params))


#: target kind -> name -> (builder, default parameters)
MODELS = {"regression": {"xgb": (_xgb, XGB_PARAMS), "ridge": (_ridge, RIDGE_PARAMS)},
          "binary": {"xgb": (_xgb_classifier, XGB_PARAMS),
                     "logistic": (_logistic, LOGISTIC_PARAMS)}}


@dataclass(frozen=True)
class ModelSpec:
    """One feature set + one target + one model type + a training scheme.

    ``row_step``: train on every n-th day, since daily rows overlap almost
    entirely. ``rank_target``: train on the target's percentile that day, so a
    few huge moves don't dominate (evaluation always uses real returns). It
    doesn't apply to binary targets, whose models predict a probability.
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
        if self.model not in MODELS[self.kind]:
            raise ValueError(f"Unknown model: {self.model}. For a {self.kind} target choose from "
                             f"{', '.join(MODELS[self.kind])}")
        if self.kind == "binary":
            object.__setattr__(self, "rank_target", False)
        if self.row_step < 1:
            raise ValueError("row_step must be at least 1")

    @property
    def kind(self):
        return self.target.definition.kind

    @property
    def label(self):
        return f"{self.model} on {self.feature_set.name}"

    @property
    def full_params(self):
        return {**MODELS[self.kind][self.model][1], **self.params}

    @property
    def id(self):
        """Short hash of everything above, universe and versions included."""
        s = self.feature_set
        what = [s.fingerprint, s.rows, s.universe, self.target.key, self.target.definition.version,
                self.model, self.full_params, SEED, self.first_test, self.test_months,
                self.row_step, self.rank_target]
        return hashlib.sha256(json.dumps(what, sort_keys=True).encode()).hexdigest()[:12]

    def estimator(self):
        return MODELS[self.kind][self.model][0](self.full_params)
