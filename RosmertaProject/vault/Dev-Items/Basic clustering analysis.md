---
FileType: 🚥 Dev Item
Type: Feature
Status: Done
Priority: 🟡
Bucket: analysis
Cycle: "8"
DependsOn: 
StartDate: 2026-12-23
EndDate: 2026-12-23
tags: 
---
> [!info] 2026-12-23: **built, without the dashboard view**: `price_models/clustering.py` and `rosmerta cluster moves | behaviour`.
> - **By features (as planned):** the 23 price features, ranked. The groups are weak (silhouette 0.23, against about 0.07 for shuffled data) and short-lived: against the latest groups, adjusted Rand 0.39 a week earlier, 0.34 a month, 0.11–0.15 beyond a quarter. They don't beat sectors at saying which stocks move together.
> - **By return correlations (added):** 104 weeks of returns beyond the market's, Ward, 8 groups. Over the *next* 26 weeks (six past dates) stocks in a group averaged 0.18 correlation, against 0.13 for the same sector and about 0 across groups. Groups 13 weeks apart agree at 0.57, though those windows share 91 of 104 weeks.
> - **k = 8 is a choice:** the silhouette is nearly flat (about 0.05), so there's no natural number of groups. 8 to 12 all beat sectors.
> - **Dashboard view built the same day** (`clusters`): cluster table, correlation heatmap in cluster order, a map, and members with how well each fits.
> [!info] 2026-12-21: scheduled into [[Cycle 8]] (bg). It is the first consumer of the `v1` feature set (`project/design/feature-sets.md`): the matrix at one date, standardised, then k-means / hierarchical. Adds `scikit-learn`.
> [!note] Your item — drafted from the title. Edit freely. Migrated to the new schema; parked as unscheduled backlog (builds on the ML/feature work).

# Summary
Cluster the universe by behaviour (returns / volatility / indicator features) to surface groups of similar-moving stocks — useful for diversification, pair ideas, and seeing market structure/regimes. Exploratory, not a screener.

# Development Plan
- [x] Build a per-stock feature vector from the [[Feature Generation Workflow]] (returns, vol, correlations, indicator snapshots).
- [x] Standardise features; run k-means / hierarchical clustering (choose k via elbow/silhouette).
- [x] Label clusters and visualise (dashboard view — scatter/dendrogram, cluster membership table).
- [x] Keep it reproducible (seed) and cheap to re-run over a window.

# Dependencies
##### Depends on
- [[Feature Generation Workflow]] — needs the feature matrix.
##### Requires
- `scikit-learn` (added 2026-12-23), `scipy` (already present).
# Links
##### Relevant Docs
- [[Feature Generation Workflow]], `data_models.py` (`Market` panels), `dashboards/views/`.
##### Prerequisite for
- Diversification / correlation-aware selection; regime analysis.
