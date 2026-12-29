---
FileType: 🚥 Dev Item
Type: Bug
Status: Done
Priority: 🟡
Bucket: dashboard
Cycle:
DependsOn:
StartDate: 2026-12-28
EndDate: 2026-12-29
tags:
---
> [!info] 2026-12-29: **Done** (branch `fix-dashboard-console`). The console errors are gone: 132 across the eight views before, none after (headless Chrome). The last AG Grid deprecation warning (`rowSelection`) was fixed the same day with a shared `SELECT_ROW` in `dashboards/grids.py`. `tests/test_dashboard_callbacks.py` now checks that every callback id exists, because the setting would hide a misspelt one.
> [!info] 2026-12-29: the readable controls are merged and pushed (`7eb6876`).
> [!info] 2026-12-28: found while checking the tables in a browser.

# Summary
Every dropdown shows its selected value in pale text on white, so it can hardly be read (seen in headless Chrome on all views). The dark styles in `dashboards/assets/style.css` probably target class names an older Dash used.

On the dividend Income tab the "Amount each" box is too narrow: 1000 shows as 100.

Also, the browser console fills with "ID not found in layout" errors, because callbacks are registered for views that aren't open. They're harmless; `suppress_callback_exceptions=True` in `dashboards/app.py` should silence them.

# Development Plan
- [x] Style the dropdown for the installed Dash version. Date pickers and their calendar had the same cause (Dash 4 renamed the classes and uses CSS variables).
- [x] Widen the "Amount each" box, and drop the doubled padding in every number box.
- [x] Set `suppress_callback_exceptions=True`.
- [x] Check each view in a browser.
- [x] Merge to `main` (`7eb6876`).
