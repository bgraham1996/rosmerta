---
FileType: 🚥 Dev Item
Type: Bug
Status: Backlog
Priority: 🟡
Bucket: dashboard
Cycle:
DependsOn:
StartDate:
EndDate:
tags:
---
> [!info] 2026-12-28: found while checking the tables in a browser.

# Summary
Every dropdown shows its selected value in pale text on white, so it can hardly be read (seen in headless Chrome on all views). The dark styles in `dashboards/assets/style.css` probably target class names an older Dash used.

On the dividend Income tab the "Amount each" box is too narrow: 1000 shows as 100.

Also, the browser console fills with "ID not found in layout" errors, because callbacks are registered for views that aren't open. They're harmless; `suppress_callback_exceptions=True` in `dashboards/app.py` should silence them.

# Development Plan
- [ ] Style the dropdown (closed, open, hover, selected) for the installed Dash version.
- [ ] Widen the "Amount each" box.
- [ ] Set `suppress_callback_exceptions=True`.
- [ ] Check each view in a browser.
