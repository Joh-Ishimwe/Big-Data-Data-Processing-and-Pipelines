# TMDB Analysis — Final Report

## 1. Objective
What question was this pipeline built to answer, and for whom?

## 2. Data source and scope
API, endpoints used, number of movies requested vs. successfully retrieved,
date of extraction, and which ids failed and why.

## 3. Methodology
Extraction -> cleaning -> validation -> KPIs -> visualisation.
State the decisions a reader could disagree with, e.g. treating `budget = 0` as
unknown rather than zero, and the 10M budget floor on ROI.

## 4. Data quality findings
Rows in, rows out, what was dropped and why. Columns with the most nulls.

## 5. KPI results
Insert the tables from `data/processed/`. For each, one sentence saying what it
actually tells you — a table without an interpretation is not an insight.

## 6. Visual findings
Insert the charts from `docs/figures/` with a caption each.

## 7. Franchise vs standalone
The comparison, plus the caveat: this sample is 19 blockbusters, not a random
sample of cinema, so the result does not generalise.

## 8. Limitations
Sample size, popularity being a time-varying score, revenue not adjusted for
inflation, budgets self-reported by studios.

## 9. Next steps
What you would build next with more time.
