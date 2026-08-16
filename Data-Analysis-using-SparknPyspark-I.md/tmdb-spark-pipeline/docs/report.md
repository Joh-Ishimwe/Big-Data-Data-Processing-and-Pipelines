# TMDB Analysis — Final Report

## 1. Objective

Which movies, franchises, genres, and directors actually perform best — by
revenue, return on budget, rating, and popularity? This report answers that
using the 19 movie ids specified in the project brief, for a team deciding
where to invest based on evidence rather than gut feel.

## 2. Data source and scope

Data comes from the TMDB API (`/movie/{id}?append_to_response=credits`).
18 of the 19 requested ids were retrieved successfully. Id `0` returned an
HTTP 404 ("resource not found") and was skipped — it isn't a real TMDB id,
included in the brief on purpose to prove the pipeline survives a bad id
without crashing the whole run.

## 3. Methodology

Four stages, each writing its output to disk before the next one starts:
**ingest** (API → raw JSON) → **clean** (flatten nested JSON, cast types,
drop irrelevant columns) → **validate** (data-quality gate) → **analyse**
(KPIs, rankings, searches, and five charts).

Two judgment calls worth flagging: a budget, revenue, or runtime of `0` is
treated as *unknown*, not *free* — TMDB sometimes leaves these fields unset
rather than genuinely zero. And ROI rankings only consider films with a
budget of at least $10M, since ROI on a $10K budget is noise, not signal.

## 4. Data quality findings

18 rows in, 18 rows out — none were dropped by the row-level filters
(minimum non-null columns, duplicate ids, `status = Released`). All 6
automated data-quality checks passed with zero warnings: unique ids,
required columns present, no nulls in id/title, ratings within 0–10,
runtimes within a sane range.

## 5. KPI results

**Highest revenue:** Avatar ($2,924M), Avengers: Endgame ($2,799M), Titanic
($2,264M).

**Highest budget:** Avengers: Endgame ($356M), Star Wars: The Last Jedi
($300M), Avengers: Infinity War ($300M).

**Highest ROI** (budget ≥ $10M): Avatar (12.3x), Titanic (11.3x), Jurassic
World (11.1x) — the same three films that lead on raw revenue are also the
most efficient by return, not just the biggest spenders.

**Highest rated** (≥10 votes): Avengers: Infinity War (8.24), Avengers:
Endgame (8.24), Harry Potter and the Deathly Hallows: Part 2 (8.08).

**Most popular:** Avengers: Infinity War, The Avengers, Avengers: Endgame —
the MCU dominates TMDB's popularity score across this sample.

**Top director by total revenue:** James Cameron — $5,188M from just 2 films
(Avatar, Titanic), more than any other director managed with a larger
filmography in this set.

**Top franchise:** The Avengers Collection — $7,776M total revenue across 4
films, mean rating 7.96. Both the biggest franchise here and one of the
best-reviewed.

**Search 1** (Bruce Willis, Sci-Fi/Action) **and Search 2** (Uma Thurman +
Quentin Tarantino) both return zero rows. This specific 19-film roster is
entirely modern franchise blockbusters — Marvel, Star Wars, Jurassic Park,
Disney/Pixar, Frozen — and neither actor/director combination appears in it.
The search logic itself is implemented and unit-tested against data that
does contain matches; it's this dataset, not the code, that has no hits.

## 6. Visual findings

![Scatter plot of revenue against budget for all 18 movies, all points well above the break-even line](figures/revenue_vs_budget.png)

Every film here earned well above its budget — every point sits far above
the break-even line. Bigger budget doesn't mean bigger return: the two
highest-grossing films (Avatar, Endgame) don't have the two highest budgets.

![Horizontal bar chart of mean ROI by genre](figures/roi_by_genre.png)

Comedy and Romance post the highest mean ROI, but on very small samples (1–2
films each) — one hit skews the whole genre. The genres with real sample
size here — Adventure, Science Fiction, Action (10–15 films each) — cluster
tightly around 7.7–8x ROI.

![Bubble chart of popularity against rating, bubble size is vote count](figures/popularity_vs_rating.png)

Popularity and rating loosely track together, but the Avengers films
(top-right, largest bubbles) are both more popular and more voted-on than
other films with similar ratings — franchise size and recency seem to drive
TMDB's popularity score at least as much as quality does.

![Line chart of total revenue and budget by release year](figures/yearly_trends.png)

Revenue jumps sharply from 2015 onward as the sample shifts toward
MCU/Star Wars-era releases; budgets rise far more gradually. The gap between
the two lines — roughly, profit margin — widens over time in this sample.

![Three bar charts comparing franchise and standalone films on revenue, budget, and popularity](figures/franchise_vs_standalone.png)

See the next section for what this one actually means.

## 7. Franchise vs. standalone

16 of the 18 films belong to a franchise collection; only 2 are standalone —
Titanic and Beauty and the Beast. On the numbers, standalone films edge out
franchise films on both mean revenue ($1,765M vs. $1,683M) and mean rating
(7.43 vs. 7.40), while franchise films run a noticeably higher mean budget
($218M vs. $180M).

The honest caveat: that "standalone wins" reading rests on **two** movies.
Both happen to be exceptional hits in their own right, and two data points
cannot support a general claim about franchises vs. standalone films. This
sample is 19 hand-picked blockbusters, not a random sample of cinema — the
comparison is worth noting, not generalizing from.

## 8. Limitations

- 18 movies is a small, hand-picked sample — mostly 2010s franchise
  tentpoles — not representative of film performance broadly.
- Popularity is a live, time-varying TMDB score, not a fixed historical
  measure; a re-run next month would show different numbers for the same
  films.
- Revenue and budget are not adjusted for inflation, which matters across a
  1997–2019 release-year range.
- Budgets are self-reported by studios and not independently audited.

## 9. Next steps

- Re-run on a larger, randomly sampled set of TMDB ids to see whether the
  franchise/standalone and genre-ROI patterns hold outside blockbusters.
- Track popularity over time (repeated pulls) instead of a single snapshot.
- Extend the director/franchise KPIs with an inflation adjustment.
