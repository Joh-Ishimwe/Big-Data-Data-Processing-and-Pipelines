# Data dictionary — `data/staging/movies`

One row per released movie.

| Column | Type | Meaning | Notes |
|---|---|---|---|
| id | long | TMDB movie id | Primary key, unique |
| title | string | Release title | Never null |
| tagline | string | Marketing line | Null when placeholder text |
| release_date | date | Theatrical release | Parsed from `yyyy-MM-dd` |
| genres | string | Pipe-separated genres | e.g. `Action\|Sci-Fi` |
| belongs_to_collection | string | Franchise name | Null = standalone film |
| original_language | string | ISO 639-1 code | e.g. `en` |
| budget_musd | double | Budget in million USD | Null when unknown (was 0) |
| revenue_musd | double | Revenue in million USD | Null when unknown (was 0) |
| production_companies | string | Pipe-separated | |
| production_countries | string | Pipe-separated | Full country names |
| vote_count | long | Number of TMDB votes | |
| vote_average | double | Mean rating 0-10 | Null when vote_count = 0 |
| popularity | double | TMDB popularity score | Not comparable across dates |
| runtime | double | Minutes | Null when 0 |
| overview | string | Synopsis | |
| spoken_languages | string | Pipe-separated English names | |
| poster_path | string | Relative image path | Prefix with TMDB image base URL |
| cast | string | Pipe-separated, billing order | |
| cast_size | int | Number of credited cast | |
| director | string | Pipe-separated (co-directors) | |
| crew_size | int | Number of credited crew | |

## Columns added by `add_derived_metrics()`

| Column | Type | Formula |
|---|---|---|
| profit_musd | double | `revenue_musd - budget_musd` |
| roi | double | `revenue_musd / budget_musd`, null when budget is null or 0 |
| release_year | int | `year(release_date)` |
| is_franchise | boolean | `belongs_to_collection is not null` |

## Dropped on purpose

`adult`, `imdb_id`, `original_title`, `video`, `homepage`, `status`
(status is used to filter to `Released`, then removed).

## Business rules baked into the numbers

- ROI rankings only consider films with `budget_musd >= 10`.
- Rating rankings only consider films with `vote_count >= 10`.
- A row must have at least 10 non-null columns to survive cleaning.
