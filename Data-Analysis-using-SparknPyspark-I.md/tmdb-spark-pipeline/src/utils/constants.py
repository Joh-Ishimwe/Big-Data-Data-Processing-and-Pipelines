"""Values that never change at runtime. One place to edit them."""

# The movie IDs the brief asks for. Note: 0 is NOT a real TMDB id.
# We keep it on purpose so the pipeline has to survive a 404 without dying.
MOVIE_IDS = [
    0, 299534, 19995, 140607, 299536, 597, 135397,
    420818, 24428, 168259, 99861, 284054, 12445,
    181808, 330457, 351286, 109445, 321612, 260513,
]

# Columns the brief tells us to throw away.
DROP_COLUMNS = ["adult", "imdb_id", "original_title", "video", "homepage"]

# Final column order for the cleaned table.
FINAL_COLUMN_ORDER = [
    "id", "title", "tagline", "release_date", "genres", "belongs_to_collection",
    "original_language", "budget_musd", "revenue_musd", "production_companies",
    "production_countries", "vote_count", "vote_average", "popularity", "runtime",
    "overview", "spoken_languages", "poster_path", "cast", "cast_size",
    "director", "crew_size",
]

# Text the API uses to mean "nothing here". Treated as missing.
PLACEHOLDER_TEXTS = ["No Data", "no data", "N/A", "n/a", "-", ""]

# Separator for list-like columns, e.g. "Action|Adventure|Sci-Fi".
MULTI_VALUE_SEP = "|"

# A row must have at least this many non-null columns to be kept.
MIN_NON_NULL_COLUMNS = 10

# Thresholds used by the KPI rankings.
MIN_BUDGET_FOR_ROI_MUSD = 10.0   # ROI only makes sense above a real budget
MIN_VOTES_FOR_RATING = 10        # a 10/10 from 2 people is not a rating

# HTTP status codes that are permanent: retrying will never help.
PERMANENT_HTTP_STATUSES = {400, 401, 403, 404, 405, 422}
# HTTP status codes that are transient: the same request may work later.
TRANSIENT_HTTP_STATUSES = {408, 429, 500, 502, 503, 504}
