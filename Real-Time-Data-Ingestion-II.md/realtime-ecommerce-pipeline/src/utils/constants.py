"""Fixed values shared across the project."""

EVENT_TYPES = ["view", "add_to_cart", "purchase", "remove_from_cart", "search"]

# Weights: most events are views, few are purchases. A realistic funnel makes
# the aggregates meaningful instead of uniform noise.
EVENT_TYPE_WEIGHTS = [0.60, 0.18, 0.07, 0.05, 0.10]

CATEGORIES = ["electronics", "books", "clothing", "home", "toys",
              "sports", "beauty", "grocery"]

COUNTRIES = ["RW", "KE", "NG", "ZA", "US", "GB", "DE", "IN", "BR", "FR"]

DEVICES = ["mobile", "desktop", "tablet"]

# CSV header. Order matters: the Spark schema is positional for headerless
# reads and this list is the single source of truth for both sides.
CSV_COLUMNS = [
    "event_id", "user_id", "session_id", "event_type", "product_id",
    "category", "price", "quantity", "country", "device", "event_timestamp",
]

# Only these event types generate money.
REVENUE_EVENT_TYPES = ["purchase"]

# Validation bounds. Anything outside these is quarantined, not silently kept.
MIN_PRICE, MAX_PRICE = 0.01, 100_000.0
MIN_QUANTITY, MAX_QUANTITY = 1, 100
