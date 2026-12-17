"""Explainable fraud scoring rules shared across batch tests and Spark streaming."""
from __future__ import annotations

WATCHLIST = ["watchlist-merchant"]
WATCHLIST_SET = set(WATCHLIST)

HIGH_AMOUNT_THRESHOLD = 2000.0
HIGH_AMOUNT_POINTS = 40
UNUSUAL_COUNTRY_POINTS = 30
HIGH_FREQUENCY_THRESHOLD = 4
HIGH_FREQUENCY_POINTS = 20
WATCHLIST_POINTS = 30
SUSPICIOUS_SCORE_THRESHOLD = 50
FREQUENCY_WINDOW_SECONDS = 60


def score_transaction(tx: dict, customer_count_in_window: int = 1) -> dict:
    """Compute an explainable risk score and triggered reasons for a transaction."""
    score = 0
    reasons: list[str] = []

    if float(tx["amount"]) > HIGH_AMOUNT_THRESHOLD:
        score += HIGH_AMOUNT_POINTS
        reasons.append("high_amount")

    if tx["country"] != tx["usual_country"]:
        score += UNUSUAL_COUNTRY_POINTS
        reasons.append("unusual_country")

    if customer_count_in_window >= HIGH_FREQUENCY_THRESHOLD:
        score += HIGH_FREQUENCY_POINTS
        reasons.append("high_frequency")

    if tx["merchant_id"] in WATCHLIST_SET:
        score += WATCHLIST_POINTS
        reasons.append("watchlist_merchant")

    return {
        "risk_score": score,
        "is_suspicious": score >= SUSPICIOUS_SCORE_THRESHOLD,
        "risk_reasons": reasons,
    }
