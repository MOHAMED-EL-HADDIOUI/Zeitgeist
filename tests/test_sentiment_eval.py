"""Sentiment-model evaluation gate (ADR-0001's "eval before ship" discipline,
applied to the Phase-2 VADER enrichment).

Skips until `vaderSentiment` is installed (Phase 2 adds it to pyproject);
then it runs in CI as a regression gate: any enrichment change that drags
macro-F1 below the threshold fails the build instead of silently corrupting
the trend signal. Labels are hand-assigned; fixture rows mix news-wire tone
(VADER's home turf) with social-style phrasing (its known weak spot - the
last two rows exist to keep that bias visible).
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

FIXTURE = Path(__file__).parent / "fixtures" / "sentiment" / "headlines.jsonl"
# Deliberately modest: VADER on short news/social text typically lands ~0.6-0.8.
# Raise the bar only when a better model replaces VADER.
MIN_MACRO_F1 = 0.55


def _labels() -> list[dict]:
    return [json.loads(line) for line in FIXTURE.read_text(encoding="utf-8").splitlines()]


def _vader_label(compound: float) -> str:
    if compound >= 0.05:
        return "positive"
    if compound <= -0.05:
        return "negative"
    return "neutral"


@pytest.mark.skipif(
    not FIXTURE.exists(), reason="sentiment eval fixture missing"
)
def test_vader_meets_macro_f1_floor():
    vader = pytest.importorskip(
        "vaderSentiment.vaderSentiment",
        reason="Phase 2: pip install vaderSentiment to activate this gate",
    )
    analyzer = vader.SentimentIntensityAnalyzer()

    per_class_f1: dict[str, float] = {}
    for label in ("positive", "negative", "neutral"):
        tp = fp = fn = 0
        for row in _labels():
            predicted = _vader_label(analyzer.polarity_scores(row["text"])["compound"])
            actual = row["label"]
            if predicted == label and actual == label:
                tp += 1
            elif predicted == label:
                fp += 1
            elif actual == label:
                fn += 1
        precision = tp / (tp + fp) if tp + fp else 0.0
        recall = tp / (tp + fn) if tp + fn else 0.0
        per_class_f1[label] = (
            2 * precision * recall / (precision + recall) if precision + recall else 0.0
        )

    macro_f1 = sum(per_class_f1.values()) / len(per_class_f1)
    assert macro_f1 >= MIN_MACRO_F1, (
        f"VADER macro-F1 {macro_f1:.3f} < floor {MIN_MACRO_F1} on hand-labeled "
        f"headlines; do not ship sentiment changes below the gate. per-class: "
        f"{ {k: round(v, 3) for k, v in per_class_f1.items()} }"
    )
