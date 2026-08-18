"""Example plugin that calculates weighted row scores."""

from __future__ import annotations

import pandas as pd

from dataweaver.plugins.base import TransformPlugin


class ScoreCalculatorPlugin(TransformPlugin):
    """Create ``score`` as ``value * weight`` when both columns exist."""

    name = "score_calculator"

    def transform(self, dataframe: pd.DataFrame) -> pd.DataFrame:
        """Return a copy with a score column when value and weight are present."""
        result = dataframe.copy(deep=True)
        if {"value", "weight"}.issubset(result.columns):
            result["score"] = result["value"] * result["weight"]
        return result
