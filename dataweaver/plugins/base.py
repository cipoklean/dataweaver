"""Base interface for DataWeaver dataframe transform plugins."""

from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Any

import pandas as pd


class TransformPlugin(ABC):
    """Required interface for a named dataframe transform plugin."""

    @property
    @abstractmethod
    def name(self) -> str:
        """Return the exact registry name for this plugin."""

    def configure(self, params: dict[str, Any]) -> None:
        """Configure the plugin; the default implementation accepts no options."""
        del params

    @abstractmethod
    def transform(self, dataframe: pd.DataFrame) -> pd.DataFrame:
        """Transform and return a pandas DataFrame."""
