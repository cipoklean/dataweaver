"""Deterministic, copy-returning masking for dataframe columns."""

from __future__ import annotations

import hashlib
from collections.abc import Hashable
from typing import Literal

import pandas as pd

from dataweaver.security.pii_detector import _pii_type

MaskingStrategy = Literal["partial", "full", "hash"]
SUPPORTED_STRATEGIES = frozenset({"partial", "full", "hash"})
FULL_MASK = "***"


def _is_null(value: object) -> bool:
    if value is None:
        return True
    try:
        marker = pd.isna(value)
        if hasattr(marker, "__len__"):
            return False
        return bool(marker)
    except Exception:
        return False


def _partial_mask(value: object) -> str:
    text = str(value)
    pii_type = _pii_type(text)
    if pii_type == "email":
        local, domain = text.rsplit("@", 1)
        return f"{local[0]}***@{domain}"
    if pii_type == "phone":
        digits = "".join(character for character in text if character.isdigit())
        return f"***-***-{digits[-4:]}"
    if pii_type == "ssn":
        return f"***-**-{text[-4:]}"
    if pii_type == "credit_card":
        digits = "".join(character for character in text if character.isdigit())
        return f"****-****-****-{digits[-4:]}"
    return FULL_MASK


class DataMasker:
    """Apply deterministic masking strategies without mutating input dataframes."""

    @staticmethod
    def mask_column(
        dataframe: pd.DataFrame,
        column: Hashable,
        strategy: MaskingStrategy = "partial",
    ) -> pd.DataFrame:
        """Return a deep dataframe copy with one column masked."""
        if not isinstance(dataframe, pd.DataFrame):
            raise TypeError("dataframe must be a pandas DataFrame")
        if strategy not in SUPPORTED_STRATEGIES:
            raise ValueError("strategy must be partial, full, or hash")
        if column not in dataframe.columns:
            raise KeyError(column)

        masked = dataframe.copy(deep=True)

        def mask_value(value: object) -> object:
            if _is_null(value):
                return value
            try:
                if strategy == "full":
                    return FULL_MASK
                if strategy == "hash":
                    return hashlib.sha256(str(value).encode("utf-8")).hexdigest()
                return _partial_mask(value)
            except Exception:
                return FULL_MASK

        masked[column] = pd.Series(
            [mask_value(value) for value in masked[column]],
            index=masked.index,
            dtype=object,
        )
        return masked
