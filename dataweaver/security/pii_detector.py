"""Bounded detection of common personally identifiable information."""

from __future__ import annotations

import re
from collections.abc import Hashable

import pandas as pd

DEFAULT_SAMPLE_LIMIT = 100
MAX_CANDIDATE_LENGTH = 320

_EMAIL_PATTERN = re.compile(
    r"[A-Za-z0-9!#$%&'*+/=?^_`{|}~.-]{1,64}@"
    r"(?:[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?\.){1,9}"
    r"[A-Za-z]{2,63}"
)
_PHONE_PATTERN = re.compile(
    r"(?:\+?1[ .-]?)?\(?[0-9]{3}\)?[ .-]?[0-9]{3}[ .-]?[0-9]{4}"
)
_SSN_PATTERN = re.compile(r"[0-9]{3}-[0-9]{2}-[0-9]{4}")
_CREDIT_CARD_PATTERN = re.compile(r"[0-9](?:[ -]?[0-9]){12,18}")

PII_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("email", _EMAIL_PATTERN),
    ("phone", _PHONE_PATTERN),
    ("ssn", _SSN_PATTERN),
    ("credit_card", _CREDIT_CARD_PATTERN),
)


def _pii_type(value: str) -> str | None:
    if len(value) > MAX_CANDIDATE_LENGTH:
        return None
    for pii_type, pattern in PII_PATTERNS:
        if pattern.fullmatch(value) is not None:
            return pii_type
    return None


class PIIDetector:
    """Detect common PII types in a bounded sample of each dataframe column."""

    def __init__(self, max_samples_per_column: int = DEFAULT_SAMPLE_LIMIT) -> None:
        if (
            isinstance(max_samples_per_column, bool)
            or not isinstance(max_samples_per_column, int)
            or max_samples_per_column <= 0
        ):
            raise ValueError("max_samples_per_column must be a positive integer")
        self.max_samples_per_column = max_samples_per_column

    def detect(self, dataframe: pd.DataFrame) -> dict[Hashable, list[str]]:
        """Return detected PII types by column in stable declaration order."""
        if not isinstance(dataframe, pd.DataFrame):
            raise TypeError("dataframe must be a pandas DataFrame")

        detected: dict[Hashable, list[str]] = {}
        for column in dataframe.columns:
            found: set[str] = set()
            sample = dataframe[column].dropna().iloc[: self.max_samples_per_column]
            for value in sample:
                if not isinstance(value, str) or len(value) > MAX_CANDIDATE_LENGTH:
                    continue
                for pii_type, pattern in PII_PATTERNS:
                    if pattern.fullmatch(value) is not None:
                        found.add(pii_type)
            if found:
                detected[column] = [
                    pii_type for pii_type, _ in PII_PATTERNS if pii_type in found
                ]
        return detected
