"""
topic_model.py

Thin wrapper around BERTopic for categorizing news article text.

BERTopic is an unsupervised topic-modelling library that uses sentence
transformers to embed documents and HDBSCAN to cluster them, then
automatically generates human-readable topic labels.

First call to `categorize()` fits the model on the provided batch.
Subsequent calls incrementally update it using `partial_fit` so the
model improves as more articles arrive.
"""

from __future__ import annotations

import warnings
from typing import List

from bertopic import BERTopic

# Suppress noisy deprecation warnings from underlying libraries
warnings.filterwarnings("ignore", category=FutureWarning)
warnings.filterwarnings("ignore", category=UserWarning)


class NewsTopicModel:
    """Wrapper around BERTopic for incremental news categorization."""

    def __init__(self, min_topic_size: int = 2) -> None:
        """
        Args:
            min_topic_size: Minimum number of documents to form a topic.
                            Keep low (2–5) when batches are small so that
                            meaningful clusters still emerge.
        """
        self._model = BERTopic(
            language="english",
            min_topic_size=min_topic_size,
            verbose=False,
        )
        self._fitted = False
        self._all_docs: list[str] = []

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def categorize(self, documents: List[str]) -> List[str]:
        """
        Assign a topic label to each document.

        On the first call the model is trained from scratch on `documents`.
        On subsequent calls the new documents are merged with the existing
        corpus and the model is retrained (BERTopic does not support true
        online learning yet, but retraining on the growing corpus is a
        pragmatic approach for moderate volumes).

        Returns:
            A list of human-readable topic strings, one per document.
            Documents that do not fit any cluster are labelled "Uncategorized".
        """
        if not documents:
            return []

        self._all_docs.extend(documents)

        topics, _ = self._model.fit_transform(self._all_docs)
        self._fitted = True

        # BERTopic assigns topics to *all* docs; we only return labels for
        # the most recent batch (last N docs).
        n = len(documents)
        batch_topics = topics[-n:]

        topic_info = self._model.get_topic_info()
        topic_label_map = dict(zip(topic_info["Topic"], topic_info["Name"]))

        labels = []
        for t in batch_topics:
            if t == -1:
                labels.append("Uncategorized")
            else:
                raw_label = topic_label_map.get(t, f"Topic {t}")
                # BERTopic names look like "0_word1_word2_word3" — make nicer
                labels.append(_prettify_label(raw_label))

        return labels

    def get_topic_summary(self) -> dict:
        """Return a summary of all discovered topics (call after categorize)."""
        if not self._fitted:
            return {}
        info = self._model.get_topic_info()
        return {
            row["Name"]: row["Count"]
            for _, row in info.iterrows()
            if row["Topic"] != -1
        }


# ------------------------------------------------------------------
# Helpers
# ------------------------------------------------------------------

def _prettify_label(raw: str) -> str:
    """Convert '3_politics_election_vote' → 'Politics Election Vote'."""
    parts = raw.split("_")
    # Drop leading numeric id if present
    if parts and parts[0].lstrip("-").isdigit():
        parts = parts[1:]
    return " ".join(p.capitalize() for p in parts) if parts else raw
