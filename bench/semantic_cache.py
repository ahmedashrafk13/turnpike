"""Is a semantic cache safe, and at what threshold?

Each labelled pair is one cache lookup: the first text is in the cache and the second one arrives.
If they are similar enough, the reply to the first is served. That is right only if people labelled
the pair as having the same meaning.

The threshold is chosen on one half of each dataset by a rule fixed in advance, and reported on the
other half.
"""

from __future__ import annotations

import hashlib
import io
import math
import sys
import urllib.request
from dataclasses import dataclass
from typing import Any

import numpy as np
import pyarrow.parquet as pq
from numpy.typing import NDArray

from bench.common import save

HUB = "https://huggingface.co/datasets"
QUESTIONS = "nyu-mll/glue/resolve/bcdcba79d07bc864c1c254ccfcedcce55bcc9a8c"
PAWS = "google-research-datasets/paws/resolve/161ece9501cf0a11f3e48bd356eaa82de46d6a09"
MODELS = ("BAAI/bge-small-en-v1.5", "sentence-transformers/all-MiniLM-L6-v2")
SAMPLE = 10_000
SEED = 13
THRESHOLDS = [round(0.70 + 0.01 * i, 2) for i in range(30)] + [0.995]
MAX_WRONG_SHARE = 0.01
"""The rule: the lowest threshold where, with 95% confidence, at most 1% of hits are wrong."""


@dataclass(frozen=True)
class Dataset:
    name: str
    url: str
    columns: tuple[str, str]


DATASETS = (
    Dataset(
        "Quora question pairs",
        f"{HUB}/{QUESTIONS}/qqp/validation-00000-of-00001.parquet",
        ("question1", "question2"),
    ),
    Dataset(
        "PAWS-Wiki",
        f"{HUB}/{PAWS}/labeled_final/test-00000-of-00001.parquet",
        ("sentence1", "sentence2"),
    ),
)


def load(dataset: Dataset) -> tuple[list[str], list[str], NDArray[np.bool_], str]:
    with urllib.request.urlopen(dataset.url) as response:
        raw = response.read()
    table = pq.read_table(io.BytesIO(raw), columns=[*dataset.columns, "label"]).to_pydict()
    order = np.random.default_rng(SEED).permutation(len(table["label"]))[:SAMPLE]
    first, second = ([table[c][i] for i in order] for c in dataset.columns)
    labels = np.array([table["label"][i] == 1 for i in order])
    return first, second, labels, hashlib.sha256(raw).hexdigest()


def similarities(model: str, first: list[str], second: list[str]) -> NDArray[np.float64]:
    from fastembed import TextEmbedding

    encoder = TextEmbedding(model)
    vectors = np.array(list(encoder.embed(first + second, batch_size=64)), dtype=np.float64)
    vectors /= np.linalg.norm(vectors, axis=1, keepdims=True)
    scores: NDArray[np.float64] = np.einsum("ij,ij->i", *np.split(vectors, 2))
    return scores


def wilson(hits: int, total: int) -> list[float]:
    """95% interval for a proportion, usable when hits are near zero."""
    if total == 0:
        return [0.0, 1.0]
    z, p = 1.959964, hits / total
    middle = p + z * z / (2 * total)
    spread = z * math.sqrt(p * (1 - p) / total + z * z / (4 * total * total))
    scale = 1 + z * z / total
    return [round(max(0.0, (middle - spread) / scale), 5), round((middle + spread) / scale, 5)]


def at(threshold: float, scores: NDArray[np.float64], same: NDArray[np.bool_]) -> dict[str, Any]:
    hit = scores >= threshold
    hits, wrong = int(np.count_nonzero(hit)), int(np.count_nonzero(hit & ~same))
    alike = int(np.count_nonzero(same))
    return {
        "threshold": threshold,
        "hit_rate": round(hits / len(scores), 4),
        "useful_hit_rate": round((hits - wrong) / alike, 4),
        "wrong_hits": wrong,
        "hits": hits,
        "wrong_share_of_hits": round(wrong / hits, 4) if hits else None,
        "wrong_share_ci": wilson(wrong, hits),
        "different_meaning_served_anyway": round(wrong / (len(same) - alike), 4),
    }


def evaluate(model: str, dataset: Dataset) -> dict[str, Any]:
    first, second, same, digest = load(dataset)
    scores = similarities(model, first, second)
    half = len(scores) // 2
    tuning = [at(t, scores[:half], same[:half]) for t in THRESHOLDS]
    safe = [r["threshold"] for r in tuning if r["wrong_share_ci"][1] <= MAX_WRONG_SHARE]
    chosen = min(safe) if safe else None
    order = np.argsort(-scores)
    worst = [i for i in order if not same[i]][:5]
    result = {
        "model": model,
        "dataset": dataset.name,
        "file_sha256": digest,
        "pairs": len(scores),
        "same_meaning_share": round(float(same.mean()), 4),
        "chosen_threshold": chosen,
        "chosen_on_held_out_half": at(chosen, scores[half:], same[half:]) if chosen else None,
        "held_out_curve": [at(t, scores[half:], same[half:]) for t in THRESHOLDS],
        "most_similar_pairs_with_different_meaning": [
            {"score": round(float(scores[i]), 4), "cached": first[i], "asked": second[i]}
            for i in worst
        ],
    }
    print(model, dataset.name, "->", chosen, result["chosen_on_held_out_half"])
    return result


def main() -> None:
    model = MODELS[int(sys.argv[1])]
    save(
        f"semantic_cache_{model.rsplit('/', 1)[1]}",
        {
            "seed": SEED,
            "rule": f"lowest threshold whose 95% upper bound on wrong hits is {MAX_WRONG_SHARE}",
            "runs": [evaluate(model, dataset) for dataset in DATASETS],
        },
    )


if __name__ == "__main__":
    main()
