# Is a semantic cache safe?

A semantic cache answers a new question with the stored reply to a similar one. The risk is that "similar" is not "the same". This page measures how often.

## Method

Each labelled pair is one lookup: the first text is cached, and the second arrives. It is a hit if the cosine similarity reaches the threshold, and a wrong hit if people labelled the pair as different in meaning.

- **Quora question pairs**, 10,000 sampled from the GLUE validation set (seed 13). 37% are duplicates.
- **PAWS-Wiki** test set, 8,000 pairs built to share words and differ in meaning. This is the hard case. 44% are paraphrases.
- Two small embedding models that run on a CPU: `bge-small-en-v1.5` and `all-MiniLM-L6-v2`.
- The rule was fixed before the run: use the lowest threshold where the upper end of the 95% interval for wrong hits is at most 1%. It is chosen on one half of the pairs and reported on the other.

## Result

**No threshold up to 0.995 met the rule, for either model on either dataset.** So the setting has no default. Turning the feature on means choosing a number and accepting its error rate.

![Share of hits that are wrong, by threshold](img/semantic-cache.png)

Quora, held-out half, `bge-small-en-v1.5`:

| Threshold | Duplicates caught | Hits that are wrong (95% interval) |
|---|---|---|
| 0.85 | 78% | 35% (33 to 37) |
| 0.90 | 58% | 26% (24 to 29) |
| 0.95 | 30% | 16% (14 to 19) |
| 0.98 | 13% | 8% (5 to 12) |
| 0.995 | 4% | 8% (4 to 16) |

On PAWS, 40% of the hits are still wrong at 0.995 with this model, and 34% with the other.

One of the most similar "different" pairs, at 0.997: asking about dominant *vendors* who make *customers* sign, against dominant *customers* who make *vendors* sign. Swapped roles, names and numbers barely move an embedding, and they change the answer.

## What this does not show

- Labels are noisy. A few PAWS pairs labelled different are the same text, and some Quora labels are debatable. Part of the floor near 8% is label noise, so the true error at high thresholds is probably lower than shown.
- Real traffic has a different mix. With many true repeats, the wrong share falls. The rate at which different questions are served anyway (0.7% of Quora non-duplicates at 0.98) depends less on the mix.
- Only two small models were tested, with no reranker or second check.

## What the gateway does

- The exact cache is the default choice. It cannot confuse two questions.
- With the semantic cache on, everything except the last user message must match exactly: model, system prompt, history and parameters. Requests with tools skip it.
- Every reply says how it was served, in `x-turnpike-cache: exact` or `semantic`.
- Entries belong to one team and are never shared with another.

Reproduce: `uv run --extra semantic python -m bench.semantic_cache 0` (and `1`). Raw numbers: `results/semantic_cache_*.json`.
