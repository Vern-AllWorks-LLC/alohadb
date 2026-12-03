### locomo: 10 histories, 1536 questions (`locomo_hash.json`)

Ingest `extractor`, embedder `hash`: 5,882 turns → 5,882 memories in 20.33 s (289.4 turns/s), memory table 6.8 MiB.

| preset | turn recall@5 | turn recall@10 | turn recall@20 | session recall@5 | session recall@10 | session recall@20 | session hit@5 | recall p50 / p95 ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| hybrid | 0.330 | 0.480 | 0.588 | 0.638 | 0.798 | 0.888 | 0.708 | 21.62 / 38.25 |
| keyword | 0.487 | 0.574 | 0.654 | 0.725 | 0.810 | 0.884 | 0.790 | 12.06 / 29.2 |
| semantic | 0.326 | 0.405 | 0.495 | 0.625 | 0.747 | 0.871 | 0.693 | 10.24 / 22.57 |
| no_graph | 0.465 | 0.546 | 0.620 | 0.731 | 0.829 | 0.901 | 0.803 | 17.28 / 37.0 |
| no_recency | 0.302 | 0.464 | 0.580 | 0.597 | 0.770 | 0.879 | 0.667 | 44.4 / 93.87 |

By question category (`hybrid`, k = 10):

| category | questions | turn recall@10 | session recall@10 |
|---|---:|---:|---:|
| cat1 | 282 | 0.235 | 0.589 |
| cat2 | 321 | 0.557 | 0.802 |
| cat3 | 92 | 0.217 | 0.526 |
| cat4 | 841 | 0.561 | 0.896 |

### longmemeval: 100 histories, 100 questions (`longmemeval_s_100_hash.json`)

Ingest `remember`, embedder `hash`: 49,660 turns → 49,422 memories in 109.68 s (452.8 turns/s), memory table 127.5 MiB.

| preset | turn recall@5 | turn recall@10 | turn recall@20 | session recall@5 | session recall@10 | session recall@20 | session hit@5 | recall p50 / p95 ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| hybrid | 0.492 | 0.679 | 0.784 | 0.821 | 0.893 | 0.959 | 0.960 | 13.8 / 20.75 |
| keyword | 0.190 | 0.339 | 0.560 | 0.756 | 0.875 | 0.967 | 0.870 | 8.3 / 13.85 |
| semantic | 0.641 | 0.755 | 0.812 | 0.832 | 0.913 | 0.941 | 0.960 | 7.84 / 10.04 |
| no_graph | 0.492 | 0.679 | 0.784 | 0.821 | 0.893 | 0.959 | 0.960 | 13.31 / 19.31 |
| no_recency | 0.560 | 0.691 | 0.793 | 0.831 | 0.912 | 0.950 | 0.940 | 13.54 / 19.79 |

By question category (`hybrid`, k = 10):

| category | questions | turn recall@10 | session recall@10 |
|---|---:|---:|---:|
| multi-session | 36 | 0.358 | 0.787 |
| single-session-user | 64 | 0.859 | 0.953 |

