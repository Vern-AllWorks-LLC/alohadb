Rows: 2,000,000 · machine: 2 vCPU, 7.5 GiB RAM, x86_64 · 2026-12-03 · primary key: no · cold runs: yes

| | AlohaDB 21.9 (heap) | AlohaDB 21.9 (pg_columnar) | AlohaDB 21.9 (Parquet via parquetio FDW) |
|---|---:|---:|---:|
| Load (COPY; parquet: COPY + write_parquet), s | 18.1 | 27.1 | 26.9 |
| VACUUM ANALYZE (parquet: ANALYZE), s | 5.2 | 6.8 | 10.8 |
| Load average during the queries (1/5/15 min, start → end) | 1.55 1.64 1.23 → 3.22 2.36 1.57 | 2.38 2.24 1.56 → 1.83 2.12 1.59 | 1.65 2.04 1.59 → 1.88 1.98 1.61 |
| Table size (parquet: file size) | 1,410 MiB | 185 MiB | 192 MiB |
| 43 queries, cold | 52.4 s total, geomean 1.095 s | 32.2 s total, geomean 0.490 s | 28.9 s total, geomean 0.411 s |
| 43 queries, hot | 45.8 s total, geomean 0.921 s | 28.2 s total, geomean 0.407 s | 25.2 s total, geomean 0.330 s |

| Query | heap cold | heap hot | columnar cold | columnar hot | parquet cold | parquet hot | columnar hot speed-up | parquet hot speed-up |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Q1 | 0.741 | 0.444 | 0.226 | 0.168 | 0.078 | 0.067 | 2.6x | 6.7x |
| Q2 | 0.844 | 0.671 | 0.221 | 0.181 | 0.086 | 0.066 | 3.7x | 10.2x |
| Q3 | 0.735 | 0.672 | 0.241 | 0.218 | 0.173 | 0.144 | 3.1x | 4.7x |
| Q4 | 0.674 | 0.486 | 0.212 | 0.189 | 0.126 | 0.107 | 2.6x | 4.5x |
| Q5 | 0.951 | 0.859 | 0.596 | 0.560 | 0.305 | 0.266 | 1.5x | 3.2x |
| Q6 | 1.223 | 1.065 | 0.791 | 0.683 | 0.769 | 0.479 | 1.6x | 2.2x |
| Q7 | 0.773 | 0.707 | 0.216 | 0.198 | 0.133 | 0.102 | 3.6x | 6.9x |
| Q8 | 0.859 | 0.614 | 0.256 | 0.222 | 0.109 | 0.080 | 2.8x | 7.7x |
| Q9 | 1.321 | 1.320 | 1.280 | 1.076 | 1.041 | 0.860 | 1.2x | 1.5x |
| Q10 | 1.875 | 1.544 | 1.330 | 1.138 | 1.029 | 0.983 | 1.4x | 1.6x |
| Q11 | 0.783 | 0.626 | 0.287 | 0.218 | 0.240 | 0.166 | 2.9x | 3.8x |
| Q12 | 0.726 | 0.629 | 0.317 | 0.241 | 0.242 | 0.188 | 2.6x | 3.3x |
| Q13 | 0.873 | 0.808 | 0.377 | 0.298 | 0.282 | 0.222 | 2.7x | 3.6x |
| Q14 | 0.888 | 0.831 | 0.406 | 0.390 | 0.602 | 0.405 | 2.1x | 2.1x |
| Q15 | 0.929 | 0.804 | 0.553 | 0.467 | 0.461 | 0.273 | 1.7x | 2.9x |
| Q16 | 0.907 | 0.792 | 0.460 | 0.412 | 0.316 | 0.304 | 1.9x | 2.6x |
| Q17 | 1.284 | 1.184 | 0.932 | 0.767 | 0.678 | 0.530 | 1.5x | 2.2x |
| Q18 | 1.097 | 1.010 | 0.754 | 0.635 | 0.457 | 0.488 | 1.6x | 2.1x |
| Q19 | 2.018 | 1.910 | 1.641 | 1.416 | 1.373 | 1.250 | 1.3x | 1.5x |
| Q20 | 0.822 | 0.510 | 0.043 | 0.023 | 0.060 | 0.037 | 21.8x | 13.9x |
| Q21 | 0.905 | 0.713 | 0.508 | 0.475 | 0.373 | 0.327 | 1.5x | 2.2x |
| Q22 | 0.861 | 0.815 | 0.551 | 0.465 | 0.448 | 0.375 | 1.8x | 2.2x |
| Q23 | 1.070 | 0.868 | 0.618 | 0.552 | 0.671 | 0.698 | 1.6x | 1.2x |
| Q24 | 1.038 | 0.673 | 2.063 | 1.768 | 1.579 | 1.506 | 0.4x | 0.4x |
| Q25 | 0.970 | 0.609 | 0.309 | 0.223 | 0.152 | 0.113 | 2.7x | 5.4x |
| Q26 | 0.692 | 0.631 | 0.236 | 0.201 | 0.184 | 0.149 | 3.1x | 4.2x |
| Q27 | 0.978 | 0.678 | 0.297 | 0.231 | 0.151 | 0.141 | 2.9x | 4.8x |
| Q28 | 1.203 | 1.049 | 0.666 | 0.617 | 0.665 | 0.522 | 1.7x | 2.0x |
| Q29 | 5.736 | 5.689 | 5.452 | 5.149 | 5.198 | 5.085 | 1.1x | 1.1x |
| Q30 | 1.541 | 1.482 | 1.070 | 1.068 | 1.689 | 1.641 | 1.4x | 0.9x |
| Q31 | 0.956 | 0.828 | 0.768 | 0.539 | 0.508 | 0.338 | 1.5x | 2.5x |
| Q32 | 1.125 | 0.888 | 0.705 | 0.610 | 0.556 | 0.376 | 1.5x | 2.4x |
| Q33 | 2.687 | 2.612 | 2.591 | 2.220 | 2.452 | 1.981 | 1.2x | 1.3x |
| Q34 | 1.773 | 1.821 | 1.187 | 1.192 | 1.158 | 1.092 | 1.5x | 1.7x |
| Q35 | 1.847 | 1.685 | 1.271 | 1.147 | 1.207 | 1.162 | 1.5x | 1.5x |
| Q36 | 1.274 | 1.018 | 0.551 | 0.500 | 0.446 | 0.394 | 2.0x | 2.6x |
| Q37 | 1.315 | 1.068 | 0.417 | 0.405 | 0.639 | 0.485 | 2.6x | 2.2x |
| Q38 | 0.913 | 0.784 | 0.199 | 0.160 | 0.283 | 0.252 | 4.9x | 3.1x |
| Q39 | 0.776 | 0.690 | 0.145 | 0.111 | 0.261 | 0.168 | 6.2x | 4.1x |
| Q40 | 1.451 | 1.197 | 0.843 | 0.709 | 1.023 | 0.922 | 1.7x | 1.3x |
| Q41 | 1.203 | 0.896 | 0.192 | 0.115 | 0.189 | 0.113 | 7.8x | 7.9x |
| Q42 | 0.962 | 0.850 | 0.177 | 0.104 | 0.258 | 0.169 | 8.1x | 5.0x |
| Q43 | 0.833 | 0.769 | 0.206 | 0.143 | 0.273 | 0.198 | 5.4x | 3.9x |

Times in seconds; hot = best of the runs after the first; speed-up = heap hot / engine hot.

Parquet scans that skipped data (row groups read / skipped by statistics / skipped by page index; pages skipped), from EXPLAIN ANALYZE:

| Query | row groups | pages skipped |
|---:|---|---:|
| Q20 | 14 read, 2 skipped by statistics, 0 by page index | 41 |
| Q23 | 16 read, 0 skipped by statistics, 0 by page index | 7 |
| Q24 | 16 read, 0 skipped by statistics, 0 by page index | 1794 |
| Q37 | 10 read, 6 skipped by statistics, 0 by page index | 31 |
| Q38 | 10 read, 6 skipped by statistics, 0 by page index | 24 |
| Q39 | 10 read, 6 skipped by statistics, 0 by page index | 40 |
| Q40 | 10 read, 6 skipped by statistics, 0 by page index | 48 |
| Q41 | 10 read, 6 skipped by statistics, 0 by page index | 31 |
| Q42 | 10 read, 6 skipped by statistics, 0 by page index | 37 |
| Q43 | 10 read, 6 skipped by statistics, 0 by page index | 25 |
