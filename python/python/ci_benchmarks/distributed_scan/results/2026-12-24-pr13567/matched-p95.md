# P95 by matched workload

Times are milliseconds. Each Full / partial cell gives the median p95 across five runs for each build. The ratio range uses partial divided by full separately at each matching seed. The control column lists builds whose repeated baseline stayed within ±5% in both calibration and comparison.

Fragment tasks use one candidate fragment per assignment. Sized tasks use the same physical row cap for both builds. Tables show pairs with the same task count. [Summary and build revisions](README.md)

## Matrix

| Layout | Index | Query | Concurrency | Session | Fragment Full / partial (ms) | Partial/full range | Sized Full / partial (ms) | Partial/full range | Controls within band |
| --- | --- | --- | ---: | --- | ---: | ---: | ---: | ---: | --- |
| large | absent | broad | 1 | warm | 27.12 / 27.92 | 1.003–1.036 | 24.50 / 25.27 | 1.018–1.067 | Both |
| large | absent | broad | 4 | warm | 70.97 / 73.95 | 0.966–1.078 | 79.07 / 82.83 | 0.998–1.077 | Neither |
| large | absent | pruned-broad | 1 | warm | 17.38 / 19.09 | 1.087–1.120 | 7.65 / 8.40 | 1.023–1.136 | Both |
| large | absent | pruned-broad | 4 | warm | 24.20 / 30.08 | 1.108–1.328 | 25.87 / 27.09 | 0.893–1.095 | Neither |
| large | absent | selective | 1 | warm | 17.88 / 18.32 | 0.985–1.098 | 15.28 / 15.84 | 0.975–1.091 | Neither |
| large | absent | selective | 4 | warm | 45.26 / 46.57 | 1.025–1.184 | 52.25 / 54.62 | 1.007–1.137 | Neither |
| large | complete | broad | 1 | warm | 28.91 / 27.82 | 0.944–1.033 | 29.57 / 25.15 | 0.840–0.903 | Both |
| large | complete | broad | 4 | warm | 75.80 / 74.03 | 0.944–0.999 | 96.28 / 83.15 | 0.789–0.889 | Partial |
| large | complete | pruned-broad | 1 | warm | 21.26 / 18.99 | 0.878–0.905 | 11.36 / 8.34 | 0.723–0.759 | Both |
| large | complete | pruned-broad | 4 | warm | 40.03 / 29.54 | 0.696–0.770 | 38.67 / 26.94 | 0.671–0.776 | Partial |
| large | complete | selective | 1 | warm | 4.27 / 18.51 | 4.115–4.617 | 7.74 / 16.44 | 2.001–2.179 | Neither |
| large | complete | selective | 4 | warm | 10.11 / 46.23 | 4.086–5.014 | 22.44 / 57.21 | 2.303–2.757 | Neither |
| large | partial | broad | 1 | warm | 25.92 / 27.60 | 1.055–1.087 | 24.56 / 24.76 | 0.972–1.020 | Full |
| large | partial | broad | 4 | warm | 67.48 / 73.42 | 1.077–1.111 | 79.94 / 81.61 | 0.989–1.045 | Full |
| large | partial | pruned-broad | 1 | warm | 17.33 / 18.96 | 1.068–1.141 | 7.42 / 8.33 | 1.099–1.139 | Partial |
| large | partial | pruned-broad | 4 | warm | 23.21 / 29.26 | 1.232–1.325 | 24.47 / 27.14 | 1.072–1.164 | Neither |
| large | partial | selective | 1 | warm | 17.25 / 18.22 | 1.013–1.115 | 10.98 / 15.75 | 1.370–1.503 | Both |
| large | partial | selective | 4 | warm | 25.38 / 47.35 | 1.671–1.883 | 34.73 / 53.50 | 1.431–1.587 | Neither |
| skewed | absent | broad | 1 | warm | 46.65 / 47.99 | 1.007–1.047 | 34.41 / 35.56 | 1.008–1.049 | Both |
| skewed | absent | broad | 4 | warm | 126.39 / 129.12 | 1.009–1.047 | 99.96 / 103.56 | 0.988–1.052 | Both |
| skewed | absent | pruned-broad | 1 | warm | 5.21 / 5.46 | 1.043–1.081 | 6.92 / 7.22 | 1.038–1.063 | Partial |
| skewed | absent | pruned-broad | 4 | warm | 11.39 / 12.27 | 0.993–1.117 | 11.53 / 12.48 | 1.065–1.140 | Neither |
| skewed | absent | selective | 1 | warm | 32.47 / 33.54 | 0.997–1.089 | 21.62 / 22.98 | 1.023–1.076 | Both |
| skewed | absent | selective | 4 | warm | 83.03 / 86.44 | 1.016–1.080 | 63.53 / 65.99 | 1.019–1.077 | Full |
| skewed | complete | broad | 1 | warm | 55.68 / 48.42 | 0.839–0.872 | 37.21 / 35.78 | 0.945–0.990 | Both |
| skewed | complete | broad | 4 | warm | 157.80 / 129.04 | 0.801–0.848 | 110.45 / 106.00 | 0.924–0.964 | Both |
| skewed | complete | pruned-broad | 1 | warm | 7.82 / 5.52 | 0.701–0.710 | 8.65 / 7.30 | 0.819–0.848 | Both |
| skewed | complete | pruned-broad | 4 | warm | 23.61 / 12.45 | 0.511–0.538 | 23.41 / 12.54 | 0.507–0.540 | Both |
| skewed | complete | selective | 1 | warm | 13.77 / 33.19 | 2.281–2.423 | 14.46 / 22.87 | 1.557–1.625 | Neither |
| skewed | complete | selective | 4 | warm | 43.09 / 87.86 | 1.998–2.117 | 36.47 / 65.93 | 1.784–1.885 | Neither |
| skewed | partial | broad | 1 | warm | 48.30 / 48.13 | 0.989–1.023 | 34.94 / 35.42 | 1.004–1.031 | Both |
| skewed | partial | broad | 4 | warm | 131.23 / 132.72 | 0.990–1.042 | 99.70 / 104.19 | 1.018–1.076 | Both |
| skewed | partial | pruned-broad | 1 | warm | 6.46 / 5.55 | 0.840–0.892 | 8.57 / 7.23 | 0.829–0.846 | Both |
| skewed | partial | pruned-broad | 4 | warm | 18.88 / 12.27 | 0.633–0.663 | 20.77 / 13.04 | 0.608–0.668 | Both |
| skewed | partial | selective | 1 | warm | 15.47 / 33.42 | 2.093–2.187 | 15.92 / 22.89 | 1.394–1.496 | Neither |
| skewed | partial | selective | 4 | warm | 45.86 / 89.16 | 1.792–2.002 | 40.12 / 70.22 | 1.657–1.760 | Neither |
| tiny | absent | broad | 1 | warm | 74.00 / 78.62 | 1.001–1.070 | 40.05 / 41.79 | 1.015–1.074 | Both |
| tiny | absent | broad | 4 | warm | 224.08 / 231.36 | 1.007–1.076 | 134.99 / 139.17 | 0.985–1.038 | Both |
| tiny | absent | pruned-broad | 1 | warm | 4.21 / 4.49 | 1.031–1.083 | 5.00 / 5.28 | 1.039–1.057 | Both |
| tiny | absent | pruned-broad | 4 | warm | 9.11 / 9.79 | 0.949–1.209 | 9.26 / 9.99 | 0.997–1.164 | Neither |
| tiny | absent | selective | 1 | warm | 59.15 / 61.54 | 1.004–1.089 | 25.23 / 25.81 | 1.009–1.063 | Both |
| tiny | absent | selective | 4 | warm | 180.06 / 178.78 | 0.971–1.042 | 90.91 / 92.27 | 0.998–1.053 | Neither |
| tiny | complete | broad | 1 | warm | 132.60 / 76.37 | 0.574–0.591 | 45.82 / 41.99 | 0.883–0.948 | Both |
| tiny | complete | broad | 4 | warm | 428.77 / 230.21 | 0.528–0.541 | 153.25 / 139.04 | 0.881–0.915 | Both |
| tiny | complete | pruned-broad | 1 | warm | 8.02 / 4.54 | 0.560–0.577 | 8.78 / 5.24 | 0.590–0.618 | Full |
| tiny | complete | pruned-broad | 4 | warm | 24.24 / 9.91 | 0.390–0.452 | 24.00 / 10.83 | 0.407–0.487 | Partial |
| tiny | complete | selective | 1 | warm | 54.68 / 62.20 | 1.107–1.201 | 8.94 / 25.08 | 2.734–2.839 | Full |
| tiny | complete | selective | 4 | warm | 166.85 / 177.25 | 1.057–1.066 | 28.71 / 97.86 | 3.231–3.677 | Both |
| tiny | partial | broad | 1 | warm | 86.53 / 77.48 | 0.860–0.903 | 41.75 / 42.06 | 0.964–1.062 | Full |
| tiny | partial | broad | 4 | warm | 268.08 / 237.59 | 0.866–0.898 | 137.81 / 139.00 | 0.967–1.043 | Both |
| tiny | partial | pruned-broad | 1 | warm | 5.74 / 4.43 | 0.762–0.810 | 6.85 / 5.27 | 0.759–0.782 | Partial |
| tiny | partial | pruned-broad | 4 | warm | 15.75 / 9.85 | 0.600–0.627 | 16.55 / 9.94 | 0.579–0.645 | Both |
| tiny | partial | selective | 1 | warm | 55.62 / 61.84 | 1.087–1.130 | 16.79 / 27.24 | 1.542–1.728 | Neither |
| tiny | partial | selective | 4 | warm | 169.56 / 177.41 | 1.030–1.065 | 59.78 / 101.08 | 1.536–1.787 | Full |

## Stress

| Layout | Index | Query | Concurrency | Session | Fragment Full / partial (ms) | Partial/full range | Sized Full / partial (ms) | Partial/full range | Controls within band |
| --- | --- | --- | ---: | --- | ---: | ---: | ---: | ---: | --- |
| tiny | complete | selective | 1 | fresh | 212.05 / 653.38 | 2.998–3.137 | 119.83 / 582.47 | 4.808–4.928 | Both |
| tiny | complete | selective | 1 | warm | 194.79 / 645.18 | 3.235–3.384 | 106.47 / 578.33 | 5.303–5.522 | Partial |
| tiny | complete | selective | 8 | fresh | 1596.87 / 5863.58 | 3.646–3.684 | 888.36 / 5339.11 | 5.957–6.068 | Both |
| tiny | complete | selective | 8 | warm | 1567.98 / 5813.75 | 3.696–3.752 | 869.46 / 5326.17 | 6.099–6.146 | Both |
| tiny | complete | selective | 32 | fresh | 5981.64 / 23057.17 | 3.823–3.870 | 3367.23 / 21151.28 | 6.252–6.348 | Both |
| tiny | complete | selective | 32 | warm | 5991.36 / 22983.99 | 3.833–3.857 | 3366.21 / 21114.81 | 6.159–6.326 | Both |
