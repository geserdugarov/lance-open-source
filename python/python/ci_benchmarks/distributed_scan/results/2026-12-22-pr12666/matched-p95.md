# P95 by matched workload

Times are milliseconds. Each Stock / PR cell gives the median p95 across five runs for each build. The ratio range uses PR divided by stock separately at each matching seed. The control column lists builds whose repeated baseline stayed within ±5% in both calibration and comparison.

Fragment tasks use one candidate fragment per assignment. Sized tasks use the same physical row cap for both builds. Tables show pairs with the same task count. [Summary and build revisions](README.md)

## Matrix

| Layout | Index | Query | Concurrency | Session | Fragment Stock / PR (ms) | PR/stock range | Sized Stock / PR (ms) | PR/stock range | Controls within band |
| --- | --- | --- | ---: | --- | ---: | ---: | ---: | ---: | --- |
| large | absent | broad | 1 | warm | 25.95 / 26.61 | 1.004–1.062 | 23.73 / 23.56 | 0.969–1.026 | Stock |
| large | absent | broad | 4 | warm | 70.18 / 66.39 | 0.895–1.102 | 80.88 / 78.76 | 0.941–0.994 | Neither |
| large | absent | pruned-broad | 1 | warm | 17.55 / 17.73 | 0.996–1.025 | 7.81 / 7.74 | 0.983–1.035 | Both |
| large | absent | pruned-broad | 4 | warm | 25.36 / 23.67 | 0.920–1.061 | 25.05 / 26.30 | 0.915–1.166 | Neither |
| large | absent | selective | 1 | warm | 16.94 / 16.66 | 0.937–1.086 | 15.06 / 14.61 | 0.938–1.005 | Neither |
| large | absent | selective | 4 | warm | 41.85 / 40.63 | 0.962–1.044 | 51.49 / 50.84 | 0.937–1.099 | Neither |
| large | complete | broad | 1 | warm | 28.51 / 28.75 | 0.999–1.044 | 29.76 / 30.14 | 0.991–1.025 | Both |
| large | complete | broad | 4 | warm | 77.25 / 76.92 | 0.952–1.017 | 98.67 / 98.89 | 0.984–1.027 | Neither |
| large | complete | pruned-broad | 1 | warm | 21.28 / 21.39 | 0.978–1.028 | 11.36 / 11.46 | 0.995–1.015 | Both |
| large | complete | pruned-broad | 4 | warm | 40.72 / 40.02 | 0.967–0.990 | 39.07 / 39.29 | 0.972–1.035 | PR |
| large | complete | selective | 1 | warm | 4.02 / 4.44 | 1.071–1.120 | 7.73 / 7.85 | 1.001–1.041 | Neither |
| large | complete | selective | 4 | warm | 9.47 / 9.99 | 0.938–1.154 | 22.79 / 21.33 | 0.889–0.989 | Neither |
| large | partial | broad | 1 | warm | 26.41 / 26.11 | 0.977–1.004 | 24.46 / 24.54 | 0.989–1.034 | Both |
| large | partial | broad | 4 | warm | 68.97 / 66.76 | 0.910–1.025 | 81.31 / 81.33 | 0.979–1.056 | Neither |
| large | partial | pruned-broad | 1 | warm | 17.25 / 17.47 | 0.978–1.037 | 7.49 / 7.45 | 0.960–1.066 | Both |
| large | partial | pruned-broad | 4 | warm | 24.05 / 22.94 | 0.934–0.979 | 23.73 / 23.62 | 0.996–1.073 | Neither |
| large | partial | selective | 1 | warm | 17.50 / 17.77 | 0.995–1.036 | 10.90 / 10.97 | 0.984–1.046 | Both |
| large | partial | selective | 4 | warm | 27.67 / 25.90 | 0.866–1.010 | 35.70 / 35.13 | 0.966–1.044 | Neither |
| skewed | absent | broad | 1 | warm | 44.78 / 46.11 | 1.018–1.050 | 33.59 / 33.86 | 0.984–1.022 | Stock |
| skewed | absent | broad | 4 | warm | 123.20 / 122.91 | 0.971–1.013 | 98.66 / 98.86 | 0.960–1.023 | PR |
| skewed | absent | pruned-broad | 1 | warm | 4.84 / 5.25 | 1.047–1.120 | 6.90 / 6.96 | 0.987–1.028 | Neither |
| skewed | absent | pruned-broad | 4 | warm | 11.05 / 11.24 | 0.972–1.057 | 11.38 / 11.54 | 0.993–1.099 | Neither |
| skewed | absent | selective | 1 | warm | 30.37 / 31.39 | 0.997–1.036 | 21.29 / 21.06 | 0.986–1.003 | Both |
| skewed | absent | selective | 4 | warm | 80.16 / 78.51 | 0.941–1.022 | 61.28 / 59.57 | 0.961–1.013 | Neither |
| skewed | complete | broad | 1 | warm | 55.94 / 55.85 | 0.976–1.017 | 37.14 / 37.43 | 0.996–1.010 | Both |
| skewed | complete | broad | 4 | warm | 158.49 / 158.38 | 0.982–1.011 | 110.02 / 109.60 | 0.986–1.026 | Both |
| skewed | complete | pruned-broad | 1 | warm | 7.68 / 7.80 | 1.011–1.026 | 8.60 / 8.56 | 0.989–1.018 | Both |
| skewed | complete | pruned-broad | 4 | warm | 23.62 / 23.27 | 0.973–0.987 | 23.34 / 23.07 | 0.985–1.000 | Both |
| skewed | complete | selective | 1 | warm | 13.39 / 13.79 | 1.013–1.070 | 14.62 / 14.51 | 0.980–1.024 | Neither |
| skewed | complete | selective | 4 | warm | 41.76 / 42.52 | 0.971–1.044 | 37.09 / 36.46 | 0.968–1.033 | Both |
| skewed | partial | broad | 1 | warm | 48.20 / 48.60 | 0.992–1.014 | 35.16 / 34.81 | 0.969–1.003 | Both |
| skewed | partial | broad | 4 | warm | 134.76 / 131.82 | 0.970–1.000 | 99.90 / 100.56 | 0.982–1.015 | Both |
| skewed | partial | pruned-broad | 1 | warm | 6.31 / 6.48 | 1.014–1.059 | 8.58 / 8.63 | 0.997–1.012 | Both |
| skewed | partial | pruned-broad | 4 | warm | 19.13 / 18.75 | 0.970–0.991 | 20.60 / 20.56 | 0.987–1.030 | Both |
| skewed | partial | selective | 1 | warm | 15.59 / 15.82 | 0.995–1.071 | 15.47 / 15.62 | 0.994–1.038 | Neither |
| skewed | partial | selective | 4 | warm | 44.77 / 46.72 | 0.988–1.058 | 40.73 / 40.35 | 0.920–1.011 | Neither |
| tiny | absent | broad | 1 | warm | 73.66 / 74.82 | 0.992–1.044 | 40.63 / 39.94 | 0.958–1.065 | PR |
| tiny | absent | broad | 4 | warm | 220.83 / 220.51 | 0.987–1.038 | 132.31 / 133.28 | 0.989–1.025 | Both |
| tiny | absent | pruned-broad | 1 | warm | 3.92 / 4.25 | 1.056–1.105 | 4.96 / 5.04 | 0.997–1.053 | PR |
| tiny | absent | pruned-broad | 4 | warm | 8.84 / 9.31 | 0.990–1.208 | 9.24 / 9.08 | 0.934–1.077 | Neither |
| tiny | absent | selective | 1 | warm | 56.21 / 58.84 | 1.006–1.075 | 24.02 / 24.75 | 0.967–1.056 | Both |
| tiny | absent | selective | 4 | warm | 176.60 / 180.79 | 0.995–1.028 | 90.09 / 89.96 | 0.981–1.000 | Neither |
| tiny | complete | broad | 1 | warm | 132.01 / 133.25 | 0.984–1.021 | 46.89 / 46.37 | 0.968–1.037 | Both |
| tiny | complete | broad | 4 | warm | 431.38 / 431.51 | 0.993–1.003 | 153.09 / 152.99 | 0.993–1.007 | PR |
| tiny | complete | pruned-broad | 1 | warm | 7.77 / 7.94 | 1.020–1.034 | 8.75 / 8.67 | 0.979–1.009 | PR |
| tiny | complete | pruned-broad | 4 | warm | 24.05 / 24.14 | 0.962–1.027 | 23.93 / 23.99 | 0.981–1.039 | Neither |
| tiny | complete | selective | 1 | warm | 54.37 / 56.60 | 1.027–1.065 | 9.04 / 8.92 | 0.987–1.004 | Stock |
| tiny | complete | selective | 4 | warm | 166.19 / 168.69 | 1.007–1.040 | 27.44 / 28.88 | 0.961–1.083 | Both |
| tiny | partial | broad | 1 | warm | 87.05 / 87.17 | 0.997–1.031 | 41.71 / 42.32 | 0.959–1.053 | PR |
| tiny | partial | broad | 4 | warm | 268.32 / 269.69 | 0.991–1.015 | 137.41 / 137.40 | 0.975–1.006 | Both |
| tiny | partial | pruned-broad | 1 | warm | 5.56 / 5.75 | 1.023–1.042 | 6.92 / 6.88 | 0.987–1.002 | Both |
| tiny | partial | pruned-broad | 4 | warm | 15.49 / 15.53 | 0.965–1.044 | 16.43 / 16.65 | 0.981–1.014 | PR |
| tiny | partial | selective | 1 | warm | 54.73 / 56.02 | 1.009–1.066 | 16.60 / 16.70 | 0.949–1.074 | Both |
| tiny | partial | selective | 4 | warm | 167.57 / 167.78 | 0.995–1.023 | 60.83 / 61.70 | 0.933–1.106 | Stock |

## Stress

| Layout | Index | Query | Concurrency | Session | Fragment Stock / PR (ms) | PR/stock range | Sized Stock / PR (ms) | PR/stock range | Controls within band |
| --- | --- | --- | ---: | --- | ---: | ---: | ---: | ---: | --- |
| tiny | complete | selective | 1 | fresh | 210.36 / 221.34 | 1.039–1.052 | 119.43 / 122.50 | 1.006–1.058 | Both |
| tiny | complete | selective | 1 | warm | 192.92 / 197.77 | 1.013–1.030 | 105.88 / 106.34 | 0.995–1.097 | Stock |
| tiny | complete | selective | 8 | fresh | 1586.32 / 1635.19 | 1.021–1.039 | 890.21 / 892.86 | 0.993–1.008 | Both |
| tiny | complete | selective | 8 | warm | 1552.73 / 1609.57 | 1.020–1.050 | 873.95 / 880.47 | 0.998–1.021 | Both |
| tiny | complete | selective | 32 | fresh | 5953.33 / 6166.32 | 1.027–1.041 | 3365.91 / 3377.45 | 1.001–1.015 | Both |
| tiny | complete | selective | 32 | warm | 5967.65 / 6147.83 | 1.028–1.034 | 3372.02 / 3403.83 | 1.000–1.018 | Both |
