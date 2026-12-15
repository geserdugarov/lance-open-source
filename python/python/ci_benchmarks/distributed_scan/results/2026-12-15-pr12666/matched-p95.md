# P95 by matched workload

Times are milliseconds. Each Stock / PR cell gives the median p95 across five runs for each build. The ratio range uses PR divided by stock separately at each matching seed. The control column lists builds whose repeated baseline stayed within ±5% in both calibration and comparison.

Fragment tasks use one candidate fragment per assignment. Sized tasks use the same physical row cap for both builds. Tables show pairs with the same task count. [Summary and build revisions](README.md)

## Matrix

| Layout | Index | Query | Concurrency | Session | Fragment Stock / PR (ms) | PR/stock range | Sized Stock / PR (ms) | PR/stock range | Controls within band |
| --- | --- | --- | ---: | --- | ---: | ---: | ---: | ---: | --- |
| large | absent | broad | 1 | warm | 26.43 / 26.46 | 0.981–1.011 | 23.91 / 23.58 | 0.977–1.021 | Stock |
| large | absent | broad | 4 | warm | 68.05 / 65.82 | 0.877–1.076 | 76.10 / 79.23 | 1.010–1.067 | Neither |
| large | absent | pruned-broad | 1 | warm | 17.64 / 17.58 | 0.971–1.013 | 7.54 / 7.71 | 0.970–1.063 | Both |
| large | absent | pruned-broad | 4 | warm | 25.50 / 24.59 | 0.965–0.996 | 24.83 / 25.41 | 0.987–1.047 | Neither |
| large | absent | selective | 1 | warm | 16.41 / 18.29 | 0.955–1.140 | 14.57 / 14.18 | 0.939–1.039 | Neither |
| large | absent | selective | 4 | warm | 41.77 / 40.21 | 0.947–1.016 | 50.34 / 50.61 | 0.955–1.112 | Neither |
| large | complete | broad | 1 | warm | 29.56 / 28.85 | 0.959–1.007 | 30.46 / 30.15 | 0.974–1.042 | Both |
| large | complete | broad | 4 | warm | 78.14 / 76.90 | 0.974–1.022 | 96.06 / 97.54 | 0.985–1.048 | Stock |
| large | complete | pruned-broad | 1 | warm | 21.64 / 21.97 | 0.969–1.024 | 11.29 / 11.47 | 0.984–1.027 | Both |
| large | complete | pruned-broad | 4 | warm | 41.66 / 40.63 | 0.946–1.018 | 38.47 / 38.68 | 0.956–1.022 | Stock |
| large | complete | selective | 1 | warm | 4.01 / 4.30 | 1.050–1.128 | 7.59 / 7.63 | 0.991–1.024 | Neither |
| large | complete | selective | 4 | warm | 9.33 / 9.73 | 0.977–1.163 | 21.32 / 22.09 | 0.958–1.143 | Neither |
| large | partial | broad | 1 | warm | 27.33 / 27.10 | 0.973–1.010 | 26.45 / 26.39 | 0.981–1.017 | Both |
| large | partial | broad | 4 | warm | 69.13 / 71.13 | 0.987–1.067 | 84.56 / 85.19 | 0.985–1.029 | Neither |
| large | partial | pruned-broad | 1 | warm | 17.14 / 17.44 | 0.981–1.037 | 7.45 / 7.50 | 0.990–1.020 | Both |
| large | partial | pruned-broad | 4 | warm | 23.48 / 25.99 | 0.995–1.125 | 23.46 / 24.03 | 0.942–1.050 | Neither |
| large | partial | selective | 1 | warm | 16.94 / 17.50 | 0.996–1.070 | 10.90 / 10.88 | 0.994–1.034 | Both |
| large | partial | selective | 4 | warm | 27.61 / 26.08 | 0.944–1.015 | 35.27 / 34.89 | 0.926–1.029 | Neither |
| skewed | absent | broad | 1 | warm | 45.24 / 45.16 | 0.981–1.038 | 33.80 / 33.42 | 0.969–1.003 | Both |
| skewed | absent | broad | 4 | warm | 121.90 / 120.47 | 0.976–0.992 | 97.98 / 98.50 | 0.962–1.044 | Stock |
| skewed | absent | pruned-broad | 1 | warm | 4.85 / 5.20 | 1.051–1.119 | 6.85 / 6.86 | 0.978–1.019 | Stock |
| skewed | absent | pruned-broad | 4 | warm | 10.79 / 11.27 | 1.026–1.078 | 11.68 / 11.12 | 0.855–0.981 | Neither |
| skewed | absent | selective | 1 | warm | 30.28 / 31.35 | 1.023–1.055 | 21.15 / 20.88 | 0.952–1.008 | PR |
| skewed | absent | selective | 4 | warm | 79.41 / 77.16 | 0.927–1.010 | 59.57 / 59.43 | 0.977–1.027 | Neither |
| skewed | complete | broad | 1 | warm | 56.96 / 56.66 | 0.977–1.003 | 37.41 / 37.42 | 0.994–1.019 | Both |
| skewed | complete | broad | 4 | warm | 160.09 / 161.13 | 0.985–1.021 | 111.27 / 112.64 | 0.996–1.023 | Both |
| skewed | complete | pruned-broad | 1 | warm | 7.55 / 7.76 | 1.013–1.036 | 8.51 / 8.57 | 0.997–1.014 | PR |
| skewed | complete | pruned-broad | 4 | warm | 23.24 / 23.44 | 0.996–1.013 | 23.08 / 23.04 | 0.995–1.005 | Stock |
| skewed | complete | selective | 1 | warm | 13.29 / 13.71 | 1.028–1.069 | 14.34 / 14.46 | 1.003–1.048 | Stock |
| skewed | complete | selective | 4 | warm | 41.74 / 41.67 | 0.934–1.051 | 37.55 / 36.40 | 0.948–1.022 | Neither |
| skewed | partial | broad | 1 | warm | 48.12 / 54.86 | 1.116–1.158 | 37.56 / 37.88 | 0.993–1.021 | Both |
| skewed | partial | broad | 4 | warm | 133.20 / 152.57 | 1.121–1.173 | 109.26 / 108.42 | 0.972–1.002 | Both |
| skewed | partial | pruned-broad | 1 | warm | 6.27 / 7.72 | 1.214–1.241 | 8.58 / 8.57 | 0.988–1.022 | Both |
| skewed | partial | pruned-broad | 4 | warm | 18.89 / 20.45 | 1.070–1.114 | 20.55 / 20.40 | 0.985–1.007 | Both |
| skewed | partial | selective | 1 | warm | 15.13 / 15.70 | 1.025–1.075 | 15.40 / 15.54 | 0.975–1.027 | Neither |
| skewed | partial | selective | 4 | warm | 45.17 / 46.47 | 0.995–1.093 | 40.31 / 40.30 | 0.980–1.013 | PR |
| tiny | absent | broad | 1 | warm | 72.90 / 74.50 | 1.012–1.038 | 39.78 / 39.56 | 0.949–1.019 | Stock |
| tiny | absent | broad | 4 | warm | 219.34 / 218.92 | 0.976–1.030 | 130.72 / 130.87 | 0.985–1.025 | Both |
| tiny | absent | pruned-broad | 1 | warm | 3.87 / 4.17 | 1.066–1.096 | 4.92 / 4.97 | 0.997–1.023 | PR |
| tiny | absent | pruned-broad | 4 | warm | 8.70 / 8.80 | 0.892–1.109 | 9.68 / 8.95 | 0.787–1.094 | Neither |
| tiny | absent | selective | 1 | warm | 55.85 / 57.25 | 1.011–1.074 | 24.09 / 24.27 | 0.929–1.063 | PR |
| tiny | absent | selective | 4 | warm | 176.47 / 177.82 | 0.961–1.046 | 91.08 / 89.64 | 0.951–1.011 | Neither |
| tiny | complete | broad | 1 | warm | 130.74 / 149.83 | 1.120–1.152 | 48.35 / 48.89 | 0.979–1.044 | Both |
| tiny | complete | broad | 4 | warm | 426.07 / 503.83 | 1.168–1.194 | 159.16 / 160.55 | 0.993–1.015 | Both |
| tiny | complete | pruned-broad | 1 | warm | 7.63 / 8.00 | 1.042–1.053 | 8.72 / 8.79 | 0.984–1.015 | Both |
| tiny | complete | pruned-broad | 4 | warm | 23.78 / 24.17 | 0.996–1.021 | 24.43 / 24.15 | 0.979–1.005 | Neither |
| tiny | complete | selective | 1 | warm | 54.07 / 55.05 | 0.994–1.053 | 9.09 / 9.04 | 0.976–1.008 | Stock |
| tiny | complete | selective | 4 | warm | 164.05 / 168.42 | 1.007–1.038 | 28.70 / 28.23 | 0.908–1.043 | Both |
| tiny | partial | broad | 1 | warm | 86.25 / 112.32 | 1.230–1.344 | 44.85 / 43.83 | 0.932–1.037 | PR |
| tiny | partial | broad | 4 | warm | 265.62 / 356.14 | 1.329–1.351 | 145.01 / 145.51 | 0.993–1.023 | Both |
| tiny | partial | pruned-broad | 1 | warm | 5.43 / 6.05 | 1.108–1.128 | 6.83 / 6.85 | 0.993–1.023 | Both |
| tiny | partial | pruned-broad | 4 | warm | 15.49 / 16.68 | 1.067–1.091 | 17.23 / 16.61 | 0.916–1.036 | Both |
| tiny | partial | selective | 1 | warm | 54.22 / 57.21 | 1.033–1.090 | 16.93 / 16.48 | 0.901–1.034 | PR |
| tiny | partial | selective | 4 | warm | 164.93 / 169.60 | 1.015–1.055 | 61.12 / 64.61 | 0.941–1.107 | Both |

## Stress

| Layout | Index | Query | Concurrency | Session | Fragment Stock / PR (ms) | PR/stock range | Sized Stock / PR (ms) | PR/stock range | Controls within band |
| --- | --- | --- | ---: | --- | ---: | ---: | ---: | ---: | --- |
| tiny | complete | selective | 1 | fresh | 209.02 / 234.14 | 1.101–1.138 | 121.86 / 124.08 | 1.007–1.039 | Both |
| tiny | complete | selective | 1 | warm | 190.91 / 208.67 | 1.090–1.114 | 109.67 / 109.67 | 0.979–1.013 | Both |
| tiny | complete | selective | 8 | fresh | 1573.71 / 1726.97 | 1.088–1.113 | 905.36 / 908.04 | 0.987–1.019 | Both |
| tiny | complete | selective | 8 | warm | 1533.18 / 1712.91 | 1.091–1.138 | 885.50 / 894.26 | 0.987–1.017 | Both |
| tiny | complete | selective | 32 | fresh | 5912.38 / 6419.51 | 1.083–1.096 | 3409.02 / 3432.97 | 0.999–1.015 | Both |
| tiny | complete | selective | 32 | warm | 5893.68 / 6451.75 | 1.077–1.098 | 3444.50 / 3457.27 | 0.997–1.015 | Both |
