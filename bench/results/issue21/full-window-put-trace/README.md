# Full-window MinIO PUT trace

The hosted 40k offered rows/s run recovered all 4.73M acknowledged rows exactly. Receipt-to-visible p95 was 4.11 s. The projected trace contains 2,552 successful PUTs, including the starting probe and 489 manifest events. The separate client-side counter measured 473 foreground manifest PUT observations. Client and server maxima describe different measurement scopes and are not joined by request ID.

[Run and complete artifact](https://github.com/explise/verdigris/actions/runs/46358164840)
