[![Build](https://github.com/hsldevcom/siri2gtfsrt/workflows/Process%20master%20push%20or%20pr/badge.svg?branch=master)](https://github.com/HSLdevcom/siri2gtfsrt/actions)

siri2gtfsrt
===========

Convert SIRI JSON to GTFS-RT trip updates

Endpoints
---------

* `/FOLI` GTFS-RT trip updates (add `?debug` for text format). Responds with 503 until the first successful poll and when the last successful poll is older than `STALE_AFTER` seconds.
* `/health` readiness: 200 when a fresh feed is available, otherwise 503.
* `/live` liveness: always 200 while the process responds.

A failed poll (network error, status other than OK) keeps the previous feed. A single vehicle that cannot be converted is skipped.

Configuration (environment variables): `FOLI_URL`, `PORT`, `LOGLEVEL`, `STALE_AFTER` (default 600 s, 0 disables the limit).
