<p align="center">
  <a href="https://query.farm">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/logo/wordmark-dark.svg">
      <img src="https://query.farm/media-kit/logo/wordmark-light.svg" alt="Query.Farm" width="300">
    </picture>
  </a>
</p>

<h1 align="center">US Occupational Wages by Metro, State and Occupation in DuckDB</h1>

<p align="center">
  <a href="https://github.com/Query-farm/vgi-us-wages/actions/workflows/ci.yml"><img src="https://github.com/Query-farm/vgi-us-wages/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"></a>
  <a href="https://github.com/Query-farm/vgi-us-wages/releases/latest"><img src="https://img.shields.io/github/v/release/Query-farm/vgi-us-wages?sort=semver&color=45632F" alt="Latest release"></a>
  <a href="https://query.farm/products/orchard/connectors/us-wages/"><img src="https://img.shields.io/badge/docs-Orchard-D9A441" alt="Documentation on Orchard"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-0BSD-blue" alt="License: 0BSD"></a>
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/shields/vgi-worker.svg" alt="vgi worker: query.farm" height="20"></a>
</p>

<p align="center"><b>vgi-us-wages</b> · a <a href="https://query.farm/vgi/">VGI</a> worker by <a href="https://query.farm">Query.Farm</a></p>

Employment and pay for about 830 occupations across the United States, every state and
territory, about 390 metropolitan areas and 140 nonmetropolitan areas, straight from the
Bureau of Labor Statistics [Occupational Employment and Wage Statistics](https://www.bls.gov/oes/)
(OEWS) survey, as SQL. Add the SOC 2018 occupation hierarchy, a job-title search over
54,000 O*NET alternate titles, and a ZIP-code-to-metro lookup. No API key.

<p align="center">
  <a href="https://query.farm/products/orchard/connectors/us-wages/">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/products/orchard/orchard-banner-dark.png">
      <img src="https://query.farm/media-kit/products/orchard/orchard-banner-light.png" alt="Documentation and hosting on Orchard: every function and table with runnable examples; run it yourself or let Query.Farm host it" width="640">
    </picture>
  </a>
</p>

## Quick start

```sql
SET allow_extension_repositories = 'allowed';

CREATE EXTENSION REPOSITORY IF NOT EXISTS query_farm
    WITH PREFIX 'https://duckdb-extensions.query.farm';

INSTALL vgi FROM query_farm;
LOAD vgi FROM query_farm;

ATTACH 'us_wages' AS us_wages (
  TYPE vgi,
  LOCATION 'uvx --from git+https://github.com/Query-farm/vgi-us-wages@v0.2.0 vgi-us-wages-worker'
);

-- The five metro areas paying registered nurses the highest median wage
SELECT area_title, a_median, tot_emp
FROM us_wages.main.wages(occupation := '29-1141', area_type := 'metro')
WHERE a_median IS NOT NULL
ORDER BY a_median DESC
LIMIT 5;

-- Median annual pay of each major occupation group in California
SELECT occ_code, occ_title, a_median
FROM us_wages.main.wages(area := '06')
WHERE o_group = 'major'
ORDER BY a_median DESC NULLS LAST;

-- Software developer pay in the metro area that contains ZIP 94103
SELECT area_title, cbsa_code, estimate_geography, a_median
FROM us_wages.main.wages_for_zip('94103', '15-1252')
ORDER BY area_code;
```

## Documentation

- **[Orchard: US Occupational Wages by Metro, State and Occupation](https://query.farm/products/orchard/connectors/us-wages/)**: every function and table, with examples you can run, and setup for each way to run the worker (release binary, signed Docker image, or your own server).
- [Catalog reference](https://query.farm/products/orchard/connectors/us-wages/#catalog): the full list of functions and tables with their arguments and columns.
- [What is VGI?](https://query.farm/vgi/): the protocol that connects workers like this one to DuckDB.

<p align="center">
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/products/vgi/vgi-logo.png" alt="VGI: Vector Gateway Interface" width="160"></a>
</p>

## Development

```bash
make check                 # ruff, mypy, pydoclint, pytest, SQL tests over stdio/launch/http, vgi-lint
make test-unit
make test-sql TRANSPORT=stdio
```

## License

0BSD, see [LICENSE](LICENSE). Written by [Query.Farm](https://query.farm).

Copyright 2026 Query Farm LLC - https://query.farm
