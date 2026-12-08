# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added
- `ukpyn.integrations.smart_meter`: restricted smart meter Parquet data from Azure Blob Storage (`dsodataset/smart_meter_voltage_competition`), authenticated with a user-issued SAS token (`UKPN_SMART_METER_SAS_TOKEN`). Supports listing files, downloading with local caching, previewing large CSVs without a full download, and loading one or many Parquet or CSV files into a pandas DataFrame. Install with `pip install ukpyn[smart-meter]`.
- Tutorial 12 (`tutorials/12-smart-meter-voltage-data.ipynb`): loading and analysing the restricted smart meter voltage dataset.

## [1.4.4] - 2026-10-21

### Security
- Require certifi 2026.10.19 or newer, including for optional integrations, and uv 0.13.4 or newer for project tooling.
- Enforce patched pip and certifi minimums in Python installation workflows and update the PyPI/TestPyPI publishing action to v1.14.3 for its patched certifi and sigstore dependencies.
- Document system/custom CA maintenance, existing-environment upgrades, downstream container rebuilds, and the publishing action's remaining embedded pip version limitation.

## [1.4.3] - 2026-10-20

### Changed
- Migrated the HTTP client from `httpx` to `httpx2` and HTTP mocking tests from `pytest-httpx` to `httpx2-pytest`, preserving the `UKPNClient` API. HTTPX2 uses the operating system trust store for TLS verification by default.

## [1.4.2] - 2026-10-16

### Fixed
- Prevented registry audits from reporting a change or opening a pull request when only the generated sync date changes; real mapping and title updates still refresh the sync date.
- Removed duplicate dataset IDs from domain-filtered CLI listings and stray debug output from dataset summaries.

### Changed
- Updated pinned GitHub Actions for artifact uploads, Pages artifact uploads, GitHub App tokens, GitHub scripts, and automated pull requests.

## [1.4.1] - 2026-10-16

### Fixed
- Updated the PyPI and TestPyPI publishing action to v1.14.2 to support core metadata version 2.5.
- Formatted Markdown Python examples for compatibility with the Ruff version used by CI.

## [1.4.0] - 2026-10-16

### Fixed
- Updated LTDS Tables 4a, 4b, and 6 to their current `ukpn-`-prefixed portal dataset IDs, preserving existing friendly names and aliases.
- Refreshed the field schema snapshot against the portal catalogue on 2026-10-16, including updated site, postcode-area, infrastructure-project, and poles/towers fields.

## [1.3.0] - 2026-09-10

## [1.2.1] - 2026-06-25

### Changed
- `version-tag` release workflow now automatically promotes the CHANGELOG `[Unreleased]` section to a dated version heading on each release bump, keeping the changelog in sync with the version published to PyPI

## [1.2.0] - 2026-06-25

### Added
- `Record.geometry` property — normalised GeoJSON geometry accessor that resolves from whichever raw field the ODP uses (`geo_shape`, `spatial_coordinates`, `geo_point_2d`, `geo_point`, `geopoint`) and converts `{"lat", "lon"}` dicts to standard GeoJSON `Point`
- `dimensions` parameter on `GISOrchestrator.export_geojson()` — choose `"2d"` (strip Z), `"3d"` (ensure Z), or `"raw"` (default, pass-through) to normalise coordinate dimensionality

### Changed
- Applied `ukpn-` prefix to renamed ODP dataset IDs: `ltds-table-3a-load-data-observed` → `ukpn-ltds-table-3a-load-data-observed` and `dfes-network-headroom-report` → `ukpn-dfes-network-headroom-report`. Updated the dataset registry, field schema snapshot, and the `02-fetching-data` tutorial accordingly

### Fixed
- NaN / Infinity values in record fields are now sanitised to `None` on parse — ODP occasionally returns `float('nan')` which is invalid JSON and breaks all downstream consumers
- GeoJSON `Feature` wrappers in geometry fields (e.g. `geo_shape` on poles datasets) are automatically unwrapped to bare geometry dicts

## [0.1.10]
### Chore
- Tidied up pyroject.toml for clarity on dependencies
## [0.1.9]

### Fixed
- NOTICE file now correctly references CC-BY-4.0 (was Apache 2.0)
- Backfilled CHANGELOG entries for v0.1.1 through v0.1.8

## [0.1.8] - 2025-03-12

### Fixed
- Pinned GitHub Action SHAs for CodeQL compliance in publish workflows
- Automatic dev branch sync after version-tag bumps on main
- Test fixes for curtailment column names, LTDS substation columns, CLI parser, and Record model

### Added
- Production PyPI publish workflow (`publish-pypi.yml`) with trusted publishing
- TestPyPI pre-release publish workflow (`publish-testpypi.yml`)

## [0.1.7] - 2025-03-11

### Changed
- Updated GitHub Actions to use pinned commit SHAs instead of version tags
- Added PyPI production publish workflow

## [0.1.6] - 2025-03-11

### Changed
- Version control workflow improvements

## [0.1.5] - 2025-03-11

### Fixed
- CI pipeline: switched from `uv.lock` to `pyproject.toml` dependency resolution
- Full dependency installation with `--all-extras` in CI
- Integration tests now skip gracefully in CI instead of failing
- Fixed `test_cli` FakeParser signature, LTDS coverage test column names
- Ruff lint and format fixes

## [0.1.2] - 2025-03-10

### Changed
- Improved documentation for Tutorial 01 (Getting Started)

## [0.1.1] - 2025-03-10

### Added
- Automatic version bump and tagging workflow for main branch
- Docs deployment workflow for GitHub Pages
- Local ignore rules for development artifacts

## [0.1.0-beta] - 2024-03-11

### Added
- **LTDS (Long Term Development Statement) module** (`ukpyn.ltds`)
  - `get_table_2a()` - Fetch 2-winding transformer data
  - `get_table_2b()` - Fetch 3-winding transformer data
  - `get_table_3a()` - Fetch substation observed peak demand data
- **Powerflow orchestrators** (`ukpyn.orchestrators.powerflow`)
  - `get_half_hourly_timeseries()` - Fetch transformer powerflow data with automatic pagination
  - Auto-detection of licence area from LTDS topology
  - Support for both grid and primary substations
  - Debug mode for troubleshooting data retrieval
- **Time series utilities** (`ukpyn.utils`)
  - `records_to_timeseries()` - Convert API records to pandas DataFrame
  - `detect_step_changes()` - Identify sudden load profile shifts
  - `identify_gaps()` - Detect missing data periods
  - `fill_gaps()` - Interpolate missing values
  - `flag_outliers()` - IQR-based anomaly detection
  - `quality_control()` - Comprehensive data quality assessment
- **Example notebook** (`examples/forecasting.ipynb`)
  - End-to-end substation load forecasting workflow
  - Data acquisition from UK Power Networks Open Data Portal
  - Quality control and anomaly detection
  - Feature engineering for ML models
  - Multiple forecasting models (Linear Regression, Random Forest, Gradient Boosting)
  - Probabilistic forecasting (P10/P50/P90 quantiles)
  - Operational flexibility market analysis
- **PyPI package configuration**
  - `pyproject.toml` with full metadata
  - Build system configuration
  - Development dependencies specification
- **Documentation**
  - README with installation and usage examples
  - API reference documentation
  - Contributing guidelines
  - Security policy

### Changed
- `UKPNClient` now supports both dataset and record-level operations
- Enhanced error handling with detailed exception messages
- Improved pagination handling for large datasets

### Fixed
- Timezone handling in time series conversion
- Edge cases in gap detection for irregular sampling intervals
- Rate-of-change detection for stuck sensor identification

### Security
- API key management via environment variables
- No secrets committed to repository
- Dependency vulnerability scanning in CI

## [0.0.1] - 2024-03-05

### Added
- Initial project structure
- `UKPNClient` async client for OpenDataSoft API v2.1
- Pydantic models for API responses (Dataset, Record, etc.)
- Custom exception classes
- Configuration management with environment variable support
- Pre-commit hooks (ruff, detect-secrets)
- GitHub Actions CI workflow
- 30 unit tests with 70% coverage

### Security
- API key management via environment variables
- No secrets committed to repository
- Dependency vulnerability scanning in CI
