# Changelog

All notable changes to this project. Versions follow [Semantic Versioning](https://semver.org):
MAJOR for breaking changes, MINOR for new features, PATCH for fixes.

## [1.1.0] - 2026-12-31
### Added
- `scala_audit/`: a Scala Spark data audit for raw trips. It keeps every row, labels the first
  rule each bad row breaks, and fails if raw != passed + rejected. 3 ScalaTest tests.
- CI job that compiles and tests the Scala audit with sbt on every push.
- This changelog and a release procedure (see "Releasing" in the README).

## [1.0.0] - 2026-11-30
### Added
- PySpark pipeline: cleaning, Spark SQL analysis (rain vs. demand, speed vs. cost, tips vs. temperature).
- Apache Beam log pipeline with dead-letter output and an in-pipeline anomaly model.
- Spark MLlib daily-demand forecast, benchmarked against a same-day-last-week baseline.
- GitHub Actions CI for the Python and Beam test suites.
