# ADR 00004 · Use staged toolkit assets and Kafka backend

The deck uses [demo-toolkit](https://github.com/BrynjulvBrynjulvsen/demo-toolkit)
for Reveal, deck lifecycle, generic transport, source status and code inspection.
The compatibility theme preserves the existing palette. Kafka payload validation,
commands, freshness decisions and lesson content stay here. The browser adapter
was adapted from kafka-demo presentation at `2d820dc` under Apache 2.0.

Until publication, keep these portable inputs in version control.

- Pack `packages/browser` from toolkit revision `f4c270e` using `npm pack`.
  Install the resulting archive under `vendor/` as a relative file devDependency.
  The npm lockfile pins its integrity. Follow [toolkit maintenance](../../README.md#toolkit-maintenance)
  to refresh the generated static tree.
- Stage `no.brynjulvsen:kafka-demo-backend:0.1.0-dev.0` from kafka-demo revision
  `2d820dc` with `./gradlew :backend:publishBackendPublicationToStagingRepository`.
  Copy the binary and sources JARs, POM and Gradle module from
  `build/staging-repository/` to `vendor/maven/`, preserving the Maven layout.
  Gradle restricts this repository to that one module.

Use a new version for changed artifacts. When public releases are available,
replace the local npm archive and Maven repository with pinned published
dependencies. Keep the static asset checks and source override.
