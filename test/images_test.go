//go:build duckdb_arrow

package duckflight_test

// Every container image the tests start themselves, pinned by digest so that a
// test cannot start failing because a tag moved (testcontainers' own reaper,
// Ryuk, is fixed by the go.mod version). The tag stays in the reference for
// readers; Docker pulls by the digest. Dependabot does not see these, so they
// move only by hand: resolve the new tag with
// `docker buildx imagetools inspect <image>:<tag>` and take the index digest.
const (
	// Lakekeeper at the version workspace-gitops runs
	// (charts/lakekeeper/values.yaml, catalog.image.tag).
	lakekeeperImage = "quay.io/lakekeeper/catalog:v0.12.4@sha256:9cd046f1f209937787e5932367759646922b8007cbf505a08f453f87a9b39c80"
	postgresImage   = "docker.io/library/postgres:17@sha256:2c8b5bd9fc09bfde001dd6a6f7cd19294a20be098d555b64c945a1de8a233a49"
	siloImage       = "docker.io/pgsty/silo:RELEASE.2026-09-03T13-18-01Z@sha256:b616a0cf8cb281e7e6bb3c9b1fb53875b4016a2878223925541c18f82d6c5ca3"
	pythonImage     = "docker.io/library/python:3.12-slim@sha256:5b5fe805d367f8f5a359ded6ab2652b7f9a206453ee6ee789c0045ba6ec15016"
	temurinImage    = "docker.io/library/eclipse-temurin:21-jdk@sha256:a23dfdaf46f0fed2a5332565fe504fc02cfe0149ca68f6a58722ab96020cf68d"
)
