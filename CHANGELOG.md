# CHANGELOG

## Emoji Cheatsheet
- :pencil2: doc updates
- :bug: when fixing a bug
- :rocket: when making general improvements
- :white_check_mark: when adding tests
- :arrow_up: when upgrading dependencies
- :tada: when adding new features

## Version History

### Pending Release

### v4.17.0 - 2026-12-25

- :rocket: Make requests through the `@tak-ps/etl` `fetch`, which checks every redirect and applies a request timeout
- :arrow_up: Update `@tak-ps/node-safeurl` to v1.11.0 - guards the connect address against DNS rebinding and drops credential headers on a cross-origin redirect
- :rocket: Pass the tag name to the release workflow through the environment & add a `.dockerignore`

### v4.16.1 - 2026-12-10

- :bug: Fix pagination against the COTrip API, which now returns the `next-offset` cursor wrapped as a Python bytes literal (`b'...'`) and responds with a 500 when it is passed back verbatim
- :rocket: Request pages of 1000 features & surface non-2xx COTrip responses as errors instead of a JSON parse failure
- :bug: Fix the Dockerfile `RUN` step, which was missing the `&&` between `npm install` and `npm run build` and failed every container build

### v4.16.0

- :arrow_up: Update Core Dependencies

### v4.15.0 - 2026-11-17

- :rocket: Explicitly submit LineString & Polygon signs as `u-d-f` shapes - an untyped shape is otherwise delivered by CloudTAK as an `a-f-G` marker with a companion polyline
- :arrow_up: Migrate to TS7 for blazing build times
- :arrow_up: Migrate off ESLint onto OXLint for blazing lint times
- :bug: Fix numerous small bugs in the codebase surfaced by OXLint

### v4.14.0

- :arrow_up: Update `@tak-ps/etl` to 11.x - Output schemas are published as named schemas, as required by CloudTAK v14

### v4.13.0

- :arrow_up: Update Core Dependencies

### v4.12.0

- :arrow_up: Update Core Dependencies

### v4.11.0

- :rocket: Add Capabilities document
- :arrow_up: Update GH Actions

### v4.10.0

- :arrow_up: Update Core Dependencies

### v4.9.0

- :arrow_up: Update Core Dependencies

### v4.8.0

- :arrow_up: Update Core Dependencies

### v4.7.0

- :arrow_up: Update Core Dependencies

### v4.6.0

- :arrow_up: Update Core Dependencies

### v4.5.0

- :arrow_up: Update Core Dependencies

### v4.4.0

- :arrow_up: Update Core Dependencies

### v4.3.0

- :arrow_up: Update Core Deps

### v4.2.0

- :arrow_up: Update Core Deps

### v4.1.1

- :rocket: Use new init fn

### v4.1.0

- :arrow_up: Update Core Deps

### v4.0.0

- :tada: Update to `CloudTAK@v6`

### v3.3.1

- :bug: Fix Lints

### v3.3.0

- :rocket: Add Capabilities API

### v3.2.0

- :rocket: Update to typescript and latest ETL

### v3.1.0

- :rocket: Update to latest ETL strategy

### v3.0.0

- :rocket: Update to latest token strategy

### v2.0.0

- :rocket: Tag Sync

### v1.0.0

- :tada: Initial Commit
