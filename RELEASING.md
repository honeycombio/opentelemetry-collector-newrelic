# Releasing

- Update the `CHANGELOG.md` in each component directory being released with the changes since
  the last release.
- Commit the changes, push, and open a release preparation pull request for review.
- Once the pull request is merged, fetch the updated `main` branch.
- Tag the merged commit for each component, for example
  `git tag -a newrelicreceiver/v0.1.0 -m "newrelicreceiver/v0.1.0"`.
  - Prefix the tag with the component directory. Each component is a
    [module in its own subdirectory](https://go.dev/ref/mod#vcs-version), so users can install
    `github.com/honeycombio/opentelemetry-collector-newrelic/newrelicreceiver` only from a tag
    with that prefix.
- Push the tag, for example `git push origin newrelicreceiver/v0.1.0`.
- Create a GitHub release from the tag, use "generate release notes" for the full changelog and
  any new contributors, and copy in the changelog entries for the new version.
