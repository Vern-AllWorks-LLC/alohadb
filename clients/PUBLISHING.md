# Publishing the client SDKs

The Python package `alohadb` (PyPI) and the TypeScript package `@alohadb/client`
(npm) are published by `.github/workflows/publish-sdks.yml` using **trusted
publishing**: the registries trust this repository's GitHub Actions workflow
directly through OpenID Connect, so no API token is created, copied or stored.

## One-time setup

### PyPI (`alohadb`)

1. Create an account at https://pypi.org/account/register/ and turn on
   two-factor authentication (required for publishing).
2. Go to https://pypi.org/manage/account/publishing/ and add a **pending
   publisher** (this reserves the name before the first upload):
   - PyPI project name: `alohadb`
   - Owner: `Vern-AllWorks-LLC`
   - Repository name: `alohadb`
   - Workflow name: `publish-sdks.yml`
   - Environment name: `pypi`
3. In the GitHub repository, Settings -> Environments -> New environment
   `pypi` (optionally add yourself as a required reviewer so every upload
   waits for your approval).

### npm (`@alohadb/client`)

1. Create an account at https://www.npmjs.com/signup and turn on two-factor
   authentication.
2. Create the organization `alohadb` (free for public packages) at
   https://www.npmjs.com/org/create; the scope `@alohadb` belongs to it.
3. npm only lets you configure trusted publishing on a package that exists, so
   the very first version is published by hand from a trusted machine:

   ```
   cd clients/typescript
   npm ci && npm run build
   npm login
   npm publish --access public
   ```

4. On https://www.npmjs.com/package/@alohadb/client/access, under
   **Trusted Publisher**, choose GitHub Actions and enter organization
   `Vern-AllWorks-LLC`, repository `alohadb`, workflow `publish-sdks.yml`,
   environment `npm`. Then set "Publishing access" to require two-factor
   authentication and disallow tokens.
5. In the GitHub repository, create the environment `npm` (as for `pypi`).

## Releasing a version

1. Bump the version: `clients/python/src/alohadb/_version.py` and/or
   `clients/typescript/package.json`; commit and merge to `main`.
2. Tag and push:

   ```
   git tag sdk-python-v0.1.0 && git push origin sdk-python-v0.1.0
   git tag sdk-ts-v0.1.0     && git push origin sdk-ts-v0.1.0
   ```

   The workflow checks that the tag matches the package version, runs the
   unit tests, builds, and publishes (npm packages carry a provenance
   statement linking them to the workflow run).

SDK tags (`sdk-*`) are separate from server release tags (`v*`), so SDKs can be
released on their own schedule. To build and test without uploading, run the
workflow manually (Actions -> Publish SDKs -> Run workflow).
