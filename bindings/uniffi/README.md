# helix-db-embedded

Native embedded runtime for the `helix-db` Python SDK.

> **Upgrade warning:** embedded 0.4.0 writes storage version 9 when a
> database's first substring index is created, which embedded 0.3.4 and older
> cannot reopen. Like 0.3.4, it writes storage version 8 on first open, which
> 0.3.3 and older cannot reopen, and can convert existing RFC 3339 string
> properties to datetime values in the background. Back up data before upgrading; do not
> downgrade after opening with this release. See the [engine release notes](../../docs/database/helix-db/start-here/release-notes.mdx).

Install both packages:

```sh
python -m pip install helix-db helix-db-embedded
```

Applications continue to use the public SDK:

```python
from helixdb import Client, Disk

client = Client.embedded(Disk("./data", "app"))
```

The SDK imports `helixdb_uniffi` internally. Native wheels are published for
macOS universal2, manylinux x86_64/aarch64, and Windows x86_64.

## Publishing a native release

The [Python and JavaScript packages workflow](../../.github/workflows/python-js-packages.yml)
publishes only the four `helix-db-embedded` wheels; it never publishes the
Python SDK. Configure a protected GitHub Actions environment named `pypi` and a
PyPI Trusted Publisher only for `helix-db-embedded`. Set its repository to
`HelixDB/helix-db`, workflow filename to `python-js-packages.yml`, and
environment to `pypi`. No PyPI API token is needed.

Dispatch the workflow from `main`, enable `publish_pypi`, and set
`embedded_version` to the version in this package's `pyproject.toml`. The
workflow builds and tests against the SDK artifact from this source tree, but
publishes only the four embedded platform wheels after Linux, macOS, Windows,
and existing-SDK compatibility tests pass. The compatibility checks use the
currently published `helix-db==0.3.4`; after upload, Linux and macOS install
that SDK and the exact new embedded version from PyPI as binary wheels, then
run the vector-deletion regression suite.
