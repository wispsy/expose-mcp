# Packaging and releases

Run `uv build` and `python scripts/qualify_release.py dist` to build and inspect
the source archive and wheel. Install each artifact in a clean environment and
run the tests with the reference Python SDK 2.3 available as a test dependency.

Evok can build the same package with `ev build --backend native`. The declared
PEP 517 backend remains `uv_build` so users on Python 3.11 can install the source
distribution. The release builds the wheel from its source archive. Peaches
checks the source and runs the installed-wheel suite in CI.

## Trusted Publishing

The pending publisher tuple for the first PyPI release uses package
`expose-mcp`, owner `wispsy`, repository `expose-mcp`, workflow
`release.yaml`, and environment `pypi`. The [PyPI account publishing settings](https://pypi.org/manage/account/publishing/)
show pending registrations before the first upload.

Dispatch the Release workflow on main to qualify the candidate without
publication. Publish the GitHub release with a tag matching the project
version, such as `v0.1.0`, only at the qualified main commit. The publish job
uses GitHub OIDC and the exact artifact hashes from the qualification job.
After publishing, verify both digests against PyPI and install the exact index
version in a clean environment before releasing `hidden-moves-mcp`.

The core runtime has no distribution dependencies. The interoperability test
SDK and build frontends are development and release dependencies.

## Official server scenarios

Install Node.js and the Python `uvicorn` package in the qualification environment.
Run `python scripts/qualify_http.py /path/to/receipts` against the installed wheel.
The script binds an ephemeral IPv4 loopback listener and invokes the official MCP
conformance CLI at a pinned version using synthetic data. It covers selected
scenarios for both revisions. The full requirements suite includes features
outside this package's qualified profile.

The published 0.1.0 release used 15 selected scenarios. The post-release
harness also covers all 25 checks in the official 2026-07-28
`server-stateless` scenario, with separate SSE fixtures for missing capabilities,
client input and per-request log delivery.
