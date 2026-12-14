# Verification

GitHub verification and release qualification use manual dispatch. The
release path includes the official loopback conformance scenarios and fresh
install checks on both archives. A PyPI upload requires an explicit opt-in
and a matching protected version tag from main.

evok-build 0.2.0 supports Python 3.11 source installs. GitLab mirrors source
without automatic hosted CI.

Build with CPython 3.11 or newer: install the hash-pinned toolchain with
`python -m pip install --only-binary=:all: --require-hashes -r .ci/build.txt`,
then run `ev build --backend declared --dist dist .`. Dependency-free wheel
and source installations are checked independently before the SDK conformance
client is installed. Peaches checks run on Python 3.14.
