# Verification

GitHub verification and release qualification use manual dispatch. The
release path includes the official loopback conformance scenarios and fresh
install checks on both archives. A PyPI upload requires an explicit opt-in
and a matching protected version tag from main.

The current backend remains uv-build for Python 3.11 source installs; the
released evok-build requires Python 3.12 or later. GitLab mirrors source
without automatic hosted CI.
