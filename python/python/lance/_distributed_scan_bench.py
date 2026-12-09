# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The Lance Authors

"""Private operations for measuring placement of projected, filtered scans.

The ``distributed-scan-bench`` feature enables the native implementation.
Scopes contain fragment IDs and optional physical row slices.
Workers open the pinned dataset and pass each opaque plan to ``read_prepared``.
"""

from . import lance as _extension

if _native := getattr(_extension, "_distributed_scan_bench", None):

    def prepare(scanner, scopes):
        """Return the task plans, index searches, residual count and selection bytes."""
        return _native.prepare(scanner._scanner, scopes)

    def read_prepared(dataset, plan, columns, batch_size, callback):
        """Execute a prepared read, delivering scan statistics to the callback."""
        return _native.read_prepared(dataset._ds, plan, columns, batch_size, callback)
