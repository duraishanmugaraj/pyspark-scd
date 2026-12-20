import os
import sys

import pytest

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from scd.spark import get_spark  # noqa: E402


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    try:
        import delta  # noqa: F401

        has_delta = True
    except ImportError:
        has_delta = False
    # Delta tables land in ./spark-warehouse, so run from a temp dir.
    cwd = os.getcwd()
    os.chdir(tmp_path_factory.mktemp("work"))
    s = get_spark("scd-tests", delta=has_delta)
    s.has_delta = has_delta
    yield s
    s.stop()
    os.chdir(cwd)
