from doctest import ELLIPSIS
from doctest import NORMALIZE_WHITESPACE
import os
import re

import pandas as pd
import pytest
import sybil
import sybil.evaluators.doctest
import sybil.parsers.rest

import audb
from audb.core.config import global_config_file
from audb.core.config import load_configuration_file


class OutputChecker(sybil.evaluators.doctest.OutputChecker):
    r"""Doctest output checker independent of the pandas version.

    ``pandas>=3.1`` shows all timedelta values of a column
    with the same number of decimal places,
    e.g. ``0 days 00:00:01.898250000``,
    whereas older versions drop trailing zeros,
    e.g. ``0 days 00:00:01.898250``.
    To support both,
    trailing zeros of the seconds are removed
    before comparing expected and actual output.

    """

    _timedelta_re = re.compile(r"(\d{2}:\d{2}:\d{2})(?:\.(?=\d)(\d*?)0*)?(?!\d)")

    def _normalize(self, text: str) -> str:
        return self._timedelta_re.sub(
            lambda m: m.group(1) + (f".{m.group(2)}" if m.group(2) else ""),
            text,
        )

    def check_output(self, want: str, got: str, optionflags: int) -> bool:
        return super().check_output(
            self._normalize(want),
            self._normalize(got),
            optionflags,
        )


class DocTestParser(sybil.parsers.rest.DocTestParser):
    r"""Doctest parser using :class:`OutputChecker`."""

    def __init__(self, optionflags: int = 0):
        super().__init__(optionflags)
        self.string_parser.evaluator.runner._checker = OutputChecker()


def imports(namespace):
    """Provide Python modules to namespace."""
    namespace["audb"] = audb


@pytest.fixture(scope="module", autouse=True)
def pandas_display():
    r"""Show dataframes independent of the pandas version.

    Without a terminal,
    the number of displayed columns
    depends on the pandas version.

    """
    with pd.option_context("display.max_columns", 5, "display.width", 100):
        yield


@pytest.fixture(scope="module", autouse=True)
def cache(tmpdir_factory):
    r"""Provide a reusable cache for docstring tests.

    As we rely on emodb from the public repo,
    it makes sense to cache it
    across all docstring tests.

    We use a environment variables,
    and set ``audb.config.CACHE_ROOT``
    and ``audb.config.SHARED_CACHE_ROOT``
    to its default values.

    """
    cache = tmpdir_factory.mktemp("cache")
    # Store original values
    env_cache = os.environ.get("AUDB_CACHE_ROOT", None)
    env_shared_cache = os.environ.get("AUDB_SHARED_CACHE_ROOT", None)
    config_cache = audb.config.CACHE_ROOT
    config_shared_cache = audb.config.SHARED_CACHE_ROOT
    # Assign values for test
    os.environ["AUDB_CACHE_ROOT"] = str(cache)
    os.environ["AUDB_SHARED_CACHE_ROOT"] = str(cache)
    default_config = load_configuration_file(global_config_file)
    audb.config.CACHE_ROOT = default_config["cache_root"]
    audb.config.SHARED_CACHE_ROOT = default_config["shared_cache_root"]

    yield

    # Reassign original values
    if env_cache is None:
        del os.environ["AUDB_CACHE_ROOT"]
    else:  # pragma: nocover
        os.environ["AUDB_CACHE_ROOT"] = env_cache
    if env_shared_cache is None:
        del os.environ["AUDB_SHARED_CACHE_ROOT"]
    else:  # pragma: nocover
        os.environ["AUDB_SHARED_CACHE_ROOT"] = env_shared_cache
    audb.config.CACHE_ROOT = config_cache
    audb.config.SHARED_CACHE_ROOT = config_shared_cache


@pytest.fixture(autouse=True)
def public_repository():
    r"""Provide access to the public repository."""
    audb.config.REPOSITORIES = [
        audb.Repository(
            name="audb-public",
            host="s3.dualstack.eu-north-1.amazonaws.com",
            backend="s3",
        ),
    ]

    yield

    # Remove public repo
    audb.config.REPOSITORIES.pop()


# Collect doctests
pytest_collect_file = sybil.Sybil(
    parsers=[DocTestParser(optionflags=ELLIPSIS + NORMALIZE_WHITESPACE)],
    patterns=["*.py"],
    fixtures=[
        "cache",
        "pandas_display",
        "public_repository",
    ],
    setup=imports,
).pytest()
