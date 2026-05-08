"""Unit tests for SnowflakeConnector helpers and parse_snowflake_account."""

import pytest

from databricks.labs.lakebridge.connections.database_manager import SnowflakeConnector
from databricks.labs.lakebridge.connections.snowflake_utils import (
    parse_snowflake_account,
    validate_snowflake_account,
)


# ---- friendly connect-error mapping -------------------------------------------------


def _raise_friendly(error: Exception):
    """Convenience wrapper that returns the wrapped ConnectionError (or re-raises original)."""
    try:
        SnowflakeConnector.raise_friendly_connect_error(error)
    except ConnectionError as connection_error:
        return connection_error
    return None


@pytest.mark.parametrize(
    "snippet",
    [
        "Network policy is required for this account",
        "390422: IP not allowed",
        "IP not allowed by network policy",
    ],
)
def test_network_policy_errors_get_bypass_guidance(snippet):
    err = Exception(snippet)
    wrapped = _raise_friendly(err)
    assert wrapped is not None
    msg = str(wrapped)
    assert "network policy" in msg.lower()
    assert "Bypass requirement for network policy" in msg
    assert "docs.snowflake.com/en/user-guide/programmatic-access-tokens" in msg


@pytest.mark.parametrize(
    "snippet",
    [
        "Invalid OAuth access token",
        "Incorrect username or password was specified",
    ],
)
def test_credential_errors_get_pat_regenerate_guidance(snippet):
    err = Exception(snippet)
    wrapped = _raise_friendly(err)
    assert wrapped is not None
    msg = str(wrapped)
    assert "credentials" in msg.lower()
    assert "docs.snowflake.com/en/user-guide/programmatic-access-tokens" in msg


def test_unknown_error_is_re_raised_unchanged():
    """Unmapped errors should propagate as-is (not wrapped in our ConnectionError)."""
    err = RuntimeError("some other failure")
    with pytest.raises(RuntimeError, match="some other failure"):
        SnowflakeConnector.raise_friendly_connect_error(err)


# ---- account URL parsing ------------------------------------------------------------


@pytest.mark.parametrize(
    "raw, expected",
    [
        ("MYORG-MYACCOUNT", "MYORG-MYACCOUNT"),
        ("MYORG-MYACCOUNT.snowflakecomputing.com", "MYORG-MYACCOUNT"),
        ("https://MYORG-MYACCOUNT.snowflakecomputing.com", "MYORG-MYACCOUNT"),
        ("https://MYORG-MYACCOUNT.snowflakecomputing.com/", "MYORG-MYACCOUNT"),
        ("https://MYORG-MYACCOUNT.snowflakecomputing.com/console/login", "MYORG-MYACCOUNT"),
        ("", ""),
    ],
)
def test_parse_snowflake_account(raw, expected):
    assert parse_snowflake_account(raw) == expected


@pytest.mark.parametrize(
    "ident, expected",
    [
        ("MYORG-MYACCOUNT", True),
        ("abc_123", True),
        ("", False),
        ("has space", False),
        ("has.dot", False),
    ],
)
def test_validate_snowflake_account(ident, expected):
    assert validate_snowflake_account(ident) is expected
