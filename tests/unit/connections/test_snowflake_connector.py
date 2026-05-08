"""Unit tests for SnowflakeConnector helpers and parse_snowflake_account."""

import pytest

from databricks.labs.lakebridge.connections.database_manager import SnowflakeConnector
from databricks.labs.lakebridge.connections.snowflake_utils import (
    parse_snowflake_account,
    validate_snowflake_account,
)


# ---- friendly connect-error mapping -------------------------------------------------


def _raise_friendly(error: Exception):
    """Mirror the real call site: invoke the helper from inside an except block.

    The helper ends with a bare `raise`, which is only valid when an exception
    is active. Production code calls it from `except Exception as e:` — we do
    the same here so unmapped errors propagate naturally.
    """
    try:
        try:
            raise error
        except Exception as e:  # noqa: BLE001 — mimic the production call site
            SnowflakeConnector._raise_friendly_connect_error(e)
    except ConnectionError as ce:
        return ce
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
    ce = _raise_friendly(err)
    assert ce is not None
    msg = str(ce)
    assert "network policy" in msg.lower()
    assert "Bypass requirement for network policy" in msg
    assert "#part-3--bypass-the-network-policy-temporary" in msg


@pytest.mark.parametrize(
    "snippet",
    [
        "Invalid OAuth access token",
        "Incorrect username or password was specified",
    ],
)
def test_credential_errors_get_pat_regenerate_guidance(snippet):
    err = Exception(snippet)
    ce = _raise_friendly(err)
    assert ce is not None
    msg = str(ce)
    assert "credentials" in msg.lower()
    assert "#part-2--create-a-personal-access-token" in msg


def test_unknown_error_is_re_raised_unchanged():
    """Unmapped errors should propagate as-is (not wrapped in our ConnectionError)."""
    with pytest.raises(RuntimeError, match="some other failure"):
        try:
            raise RuntimeError("some other failure")
        except Exception as e:  # noqa: BLE001
            SnowflakeConnector._raise_friendly_connect_error(e)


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
    "ident, ok",
    [
        ("MYORG-MYACCOUNT", True),
        ("abc_123", True),
        ("", False),
        ("has space", False),
        ("has.dot", False),
    ],
)
def test_validate_snowflake_account(ident, ok):
    assert validate_snowflake_account(ident) is ok
