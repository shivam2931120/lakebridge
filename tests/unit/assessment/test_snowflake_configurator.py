"""Unit tests for ConfigureSnowflakeAssessment."""

import pytest
import yaml

from databricks.labs.blueprint.tui import MockPrompts

from databricks.labs.lakebridge.assessments.configure_assessment import (
    ConfigureSnowflakeAssessment,
)


def _base_prompts(extra: dict | None = None) -> MockPrompts:
    """Happy-path prompt answers — extra overrides individual fields."""
    answers = {
        # Prompts.choice sorts options alphabetically; "env" is index 0, "local" is index 1.
        r"Enter secret vault type \(local \| env\)": str(sorted(["local", "env"]).index("env")),
        r"Enter Snowflake account URL.*": "myorg-myaccount.snowflakecomputing.com",
        r"Enter username": "TEST_USER",
        r"Enter warehouse name": "COMPUTE_WH",
        r"Enter database name": "SNOWFLAKE",
        r"Enter schema name": "ACCOUNT_USAGE",
        r"Enter role": "ACCOUNTADMIN",
        r"Enter Programmatic Access Token \(PAT\)": "fake-pat-token",
        r"Enter lookback window in days \(1-365\)": "365",
        r"Do you want to test the connection to snowflake\?": "no",
    }
    if extra:
        answers.update(extra)
    return MockPrompts(answers)


def test_configure_snowflake_credentials_writes_expected_yaml(tmp_path):
    cred_file = tmp_path / ".credentials.yml"
    assessment = ConfigureSnowflakeAssessment(
        product_name="lakebridge",
        source_name="snowflake",
        prompts=_base_prompts(),
        credential_file=cred_file,
    )
    assessment.run()

    with open(cred_file, encoding="utf-8") as fh:
        creds = yaml.safe_load(fh)

    assert creds == {
        "secret_vault_type": "env",
        "secret_vault_name": None,
        "snowflake": {
            "connection": {
                "account": "myorg-myaccount.snowflakecomputing.com",
                "user": "TEST_USER",
                "warehouse": "COMPUTE_WH",
                "database": "SNOWFLAKE",
                "schema": "ACCOUNT_USAGE",
                "role": "ACCOUNTADMIN",
                "authenticator": "password",
                "password": "fake-pat-token",
            },
            "profiler": {
                "lookback_days": 365,
                "exclude_system_objects": False,
                "include_performance_metrics": True,
                "include_cost_analysis": True,
            },
        },
    }


def test_lookback_accepts_in_range_value(tmp_path):
    cred_file = tmp_path / ".credentials.yml"
    assessment = ConfigureSnowflakeAssessment(
        product_name="lakebridge",
        source_name="snowflake",
        prompts=_base_prompts({r"Enter lookback window in days \(1-365\)": "30"}),
        credential_file=cred_file,
    )
    assessment.run()

    with open(cred_file, encoding="utf-8") as fh:
        creds = yaml.safe_load(fh)
    assert creds["snowflake"]["profiler"]["lookback_days"] == 30


@pytest.mark.parametrize(
    "raw, expected",
    [
        ("1", 1),
        ("365", 365),
        ("90", 90),
    ],
)
def test_prompt_lookback_days_accepts_boundaries(raw, expected):
    prompts = MockPrompts({r"Enter lookback window in days \(1-365\)": raw})
    assessment = ConfigureSnowflakeAssessment(
        product_name="lakebridge",
        source_name="snowflake",
        prompts=prompts,
        credential_file="/tmp/unused.yml",
    )
    assert assessment._prompt_lookback_days() == expected


def test_prompt_lookback_days_rejects_then_accepts(monkeypatch):
    """Out-of-range and non-int answers should loop until valid input arrives."""
    sequence = iter(["abc", "0", "366", "-1", "100"])
    prompts = MockPrompts({r".*": "ignored"})

    def fake_question(_msg, default=None):
        return next(sequence)

    monkeypatch.setattr(prompts, "question", fake_question)

    assessment = ConfigureSnowflakeAssessment(
        product_name="lakebridge",
        source_name="snowflake",
        prompts=prompts,
        credential_file="/tmp/unused.yml",
    )
    assert assessment._prompt_lookback_days() == 100
