import csv
import logging
from unittest.mock import patch

import pandas as pd
import pytest

from cherami.pipelines.flu_subtyping import FluSubPipeline


@pytest.fixture
def mock_config(mocker):
    return mocker.Mock(name="flu-subtyping")


@pytest.fixture
def flu_pipeline(mock_config, global_config):
    return FluSubPipeline(mock_config, global_config)


def test_get_species_proportion():
    class_calls = pd.DataFrame(
        [
            {
                "human_readable": "unclassified",
                "count_descendants": 100,
                "percentage": 10,
            },
            {
                "human_readable": "root",
                "count_descendants": 50,
                "percentage": 5,
            },
            {
                "human_readable": "Alphainfluenzavirus",
                "count_descendants": 25,
                "percentage": 2.5,
            },
        ]
    )

    result = FluSubPipeline.get_species_proportion(
        class_calls, ["Alphainfluenzavirus"]
    )

    assert result == {
        "Total_reads": 150,
        "Kraken_Alphainfluenzavirus_reads": 25,
        "Percentage_Alphainfluenzavirus_reads": 2.5,
    }


def test_get_species_proportion_missing_columns():
    with pytest.raises(ValueError, match="human_readable"):
        FluSubPipeline.get_species_proportion(
            pd.DataFrame([{"count_descendants": 10}]),
            ["Alphainfluenzavirus"],
        )


@patch("cherami.pipelines.flu_subtyping.OnyxClient")
@patch(
    "cherami.pipelines.pipeline.PathCharPipeline.should_run",
    return_value=True,
)
def test_should_run_high_kraken_flu(
    mock_should_run,
    mock_onyx_client,
    flu_pipeline,
    test_context,
    caplog,
):
    caplog.set_level(logging.DEBUG)
    mock_client = mock_onyx_client.return_value.__enter__.return_value
    mock_client.get.return_value = {
        "classifier_calls": [
            {
                "human_readable": "Alphainfluenzavirus",
                "count_descendants": 4,
            }
        ]
    }

    assert flu_pipeline.should_run(test_context)
    assert "Decision: run" in caplog.text


@patch("cherami.pipelines.flu_subtyping.OnyxClient")
@patch(
    "cherami.pipelines.pipeline.PathCharPipeline.should_run",
    return_value=True,
)
def test_should_run_no_kraken_flu(
    mock_should_run,
    mock_onyx_client,
    flu_pipeline,
    test_context,
    caplog,
):
    caplog.set_level(logging.DEBUG)
    mock_client = mock_onyx_client.return_value.__enter__.return_value
    mock_client.get.return_value = {
        "classifier_calls": [
            {
                "human_readable": "Betainfluenzavirus",
                "count_descendants": 4,
            }
        ]
    }

    with patch(
        "onyx_analysis_helper.onyx_analysis_helper_functions."
        "get_analysis_records",
        return_value=({}, 0),
    ):
        assert not flu_pipeline.should_run(test_context)

    assert "Decision: not run" in caplog.text


@pytest.mark.parametrize(
    ("confidence", "expected"),
    [
        ("high", True),
        ("low", False),
    ],
)
def test_should_run_viral_aligners(
    confidence,
    expected,
    flu_pipeline,
    test_context,
):
    test_context.onyx_versions_hash = (
        "e0c8c12a02fa86494059858c41af311d94c086a286bf4c62d53c21261e90f614"
    )
    test_context.orange_box_version = "1.2.3"

    analysis_tables = {
        "AID-FLU": {
            "name": "claspar-viralaligner-virus",
            "methods": {
                "onyx_versions_hash": test_context.onyx_versions_hash,
                "versions": [
                    {
                        "name": "orange_box_version",
                        "version": "1.2.3",
                    }
                ],
            },
            "result_metrics": {
                "0": {
                    "profile_taxon_id": 11320,
                    "confidence": confidence,
                }
            },
        }
    }

    with (
        patch(
            "cherami.pipelines.pipeline.PathCharPipeline.should_run",
            return_value=True,
        ),
        patch(
            "cherami.pipelines.flu_subtyping.OnyxClient",
        ) as mock_onyx_client,
        patch(
            "onyx_analysis_helper.onyx_analysis_helper_functions."
            "get_analysis_records",
            return_value=(analysis_tables, 0),
        ),
    ):
        mock_client = mock_onyx_client.return_value.__enter__.return_value
        mock_client.get.return_value = {"classifier_calls": []}
        assert flu_pipeline.should_run(test_context) is expected


@patch("cherami.pipelines.flu_subtyping.OnyxClient")
def test_generate_samplesheet(
    mock_onyx_client,
    flu_pipeline,
    test_context,
    tmp_path,
):
    mock_client = mock_onyx_client.return_value.__enter__.return_value
    mock_client.get.return_value = {
        "human_filtered_reads_1": "/reads/sample_R1.fastq.gz",
        "human_filtered_reads_2": "/reads/sample_R2.fastq.gz",
        "taxon_reports": "/reports/",
        "site": "test",
        "sequence_purpose": "surveillance",
        "input_type": "FASTQ",
        "sample_source": "respiratory",
        "classifier_calls": [
            {
                "human_readable": "unclassified",
                "count_descendants": 100,
                "percentage": 10,
            },
            {
                "human_readable": "root",
                "count_descendants": 50,
                "percentage": 5,
            },
            {
                "human_readable": "Alphainfluenzavirus",
                "count_descendants": 25,
                "percentage": 2.5,
            },
        ],
    }
    destination = tmp_path / "flu_samplesheet.csv"

    flu_pipeline.generate_samplesheet(
        ["CLIMB123"],
        "JOB123",
        destination,
        test_context,
    )

    with destination.open() as sample_sheet:
        rows = list(csv.DictReader(sample_sheet))

    assert len(rows) == 1
    assert rows[0]["climb_id"] == "CLIMB123"
    assert rows[0]["fastq_1"] == "/reads/sample_R1.fastq.gz"
    assert rows[0]["Total_reads"] == "150"
    assert rows[0]["Kraken_Alphainfluenzavirus_reads"] == "25"
    assert (
        rows[0]["kraken_assignments"]
        == "/reports/CLIMB123_PlusPF.kraken_assignments.tsv"
    )


@patch("cherami.pipelines.flu_subtyping.OnyxClient")
def test_generate_samplesheet_no_record(
    mock_onyx_client,
    flu_pipeline,
    test_context,
    tmp_path,
):
    mock_client = mock_onyx_client.return_value.__enter__.return_value
    mock_client.get.return_value = None

    with pytest.raises(ValueError, match="CLIMB123"):
        flu_pipeline.generate_samplesheet(
            ["CLIMB123"],
            "JOB123",
            tmp_path / "flu_samplesheet.csv",
            test_context,
        )


@patch("cherami.pipelines.flu_subtyping.OnyxClient")
def test_generate_samplesheet_missing_field(
    mock_onyx_client,
    flu_pipeline,
    test_context,
    tmp_path,
):
    mock_client = mock_onyx_client.return_value.__enter__.return_value
    mock_client.get.return_value = {"human_filtered_reads_1": "/reads/1.fastq"}

    with pytest.raises(ValueError, match="Missing expected field"):
        flu_pipeline.generate_samplesheet(
            ["CLIMB123"],
            "JOB123",
            tmp_path / "flu_samplesheet.csv",
            test_context,
        )
