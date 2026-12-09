import pytest

from u19_pipeline.automatic_job.slurmise_ephys_backfill import accounting, memory_mib


@pytest.mark.parametrize("value, expected", [("1024K", 1), ("1G", 1024), ("1.5M", 1.5)])
def test_memory_conversion(value, expected):
    assert memory_mib(value) == expected


def test_successful_batch_accounting():
    output = "JobIDRaw|State|ExitCode|ElapsedRaw|MaxRSS\n123|COMPLETED|0:0|120|\n123.batch|COMPLETED|0:0|119|2G\n"
    assert accounting("123", output) == (2048, 2)


@pytest.mark.parametrize(
    "output",
    [
        "JobIDRaw|State|ExitCode|ElapsedRaw|MaxRSS\n123|TIMEOUT|0:0|120|\n123.batch|COMPLETED|0:0|119|2G\n",
        "JobIDRaw|State|ExitCode|ElapsedRaw|MaxRSS\n123|COMPLETED|0:0|120|\n123.batch|COMPLETED|0:0|119|\n",
        "JobIDRaw|State|ExitCode|ElapsedRaw|MaxRSS\n123|COMPLETED|0:0|120|\n",
    ],
)
def test_incomplete_or_failed_accounting_is_rejected(output):
    with pytest.raises(ValueError):
        accounting("123", output)
