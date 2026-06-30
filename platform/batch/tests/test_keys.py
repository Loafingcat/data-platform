"""batch._s3 파티션 키 생성 단위 테스트."""

from datetime import date

from batch._s3 import bronze_key, gold_key, silver_key


def test_bronze_key_format():
    assert bronze_key(date(2026, 6, 30)) == (
        "bronze/year=2026/month=06/day=30/readings.parquet"
    )


def test_silver_key_format():
    assert silver_key(date(2026, 1, 5)) == (
        "silver/year=2026/month=01/day=05/readings_clean.parquet"
    )


def test_gold_key_constant():
    assert gold_key() == "gold/daily_stats.parquet"


def test_bronze_silver_different_prefix():
    d = date(2026, 6, 30)
    assert bronze_key(d).startswith("bronze/")
    assert silver_key(d).startswith("silver/")


def test_single_digit_month_and_day_zero_padded():
    k = bronze_key(date(2026, 3, 7))
    assert "month=03" in k
    assert "day=07" in k
