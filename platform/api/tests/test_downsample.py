from api.downsample import choose_bucket_seconds


def test_short_range_uses_finest_interval():
    assert choose_bucket_seconds(range_seconds=50, max_points=500) == 1


def test_picks_smallest_interval_that_fits_max_points():
    # 120초 구간을 2개 버킷 이하로: 60초 간격이어야 함 (30초는 4개 버킷이라 넘침)
    assert choose_bucket_seconds(range_seconds=120, max_points=2) == 60


def test_very_long_range_caps_at_largest_nice_interval():
    ten_years_seconds = 10 * 365 * 86400
    assert choose_bucket_seconds(range_seconds=ten_years_seconds, max_points=500) == 7 * 86400


def test_zero_or_negative_range_does_not_crash():
    assert choose_bucket_seconds(range_seconds=0, max_points=500) == 1
