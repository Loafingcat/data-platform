"""자동 다운샘플링: 요청 구간에 맞는 버킷 크기를 서버가 고른다.

클라이언트는 "몇 초 단위로 묶어줘"를 몰라도 된다 — start/end 구간과 원하는
최대 포인트 수(max_points)만 주면, 서버가 사람이 보기 좋은("nice") 간격 중
버킷 개수가 max_points를 넘지 않는 가장 촘촘한 간격을 고른다.
이게 "큰 기간 조회 시 자동 다운샘플링으로 응답 크기를 제어"의 구현이다.
"""

# 1초(원본 샘플링 주기) ~ 1주일까지, 사람이 읽기 좋은 간격들.
_NICE_INTERVALS_SECONDS = [
    1, 5, 10, 30,
    60, 300, 600, 900, 1800,
    3600, 6 * 3600, 12 * 3600,
    86400, 7 * 86400,
]


def choose_bucket_seconds(range_seconds: float, max_points: int) -> int:
    """range_seconds 구간을 max_points개 이하의 버킷으로 나누는 가장 작은 간격을 고른다.

    가장 큰 간격(1주일)으로도 부족하면(즉 구간이 수년 단위) 그 간격을 그대로 쓴다 —
    포인트 수가 약간 넘치는 것이 1초 단위로 응답 폭발하는 것보다 안전하다.
    """
    if range_seconds <= 0:
        return _NICE_INTERVALS_SECONDS[0]
    for interval in _NICE_INTERVALS_SECONDS:
        if range_seconds / interval <= max_points:
            return interval
    return _NICE_INTERVALS_SECONDS[-1]
