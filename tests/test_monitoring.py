import pytest

from src.monitoring import binomial_tail


@pytest.mark.parametrize("k, n, p, expected", [
    (0, 10, 0.5, 1.0), (10, 10, 0.5, 0.5 ** 10), (1, 3, 0.5, 0.875), (2, 5, 0.1, 0.08146), (1, 5, 0.0, 0.0),
])
def test_binomial_tail(k, n, p, expected):
    assert binomial_tail(k, n, p) == pytest.approx(expected, rel=1e-4)
