from api.rate_limit import RateLimiter


def test_rate_limiter_rejects_after_configured_window_limit() -> None:
    limiter = RateLimiter()
    limiter.limit = 2
    limiter.window_seconds = 10

    assert limiter.check("client", now=100.0) == (True, 0)
    assert limiter.check("client", now=101.0) == (True, 0)
    allowed, retry_after = limiter.check("client", now=102.0)
    assert not allowed
    assert retry_after > 0
    assert limiter.check("other-client", now=102.0) == (True, 0)


def test_rate_limiter_expires_old_requests() -> None:
    limiter = RateLimiter()
    limiter.limit = 1
    limiter.window_seconds = 10

    assert limiter.check("client", now=100.0) == (True, 0)
    assert limiter.check("client", now=111.0) == (True, 0)
