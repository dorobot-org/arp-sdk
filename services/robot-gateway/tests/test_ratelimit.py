from robot_gateway.ratelimit import RateLimiter

def test_allows_up_to_burst_then_blocks():
    t = {"now": 0.0}
    rl = RateLimiter(rate_per_s=2.0, burst=2, clock=lambda: t["now"])
    assert rl.allow("k")      # 1
    assert rl.allow("k")      # 2
    assert not rl.allow("k")  # bucket empty

def test_refills_over_time():
    t = {"now": 0.0}
    rl = RateLimiter(rate_per_s=2.0, burst=2, clock=lambda: t["now"])
    assert rl.allow("k"); assert rl.allow("k"); assert not rl.allow("k")
    t["now"] = 0.5            # 0.5s * 2/s = 1 token
    assert rl.allow("k")
    assert not rl.allow("k")

def test_keys_are_independent():
    t = {"now": 0.0}
    rl = RateLimiter(rate_per_s=1.0, burst=1, clock=lambda: t["now"])
    assert rl.allow("a")
    assert rl.allow("b")
    assert not rl.allow("a")
