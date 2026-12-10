from ws_adapter.auth import bearer_from_headers

def test_extracts_bearer():
    assert bearer_from_headers([(b"authorization", b"Bearer tok")]) == "tok"

def test_missing_or_malformed_is_none():
    assert bearer_from_headers([]) is None
    assert bearer_from_headers([(b"authorization", b"Basic x")]) is None
