import pytest

from mcp_storage import S3, Invalid
from mcp_storage.model import logical, namespace_name


def test_local_default_or_explicit_provider():
    assert S3.from_env(env={}) is None
    with pytest.raises(Invalid):
        S3.from_env(env={"MCP_STORAGE_B2_BUCKET_NAME": "test"})
    b2 = S3.from_env(
        "APP_",
        env={
            "APP_" + k: v
            for k, v in zip(
                ("BUCKET_NAME", "REGION", "ENDPOINT", "KEY_ID", "APPLICATION_KEY"),
                ("test", "region", "https://s3.example.org", "hidden-id", "hidden-value"),
                strict=True,
            )
        },
    )
    assert b2 is not None and "hidden" not in repr(b2)
    with pytest.raises(Invalid):
        S3("test", "region", "http://example.org", "a", "b")


@pytest.mark.parametrize("value", ["", "a//b", "a/..", "/a", "./a", "a\\b", "a\0", "é" * 513])
def test_logical_names(value):
    with pytest.raises(Invalid):
        logical(value)
    with pytest.raises(Invalid):
        namespace_name(value)
