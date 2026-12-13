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
        }
        | {"APP_PREFIX": "apps/tenant"},
    )
    assert b2 is not None and "hidden" not in repr(b2)
    assert b2.prefix == "apps/tenant"
    with pytest.raises(Invalid):
        S3("test", "region", "http://example.org", "a", "b")


@pytest.mark.parametrize("prefix", ["/a", "a/", "a//b", "a/..", "./a", "a%2fb", "a\\b"])
def test_invalid_s3_prefix(prefix):
    with pytest.raises(Invalid, match="Invalid S3 prefix"):
        S3("test", "region", "https://s3.example.org", "a", "b", prefix=prefix)


@pytest.mark.parametrize("value", ["", "a//b", "a/..", "/a", "./a", "a\\b", "a\0", "é" * 513])
def test_logical_names(value):
    with pytest.raises(Invalid):
        logical(value)
    with pytest.raises(Invalid):
        namespace_name(value)
