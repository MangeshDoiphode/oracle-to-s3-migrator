from types import SimpleNamespace

import pytest

pytest.importorskip("pyspark")
from migrator.spark_session import s3a_settings  # noqa: E402


def cfg(endpoint, path_style, region=None):
    return SimpleNamespace(target=SimpleNamespace(endpoint=endpoint, access_key="a", secret_key="s",
                                                  path_style_access=path_style, region=region))


def test_silo_settings():
    s = s3a_settings(cfg("http://localhost:9000", True))
    assert s["spark.hadoop.fs.s3a.path.style.access"] == "true"
    assert s["spark.hadoop.fs.s3a.connection.ssl.enabled"] == "false"
    assert "spark.hadoop.fs.s3a.endpoint.region" not in s


def test_real_s3_settings():
    s = s3a_settings(cfg("https://s3.ap-south-1.amazonaws.com", False, "ap-south-1"))
    assert s["spark.hadoop.fs.s3a.path.style.access"] == "false"
    assert s["spark.hadoop.fs.s3a.connection.ssl.enabled"] == "true"
    assert s["spark.hadoop.fs.s3a.endpoint.region"] == "ap-south-1"
