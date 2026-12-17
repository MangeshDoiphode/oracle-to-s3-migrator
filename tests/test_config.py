import pytest

from migrator import config

ENV = {
    "ORACLE_HOST": "localhost", "ORACLE_PORT": "1521", "ORACLE_SERVICE": "FREEPDB1",
    "ORACLE_USER": "migrator", "ORACLE_APP_PASSWORD": "pw",
    "S3_ENDPOINT": "http://localhost:9000", "S3_ACCESS_KEY": "a", "S3_SECRET_KEY": "b",
}


def raw(**over):
    base = {
        "source": {"host_env": "ORACLE_HOST", "port_env": "ORACLE_PORT", "service_env": "ORACLE_SERVICE",
                   "user_env": "ORACLE_USER", "password_env": "ORACLE_APP_PASSWORD",
                   "schema": "migrator", "table": "orders_wide"},
        "partitioning": {"strategy": "rowid_hash", "num_partitions": 8},
        "target": {"endpoint_env": "S3_ENDPOINT", "access_key_env": "S3_ACCESS_KEY",
                   "secret_key_env": "S3_SECRET_KEY", "bucket": "b", "prefix": "raw/x"},
    }
    for k, v in over.items():
        base.setdefault(k, {}).update(v)
    return base


@pytest.fixture(autouse=True)
def env(monkeypatch):
    for k, v in ENV.items():
        monkeypatch.setenv(k, v)


def test_parses_and_uppercases_identifiers():
    cfg = config.parse(raw())
    assert cfg.source.qualified_table == "MIGRATOR.ORDERS_WIDE"
    assert cfg.source.jdbc_url == "jdbc:oracle:thin:@//localhost:1521/FREEPDB1"
    assert cfg.target.path == "s3a://b/raw/x"


def test_validation_defaults():
    v = config.parse(raw()).validation
    assert v.enabled is True and v.float_tolerance == 1e-9 and v.report_dir == "reports"


def test_validation_can_be_disabled():
    assert config.parse(raw(validation={"enabled": False})).validation.enabled is False


def test_rejects_negative_tolerance():
    with pytest.raises(config.ConfigError):
        config.parse(raw(validation={"float_tolerance": -1}))


def test_secrets_come_from_env_not_yaml(monkeypatch):
    monkeypatch.delenv("ORACLE_APP_PASSWORD")
    with pytest.raises(config.ConfigError, match="ORACLE_APP_PASSWORD"):
        config.parse(raw())


def test_rejects_sql_injection_in_table_name():
    with pytest.raises(config.ConfigError):
        config.parse(raw(source={"table": "orders; DROP TABLE x"}))


def test_rejects_bad_strategy():
    with pytest.raises(config.ConfigError):
        config.parse(raw(partitioning={"strategy": "magic"}))


def test_rejects_zero_partitions():
    with pytest.raises(config.ConfigError):
        config.parse(raw(partitioning={"num_partitions": 0}))


def test_rejects_unknown_format():
    with pytest.raises(config.ConfigError):
        config.parse(raw(target={"format": "delta"}))


def test_parquet_has_no_iceberg_settings():
    assert config.parse(raw()).target.iceberg is None


def test_iceberg_defaults():
    ic = config.parse(raw(target={"format": "iceberg"})).target.iceberg
    assert ic.full_name == "lake.migration.orders_wide"
    assert ic.warehouse == "s3a://b/iceberg"


def test_iceberg_custom_names_and_safety():
    ic = config.parse(raw(target={"format": "iceberg", "iceberg": {
        "catalog": "Lake", "namespace": "Sales", "table": "Orders", "warehouse_prefix": "/wh/"}})).target.iceberg
    assert ic.full_name == "lake.sales.orders" and ic.warehouse == "s3a://b/wh"
    with pytest.raises(config.ConfigError):
        config.parse(raw(target={"format": "iceberg", "iceberg": {"table": "x; drop"}}))


def test_missing_key():
    r = raw()
    del r["target"]
    with pytest.raises(config.ConfigError):
        config.parse(r)


def test_spark_memory_defaults_and_override():
    assert config.parse(raw()).spark.driver_memory == "2g"
    assert config.parse(raw(spark={"driver_memory": "3g"})).spark.driver_memory == "3g"


def test_execution_defaults_follow_partitions():
    ex = config.parse(raw()).execution
    assert ex.state_dir == "state" and ex.max_parallel_slices == 8


def test_append_mode_is_rejected():
    with pytest.raises(config.ConfigError, match="duplicate"):
        config.parse(raw(target={"mode": "append"}))


def test_rejects_zero_parallel_slices():
    with pytest.raises(config.ConfigError):
        config.parse(raw(execution={"max_parallel_slices": 0}))


def test_silo_defaults_to_path_style_without_region():
    t = config.parse(raw()).target
    assert t.path_style_access is True and t.region is None


def test_real_s3_settings():
    t = config.parse(raw(target={"path_style_access": False, "region": "ap-south-1",
                                 "bucket": "mangesh-migration-lake"})).target
    assert t.path_style_access is False and t.region == "ap-south-1"


def test_dotted_bucket_rejected_for_real_s3():
    with pytest.raises(config.ConfigError, match="dashes"):
        config.parse(raw(target={"path_style_access": False, "bucket": "my.bucket"}))


def test_aws_config_file_loads(monkeypatch):
    from pathlib import Path
    for k in ("AWS_S3_ENDPOINT", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"):
        monkeypatch.setenv(k, "https://s3.ap-south-1.amazonaws.com" if k == "AWS_S3_ENDPOINT" else "x")
    cfg = config.load(Path(__file__).resolve().parents[1] / "configs" / "orders_aws.yaml")
    assert cfg.source.qualified_table == "MIGRATOR.ORDERS_AWS"
    assert cfg.target.iceberg.full_name == "lake.migration.orders_aws"
    assert cfg.target.region == "ap-south-1" and not cfg.target.path_style_access
