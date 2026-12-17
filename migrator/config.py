"""Load and validate a per-table YAML config.

Secrets are never stored in the YAML. Keys ending in `_env` name an environment
variable that holds the real value.
"""
from __future__ import annotations

import os
import re
from dataclasses import dataclass
from pathlib import Path

import yaml

_IDENT = re.compile(r"^[A-Za-z][A-Za-z0-9_$#]*$")  # safe Oracle identifier
STRATEGIES = {"rowid_hash", "none"}


class ConfigError(ValueError):
    pass


@dataclass(frozen=True)
class Source:
    host: str
    port: int
    service: str
    user: str
    password: str
    schema: str
    table: str

    @property
    def jdbc_url(self) -> str:
        return f"jdbc:oracle:thin:@//{self.host}:{self.port}/{self.service}"

    @property
    def qualified_table(self) -> str:
        return f"{self.schema}.{self.table}"


@dataclass(frozen=True)
class Partitioning:
    strategy: str
    num_partitions: int
    fetch_size: int


@dataclass(frozen=True)
class Target:
    endpoint: str
    access_key: str
    secret_key: str
    bucket: str
    prefix: str
    format: str
    compression: str
    mode: str
    iceberg: "Iceberg | None" = None
    path_style_access: bool = True   # True for Silo/MinIO, False for real AWS S3
    region: str | None = None        # e.g. ap-south-1 for real AWS S3

    @property
    def path(self) -> str:
        """Where the slices land: the final output for parquet, the staging area for iceberg."""
        return f"s3a://{self.bucket}/{self.prefix.strip('/')}"


@dataclass(frozen=True)
class Iceberg:
    catalog: str          # Spark catalog name, e.g. lake
    warehouse: str        # s3a://bucket/iceberg
    namespace: str        # e.g. migration
    table: str            # e.g. orders_wide

    @property
    def full_name(self) -> str:
        return f"{self.catalog}.{self.namespace}.{self.table}"


@dataclass(frozen=True)
class Validation:
    enabled: bool
    float_tolerance: float
    report_dir: str


@dataclass(frozen=True)
class Execution:
    state_dir: str
    max_parallel_slices: int


@dataclass(frozen=True)
class SparkSettings:
    master: str
    driver_memory: str
    executor_memory: str


@dataclass(frozen=True)
class Config:
    source: Source
    partitioning: Partitioning
    target: Target
    validation: Validation
    execution: Execution
    spark: SparkSettings


def _env(name: str) -> str:
    value = os.environ.get(name)
    if value is None or value == "":
        raise ConfigError(f"Environment variable {name} is not set")
    return value


def _ident(value: str, what: str) -> str:
    if not isinstance(value, str) or not _IDENT.match(value):
        raise ConfigError(f"{what} {value!r} is not a valid Oracle identifier")
    return value.upper()


def _lower_ident(value: str, what: str) -> str:
    return _ident(value, what).lower()


def parse(raw: dict) -> Config:
    try:
        s, p, t = raw["source"], raw["partitioning"], raw["target"]
        sp = raw.get("spark", {}) or {}
        v = raw.get("validation", {}) or {}
        ex = raw.get("execution", {}) or {}
        source = Source(
            host=_env(s["host_env"]),
            port=int(_env(s["port_env"])),
            service=_env(s["service_env"]),
            user=_env(s["user_env"]),
            password=_env(s["password_env"]),
            schema=_ident(s["schema"], "schema"),
            table=_ident(s["table"], "table"),
        )
        part = Partitioning(
            strategy=p["strategy"],
            num_partitions=int(p["num_partitions"]),
            fetch_size=int(p.get("fetch_size", 10000)),
        )
        ice = None
        if t.get("format", "parquet") == "iceberg":
            ic = t.get("iceberg", {}) or {}
            ice = Iceberg(
                catalog=_lower_ident(ic.get("catalog", "lake"), "iceberg catalog"),
                warehouse=f"s3a://{t['bucket']}/{str(ic.get('warehouse_prefix', 'iceberg')).strip('/')}",
                namespace=_lower_ident(ic.get("namespace", "migration"), "iceberg namespace"),
                table=_lower_ident(ic.get("table", s["table"]), "iceberg table"),
            )
        target = Target(
            endpoint=_env(t["endpoint_env"]),
            access_key=_env(t["access_key_env"]),
            secret_key=_env(t["secret_key_env"]),
            bucket=t["bucket"],
            prefix=t["prefix"],
            format=t.get("format", "parquet"),
            compression=t.get("compression", "snappy"),
            mode=t.get("mode", "overwrite"),
            iceberg=ice,
            path_style_access=bool(t.get("path_style_access", True)),
            region=(str(t["region"]) if t.get("region") else None),
        )
        validation = Validation(
            enabled=bool(v.get("enabled", True)),
            float_tolerance=float(v.get("float_tolerance", 1e-9)),
            report_dir=str(v.get("report_dir", "reports")),
        )
        execution = Execution(
            state_dir=str(ex.get("state_dir", "state")),
            max_parallel_slices=int(ex.get("max_parallel_slices", part.num_partitions)),
        )
    except KeyError as exc:
        raise ConfigError(f"Missing config key: {exc}") from exc

    if part.strategy not in STRATEGIES:
        raise ConfigError(f"strategy must be one of {sorted(STRATEGIES)}, got {part.strategy!r}")
    if part.num_partitions < 1:
        raise ConfigError("num_partitions must be at least 1")
    if "." in target.bucket and not target.path_style_access:
        raise ConfigError("bucket names with dots break HTTPS on real S3; use dashes instead")
    if target.format not in {"parquet", "iceberg"}:
        raise ConfigError("format must be parquet or iceberg")
    if target.mode not in {"overwrite", "errorifexists"}:
        raise ConfigError("mode must be overwrite or errorifexists "
                          "(append would duplicate rows when a slice is re-run)")
    if execution.max_parallel_slices < 1:
        raise ConfigError("max_parallel_slices must be at least 1")
    if validation.float_tolerance < 0:
        raise ConfigError("float_tolerance cannot be negative")

    return Config(
        source=source,
        partitioning=part,
        target=target,
        validation=validation,
        execution=execution,
        spark=SparkSettings(
            master=sp.get("master", "local[4]"),
            driver_memory=str(sp.get("driver_memory", "2g")),
            executor_memory=str(sp.get("executor_memory", "2g")),
        ),
    )


def load(path: str | Path) -> Config:
    with open(path, encoding="utf-8") as fh:
        return parse(yaml.safe_load(fh))
