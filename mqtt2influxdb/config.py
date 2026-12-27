"""Configuration models for mqtt2influxdb using Pydantic."""

import logging
import os
import re
from pathlib import Path
from typing import Any, Literal

import yaml
from jsonpath_ng import Child, Fields, Root
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator
from urllib3.util import Url, parse_url

from .expr import parse_expression, parse_jsonpath, variable_to_jsonpath

# Regex for environment variable substitution: ${VAR} or ${VAR:default}
ENV_VAR_REGEX = re.compile(r"\$\{([^}:]+)(?::([^}]*))?\}")

# Regex for schedule config entries (basic syntax validation)
CRONTAB_REGEX = re.compile(
    r"(?P<minute>\*|[0-5]?\d|\*/\d+|\d+-\d+|\d+(,\d+)*)\s+"
    r"(?P<hour>\*|[01]?\d|2[0-3]|\*/\d+|\d+-\d+|\d+(,\d+)*)\s+"
    r"(?P<day>\*|0?[1-9]|[12]\d|3[01]|\*/\d+|\d+-\d+|\d+(,\d+)*)\s+"
    r"(?P<month>\*|0?[1-9]|1[012]|\*/\d+|\d+-\d+|\d+(,\d+)*)\s+"
    r"(?P<day_of_week>\*|[0-6](-[0-6])?|\*/\d+|\d+(,\d+)*)"
)

# Regex for one item of a schedule field: *, */5, 1-5, 1-5/2 or 8
CRON_ITEM_REGEX = re.compile(
    r"(?:\*|(?P<start>\d+)-(?P<end>\d+))(?:/(?P<step>\d+))?|(?P<single>\d+)"
)

# Name and allowed range of each schedule field
CRON_FIELDS = (
    ("minute", 0, 59),
    ("hour", 0, 23),
    ("day", 1, 31),
    ("month", 1, 12),
    ("day_of_week", 0, 6),
)

# Valid MQTT topic pattern (no empty segments, valid wildcards)
MQTT_TOPIC_REGEX = re.compile(
    r"^(?:[^/#+]+|\+)(?:/(?:[^/#+]+|\+))*(?:/#)?$|"  # Normal topics with + and trailing #
    r"^#$"  # Just # is valid
)

# Allowed HTTP methods for forwarding
ALLOWED_HTTP_METHODS = frozenset({"get", "post", "put", "patch", "delete", "head"})

# Allowed field types for type conversion
ALLOWED_FIELD_TYPES = frozenset({"float", "int", "str", "bool", "booltoint"})


class ConfigError(Exception):
    """Configuration validation error."""

    pass


def _empty_to_none(value: Any) -> Any:
    """Treat an empty optional value, such as ${VAR:}, as not set."""
    return None if value == "" else value


class MqttConfig(BaseModel):
    """MQTT broker configuration."""

    model_config = ConfigDict(extra="forbid")

    host: str = Field(..., min_length=1)
    port: int = Field(..., ge=0, le=65535)
    username: str | None = Field(default=None, min_length=1)
    password: str | None = Field(default=None, min_length=1)
    cafile: Path | None = None
    certfile: Path | None = None
    keyfile: Path | None = None

    _normalize_empty = field_validator(
        "username", "password", "cafile", "certfile", "keyfile", mode="before"
    )(_empty_to_none)

    @field_validator("cafile", "certfile", "keyfile", mode="after")
    @classmethod
    def validate_file_exists(cls, v: Path | None) -> Path | None:
        if v is not None and not v.exists():
            raise ValueError(f"File not found: {v}")
        return v

    @model_validator(mode="after")
    def validate_tls_config(self) -> "MqttConfig":
        """Validate TLS certificate configuration consistency."""
        # If client cert is provided, key must also be provided (and vice versa)
        if self.certfile and not self.keyfile:
            raise ValueError("certfile requires keyfile to be set")
        if self.keyfile and not self.certfile:
            raise ValueError("keyfile requires certfile to be set")
        if self.certfile and not self.cafile:
            logging.info(
                "certfile/keyfile set without cafile - "
                "server certificate will be verified with the system CA certificates"
            )
        return self


def _parse_influxdb_host(host: str) -> Url:
    """Parse a hostname or a URL. Without a scheme, http:// is used."""
    try:
        url = parse_url(host if "://" in host else f"http://{host}")
    except ValueError as e:
        raise ValueError(f"Invalid InfluxDB host: {host}") from e
    # Older versions of urllib3 accept a space in the host
    if url.scheme not in ("http", "https") or not re.fullmatch(r"\S+", url.host or ""):
        raise ValueError(f"Invalid InfluxDB host: {host}")
    return url


class InfluxDBConfig(BaseModel):
    """InfluxDB v3 configuration."""

    model_config = ConfigDict(extra="forbid")

    host: str = Field(..., min_length=1, description="InfluxDB hostname")
    port: int = Field(default=8181, ge=0, le=65535, description="InfluxDB port")
    token: str = Field(..., min_length=1, description="API token")
    org: str = Field(..., min_length=1, description="Organization name")
    bucket: str = Field(..., min_length=1, description="Default bucket name")
    enable_gzip: bool = Field(default=False, description="Enable gzip compression")

    @field_validator("host", mode="after")
    @classmethod
    def validate_host(cls, v: str) -> str:
        """Validate the host, so that a wrong one is found before the first write."""
        _parse_influxdb_host(v)
        return v

    @property
    def url(self) -> str:
        """Address of the server. A path in the host is ignored, a port in it is used."""
        url = _parse_influxdb_host(self.host)
        return f"{url.scheme}://{url.host}:{url.port or self.port}"


class HttpConfig(BaseModel):
    """HTTP forwarding configuration."""

    model_config = ConfigDict(extra="forbid")

    destination: str = Field(..., min_length=1)
    action: str = Field(..., min_length=1)
    username: str | None = Field(default=None, min_length=1)
    password: str | None = Field(default=None, min_length=1)

    _normalize_empty = field_validator("username", "password", mode="before")(
        _empty_to_none
    )

    @field_validator("action", mode="after")
    @classmethod
    def validate_http_method(cls, v: str) -> str:
        """Validate HTTP method against allowed methods."""
        if v.lower() not in ALLOWED_HTTP_METHODS:
            allowed = ", ".join(sorted(ALLOWED_HTTP_METHODS))
            raise ValueError(f"Invalid HTTP method: {v}. Allowed: {allowed}")
        return v

    @model_validator(mode="after")
    def validate_auth_config(self) -> "HttpConfig":
        """Validate HTTP authentication configuration consistency."""
        if self.username and not self.password:
            raise ValueError("username requires password to be set")
        if self.password and not self.username:
            raise ValueError("password requires username to be set")
        return self


class Base64DecodeConfig(BaseModel):
    """Base64 decode configuration."""

    model_config = ConfigDict(extra="forbid")

    source: str = Field(..., min_length=1)
    target: str = Field(..., min_length=1)


class FieldConfig(BaseModel):
    """Field with optional type conversion."""

    model_config = ConfigDict(extra="forbid")

    value: str = Field(..., min_length=1)
    type: str | None = Field(default=None, min_length=1)

    @field_validator("type", mode="after")
    @classmethod
    def validate_field_type(cls, v: str | None) -> str | None:
        """Validate field type against allowed types."""
        if v is not None and v not in ALLOWED_FIELD_TYPES:
            allowed = ", ".join(sorted(ALLOWED_FIELD_TYPES))
            raise ValueError(f"Invalid field type: {v}. Allowed: {allowed}")
        return v


class PointConfig(BaseModel):
    """Measurement point configuration."""

    model_config = ConfigDict(extra="forbid")

    measurement: str = Field(..., min_length=1)
    topic: str = Field(..., min_length=1)
    bucket: str | None = Field(default=None, min_length=1)
    schedule: str | None = Field(default=None, min_length=1)
    qos: int = Field(default=0, ge=0, le=2, description="MQTT QoS level (0, 1, or 2)")
    fields: dict[str, str | FieldConfig] = Field(..., min_length=1)
    tags: dict[str, str] = Field(default_factory=dict)
    httpcontent: dict[str, str] = Field(default_factory=dict)

    @field_validator("topic", mode="after")
    @classmethod
    def validate_topic_pattern(cls, v: str) -> str:
        """Validate MQTT topic pattern syntax."""
        # Check for empty segments
        if "//" in v:
            raise ValueError(f"Invalid topic pattern (empty segment): {v}")
        # Check for invalid wildcard usage
        segments = v.split("/")
        for i, segment in enumerate(segments):
            # + must be alone in its segment
            if "+" in segment and segment != "+":
                raise ValueError(
                    f"Invalid topic pattern (+ must be alone in segment): {v}"
                )
            # # must be the last segment and alone
            if "#" in segment:
                if segment != "#" or i != len(segments) - 1:
                    raise ValueError(
                        f"Invalid topic pattern (# must be last and alone): {v}"
                    )
        logging.debug("Validated MQTT topic pattern: '%s'", v)
        return v

    @field_validator("schedule", mode="after")
    @classmethod
    def validate_schedule(cls, v: str | None) -> str | None:
        """Validate cron schedule syntax."""
        if v is not None:
            parts = v.split()
            if len(parts) != 5 or not CRONTAB_REGEX.match(v):
                raise ValueError(f"Invalid cron format: {v}")
            for value, (name, min_val, max_val) in zip(parts, CRON_FIELDS):
                cls._validate_cron_field(value, min_val, max_val, name)
            logging.debug("Validated crontab entry: '%s'", v)
            # pycron expects the fields to be separated by single spaces
            v = " ".join(parts)
        return v

    @staticmethod
    def _validate_cron_field(value: str, min_val: int, max_val: int, name: str) -> None:
        """Validate every item of a cron field, like 5, 1-15, */5 or 1,3-5."""
        for item in value.split(","):
            match = CRON_ITEM_REGEX.fullmatch(item)
            if not match:
                raise ValueError(f"Invalid cron {name}: {value}")
            if match["step"] and int(match["step"]) == 0:
                raise ValueError(f"Invalid cron {name} step: {value}")
            numbers = [int(match[g]) for g in ("single", "start", "end") if match[g]]
            if any(n < min_val or n > max_val for n in numbers):
                raise ValueError(
                    f"Invalid cron {name} range: {value} (must be {min_val}-{max_val})"
                )
            if numbers != sorted(numbers):
                raise ValueError(f"Invalid cron {name} range: {value} (start > end)")

    @field_validator("measurement", mode="after")
    @classmethod
    def validate_measurement(cls, v: str) -> str:
        if "$." in v:
            try:
                parse_jsonpath(v)
                logging.debug("Validated measurement as JSONPath: '%s'", v)
            except Exception as e:
                raise ValueError(f"Invalid JSONPath in measurement: {v}") from e
        return v


class Config(BaseModel):
    """Root configuration model."""

    model_config = ConfigDict(extra="forbid")

    mqtt: MqttConfig
    influxdb: InfluxDBConfig
    http: HttpConfig | None = None
    base64decode: Base64DecodeConfig | None = None
    points: list[PointConfig] = Field(..., min_length=1)


def find_problems(config: Config) -> list[str]:
    """Find values that can never work, such as a JSONPath with a typo.

    They are not a ConfigError, because the rest of the configuration works and an
    existing installation must start after an upgrade.

    Returns:
        A description of each problem.
    """
    decode = config.base64decode
    problems = []
    if decode and (problem := _check_jsonpath(decode.source, _sample_message("#"))):
        problems.append(f"base64decode.source: {problem}: {decode.source}")

    for i, point in enumerate(config.points):
        message = _sample_message(point.topic, decode.target if decode else None)
        values = {"measurement": point.measurement}
        for name, field in point.fields.items():
            values[f"fields.{name}"] = getattr(field, "value", field)
        values |= {f"tags.{name}": value for name, value in point.tags.items()}
        problems += [
            f"points.{i}.{name}: {problem}: {value}"
            for name, value in values.items()
            if (problem := _check_value(value, message))
        ]
        # The value is not shown, because it can be a password for the HTTP server
        problems += [
            f"points.{i}.httpcontent.{name}: {problem}"
            for name, value in point.httpcontent.items()
            if (problem := _check_value(value, message))
        ]
    return problems


def _sample_message(topic: str, base64_target: str | None = None) -> dict:
    """Return a message as the bridge parses it, only without the payload."""
    levels = topic.split("/")
    if levels[-1] == "#":
        levels += ["#"] * 100  # Any number of levels
    message = {
        "topic": levels,
        "payload_binary": {"raw": b"", "hex": "", "size": 0},
        "timestamp": 0,
        "qos": 0,
    }
    if base64_target:
        message["base64decoded"] = {base64_target: {"raw": b"", "hex": ""}}
    return message


def _check_value(value: str, message: dict) -> str | None:
    """Return what is wrong with a literal, JSONPath or expression."""
    if not value.startswith("="):
        return _check_jsonpath(value, message) if "$." in value else None
    try:
        names = parse_expression(value).variables()
    except Exception:
        return "Invalid expression"
    for name in names:
        if not name.startswith("JSON__"):
            return "Unknown name in the expression"
        if problem := _check_jsonpath(variable_to_jsonpath(name), message):
            return problem
    return None


def _check_jsonpath(value: str, message: dict) -> str | None:
    """Return what is wrong with a JSONPath."""
    try:
        path = parse_jsonpath(value)
        first = path
        while isinstance(first, Child) and not isinstance(first.left, Root):
            first = first.left
        if isinstance(first, Child):
            first = first.right
        # What a payload contains is not known, and neither is what $..name finds
        if not isinstance(first, Fields) or "payload" in first.fields:
            return None
        if path.find(message):
            return None
    except Exception:
        return "Invalid JSONPath"
    return "JSONPath that no message contains"


def _expand_env_vars(value: str) -> str:
    """Expand environment variables in a string.

    Supports ${VAR} and ${VAR:default} syntax.

    Args:
        value: String potentially containing ${VAR} or ${VAR:default} patterns.

    Returns:
        String with environment variables expanded.

    Raises:
        ConfigError: If a required environment variable is not set.
    """

    def replacer(match: re.Match) -> str:
        var_name = match.group(1)
        default = match.group(2)
        env_value = os.environ.get(var_name)

        if env_value is not None:
            return env_value
        if default is not None:
            return default

        raise ConfigError(f"Environment variable '{var_name}' is not set")

    return ENV_VAR_REGEX.sub(replacer, value)


def _expand_env_vars_recursive(data: Any) -> Any:
    """Recursively expand environment variables in configuration data.

    Args:
        data: Configuration data (dict, list, or scalar).

    Returns:
        Configuration data with environment variables expanded.
    """
    if isinstance(data, dict):
        return {k: _expand_env_vars_recursive(v) for k, v in data.items()}
    if isinstance(data, list):
        return [_expand_env_vars_recursive(item) for item in data]
    if isinstance(data, str):
        return _expand_env_vars(data)
    return data


def load_config(config_file) -> Config:
    """Load and validate configuration from YAML file.

    Supports environment variable substitution using ${VAR} or ${VAR:default}
    syntax in any string value.

    Args:
        config_file: File-like object containing YAML configuration.

    Returns:
        Validated Config object.

    Raises:
        ConfigError: If configuration is invalid or required env vars are missing.
    """
    try:
        data = yaml.safe_load(config_file)
        if data is None:
            raise ConfigError("Empty configuration file")
        data = _expand_env_vars_recursive(data)
        return Config.model_validate(data)
    except ConfigError:
        raise
    except Exception as e:
        raise ConfigError(str(e)) from e
