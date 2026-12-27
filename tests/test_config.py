"""Unit tests for configuration validation."""

from io import StringIO
from unittest.mock import patch

import pytest
from pydantic import ValidationError

from mqtt2influxdb.config import (
    CRONTAB_REGEX,
    Base64DecodeConfig,
    Config,
    ConfigError,
    FieldConfig,
    HttpConfig,
    InfluxDBConfig,
    MqttConfig,
    PointConfig,
    find_problems,
    load_config,
)
from mqtt2influxdb.mqtt2influxdb import Mqtt2InfluxDB


class TestMqttConfig:
    """Tests for MQTT configuration model."""

    def test_minimal_config(self):
        """Test minimal MQTT config with required fields only."""
        config = MqttConfig(host="localhost", port=1883)
        assert config.host == "localhost"
        assert config.port == 1883
        assert config.username is None
        assert config.password is None

    def test_full_config(self):
        """Test MQTT config with all fields."""
        config = MqttConfig(
            host="mqtt.example.com",
            port=8883,
            username="user",
            password="secret",
        )
        assert config.host == "mqtt.example.com"
        assert config.port == 8883
        assert config.username == "user"
        assert config.password == "secret"

    def test_port_validation_min(self):
        """Test port minimum value validation."""
        config = MqttConfig(host="localhost", port=0)
        assert config.port == 0

    def test_port_validation_max(self):
        """Test port maximum value validation."""
        config = MqttConfig(host="localhost", port=65535)
        assert config.port == 65535

    def test_port_validation_invalid_negative(self):
        """Test port validation rejects negative values."""
        with pytest.raises(ValidationError) as exc_info:
            MqttConfig(host="localhost", port=-1)
        assert "port" in str(exc_info.value)

    def test_port_validation_invalid_too_high(self):
        """Test port validation rejects values > 65535."""
        with pytest.raises(ValidationError) as exc_info:
            MqttConfig(host="localhost", port=99999)
        assert "port" in str(exc_info.value)

    def test_empty_host_rejected(self):
        """Test empty host is rejected."""
        with pytest.raises(ValidationError) as exc_info:
            MqttConfig(host="", port=1883)
        assert "host" in str(exc_info.value)

    def test_extra_fields_rejected(self):
        """Test extra fields are rejected."""
        with pytest.raises(ValidationError) as exc_info:
            MqttConfig(host="localhost", port=1883, unknown="value")
        assert "extra" in str(exc_info.value).lower()


class TestInfluxDBConfig:
    """Tests for InfluxDB v3 configuration model."""

    def test_minimal_config(self):
        """Test minimal InfluxDB config."""
        config = InfluxDBConfig(
            host="localhost",
            token="my-token",
            org="my-org",
            bucket="my-bucket",
        )
        assert config.host == "localhost"
        assert config.port == 8181
        assert config.token == "my-token"
        assert config.org == "my-org"
        assert config.bucket == "my-bucket"
        assert config.enable_gzip is False

    def test_with_gzip(self):
        """Test InfluxDB config with gzip enabled."""
        config = InfluxDBConfig(
            host="localhost",
            token="token",
            org="org",
            bucket="bucket",
            enable_gzip=True,
        )
        assert config.enable_gzip is True

    def test_missing_token(self):
        """Test missing token is rejected."""
        with pytest.raises(ValidationError) as exc_info:
            InfluxDBConfig(
                host="localhost",
                org="org",
                bucket="bucket",
            )
        assert "token" in str(exc_info.value)

    def test_missing_org(self):
        """Test missing org is rejected."""
        with pytest.raises(ValidationError) as exc_info:
            InfluxDBConfig(
                host="localhost",
                token="token",
                bucket="bucket",
            )
        assert "org" in str(exc_info.value)

    def test_empty_bucket_rejected(self):
        """Test empty bucket is rejected."""
        with pytest.raises(ValidationError) as exc_info:
            InfluxDBConfig(
                host="localhost",
                token="token",
                org="org",
                bucket="",
            )
        assert "bucket" in str(exc_info.value)

    @pytest.mark.parametrize(
        "host, expected",
        [
            ("localhost", "http://localhost:8086"),
            ("localhost/", "http://localhost:8086"),
            ("http://localhost", "http://localhost:8086"),
            ("http://localhost/", "http://localhost:8086"),
            ("https://example.com/", "https://example.com:8086"),
            ("https://example.com/influx", "https://example.com:8086"),
            ("HTTPS://example.com", "https://example.com:8086"),
            ("192.168.1.1", "http://192.168.1.1:8086"),
            ("influx_db", "http://influx_db:8086"),
            ("http://[::1]/", "http://[::1]:8086"),
            # A port in the host has priority
            ("localhost:9999", "http://localhost:9999"),
            ("https://example.com:443/", "https://example.com:443"),
        ],
    )
    def test_url(self, host, expected):
        """Test the configured port is used for every form of the host."""
        config = InfluxDBConfig(host=host, port=8086, token="t", org="o", bucket="b")
        assert config.url == expected

    @pytest.mark.parametrize(
        "host",
        [
            "http://",
            "/",
            "::1",
            " localhost",
            "ftp://localhost",
            "localhost:8086:8181",
            "localhost:99999",
        ],
    )
    def test_invalid_host(self, host):
        """Test a wrong host is found when the configuration is loaded."""
        with pytest.raises(ValidationError, match="Invalid InfluxDB host"):
            InfluxDBConfig(host=host, token="t", org="o", bucket="b")


class TestHttpConfig:
    """Tests for HTTP forwarding configuration."""

    def test_minimal_config(self):
        """Test minimal HTTP config."""
        config = HttpConfig(
            destination="http://example.com/api",
            action="post",
        )
        assert config.destination == "http://example.com/api"
        assert config.action == "post"
        assert config.username is None
        assert config.password is None

    def test_with_auth(self):
        """Test HTTP config with authentication."""
        config = HttpConfig(
            destination="http://example.com/api",
            action="post",
            username="user",
            password="pass",
        )
        assert config.username == "user"
        assert config.password == "pass"


class TestBase64DecodeConfig:
    """Tests for base64 decode configuration."""

    def test_config(self):
        """Test base64 decode config."""
        config = Base64DecodeConfig(source="$.payload.data", target="decoded")
        assert config.source == "$.payload.data"
        assert config.target == "decoded"


class TestFieldConfig:
    """Tests for field configuration."""

    def test_minimal_config(self):
        """Test minimal field config."""
        config = FieldConfig(value="$.payload")
        assert config.value == "$.payload"
        assert config.type is None

    def test_with_type(self):
        """Test field config with type."""
        config = FieldConfig(value="$.payload.raw", type="float")
        assert config.value == "$.payload.raw"
        assert config.type == "float"


class TestPointConfig:
    """Tests for measurement point configuration."""

    def test_minimal_config(self):
        """Test minimal point config."""
        config = PointConfig(
            measurement="temperature",
            topic="test/+/temperature",
            fields={"value": "$.payload"},
        )
        assert config.measurement == "temperature"
        assert config.topic == "test/+/temperature"
        assert config.bucket is None
        assert config.schedule is None
        assert config.fields == {"value": "$.payload"}
        assert config.tags == {}

    def test_full_config(self):
        """Test full point config."""
        config = PointConfig(
            measurement="temperature",
            topic="node/+/thermometer/+/temperature",
            bucket="custom-bucket",
            schedule="0 * * * *",
            fields={"value": "$.payload"},
            tags={"sensor_id": "$.topic[1]"},
        )
        assert config.bucket == "custom-bucket"
        assert config.schedule == "0 * * * *"
        assert config.fields == {"value": "$.payload"}
        assert config.tags == {"sensor_id": "$.topic[1]"}

    def test_valid_schedules(self):
        """Test various valid cron schedule formats."""
        valid_schedules = [
            "* * * * *",  # Every minute
            "0 * * * *",  # Every hour
            "*/5 * * * *",  # Every 5 minutes
            "0 9 * * 1-5",  # Weekdays at 9 AM
            "30 14 * * *",  # 2:30 PM daily
            "0 0 1 * *",  # First day of month
            "0,30 * * * *",  # Every half hour
            "0 9 * * 1,3-5",  # List with a range
        ]
        for schedule in valid_schedules:
            config = PointConfig(
                measurement="test",
                topic="test",
                schedule=schedule,
                fields={"value": "$.payload"},
            )
            assert config.schedule == schedule

    def test_invalid_schedule(self):
        """Test invalid cron schedule is rejected."""
        with pytest.raises(ValidationError) as exc_info:
            PointConfig(
                measurement="test",
                topic="test",
                schedule="invalid",
                fields={"value": "$.payload"},
            )
        assert "cron" in str(exc_info.value).lower()

    @pytest.mark.parametrize(
        "schedule",
        [
            "0 * * * * 2026",  # Too many fields
            "*/0 * * * *",  # Zero step
            "60 * * * *",
            "0 24 * * *",
            "0 0 1,32 * *",
            "0 0 * * 7",
            "0 0 * * 5-1",
        ],
    )
    def test_unusable_schedule(self, schedule):
        """Test schedules that would fail or never match are rejected."""
        with pytest.raises(ValidationError, match="Invalid cron"):
            PointConfig(
                measurement="test",
                topic="test",
                schedule=schedule,
                fields={"value": "$.payload"},
            )

    def test_schedule_whitespace_normalized(self):
        """Test extra spaces, which pycron does not accept, are removed."""
        config = PointConfig(
            measurement="test",
            topic="test",
            schedule="0  9 * * 1-5 ",
            fields={"value": "$.payload"},
        )
        assert config.schedule == "0 9 * * 1-5"

    def test_measurement_jsonpath(self):
        """Test measurement with JSONPath is validated."""
        config = PointConfig(
            measurement="$.payload.type",
            topic="test",
            fields={"value": "$.payload"},
        )
        assert config.measurement == "$.payload.type"

    def test_invalid_measurement_jsonpath(self):
        """Test invalid JSONPath in measurement is rejected."""
        with pytest.raises(ValidationError) as exc_info:
            PointConfig(
                measurement="$.invalid[",
                topic="test",
                fields={"value": "$.payload"},
            )
        assert "JSONPath" in str(exc_info.value)


class TestConfig:
    """Tests for root configuration model."""

    def test_minimal_config(self, minimal_config_dict):
        """Test minimal valid configuration."""
        config = Config.model_validate(minimal_config_dict)
        assert config.mqtt.host == "localhost"
        assert config.influxdb.bucket == "test-bucket"
        assert len(config.points) == 1

    def test_full_config(self, full_config_dict):
        """Test full configuration with all options."""
        config = Config.model_validate(full_config_dict)
        assert config.mqtt.username == "user"
        assert config.influxdb.enable_gzip is True
        assert config.http.destination == "http://example.com/api"
        assert config.base64decode.target == "decoded"

    def test_empty_points_rejected(self):
        """Test empty points list is rejected."""
        with pytest.raises(ValidationError) as exc_info:
            Config.model_validate(
                {
                    "mqtt": {"host": "localhost", "port": 1883},
                    "influxdb": {
                        "host": "localhost",
                        "port": 8181,
                        "token": "token",
                        "org": "org",
                        "bucket": "bucket",
                    },
                    "points": [],
                }
            )
        assert "points" in str(exc_info.value)

    def test_missing_mqtt_rejected(self):
        """Test missing MQTT section is rejected."""
        with pytest.raises(ValidationError) as exc_info:
            Config.model_validate(
                {
                    "influxdb": {
                        "host": "localhost",
                        "port": 8181,
                        "token": "token",
                        "org": "org",
                        "bucket": "bucket",
                    },
                    "points": [{"measurement": "test", "topic": "test"}],
                }
            )
        assert "mqtt" in str(exc_info.value)

    def test_missing_influxdb_rejected(self):
        """Test missing InfluxDB section is rejected."""
        with pytest.raises(ValidationError) as exc_info:
            Config.model_validate(
                {
                    "mqtt": {"host": "localhost", "port": 1883},
                    "points": [{"measurement": "test", "topic": "test"}],
                }
            )
        assert "influxdb" in str(exc_info.value)


class TestLoadConfig:
    """Tests for load_config function."""

    def test_load_valid_yaml(self, minimal_config_dict):
        """Test loading valid YAML configuration."""
        import yaml

        yaml_content = yaml.dump(minimal_config_dict)
        config = load_config(StringIO(yaml_content))
        assert isinstance(config, Config)
        assert config.mqtt.host == "localhost"

    def test_load_empty_file(self):
        """Test loading empty file raises ConfigError."""
        with pytest.raises(ConfigError) as exc_info:
            load_config(StringIO(""))
        assert "Empty" in str(exc_info.value)

    def test_load_invalid_yaml(self):
        """Test loading invalid YAML raises ConfigError."""
        with pytest.raises(ConfigError):
            load_config(StringIO("invalid: yaml: content:"))


class TestFindProblems:
    """Tests for finding values that can never work."""

    MESSAGE = {
        "topic": ["node", "kitchen", "temperature"],
        "payload": {"temp_c": 20, "a-b": 1, "pm2.5": 5, "list": [1, 2]},
        "payload_binary": {"raw": b"x", "hex": "78", "size": 1},
        "timestamp": 1.5,
        "qos": 0,
        "base64decoded": {"data": {"raw": b"x", "hex": "78"}},
    }

    @pytest.fixture
    def config_dict(self, minimal_config_dict):
        """Configuration with the topic of MESSAGE and with Base64 decoding."""
        minimal_config_dict["points"][0]["topic"] = "node/+/temperature"
        minimal_config_dict["base64decode"] = {
            "source": "$.payload.data",
            "target": "data",
        }
        return minimal_config_dict

    @pytest.fixture
    def bridge(self, minimal_config):
        """Bridge that shows what a value really gives."""
        with patch("mqtt2influxdb.mqtt2influxdb.mqtt.Client"):
            return Mqtt2InfluxDB(minimal_config)

    @pytest.mark.parametrize(
        "value",
        [
            "text",
            "a = b",
            "$5",
            "$.payload",
            "$.payload.temp_c",
            "$.payload.a-b",
            "$.payload['pm2.5']",
            "$.payload.list[1]",
            "$.payload.list[*]",
            "$..temp_c",
            "$.*",
            "$.topic[0]",
            "$.topic[2]",
            "$.topic[*]",
            "$.payload_binary.hex",
            "$.timestamp",
            "$.qos",
            "$.base64decoded.data.hex",
            "= 5",
            "=$.payload.temp_c",
            "= 32 + ($.payload.temp_c * 9 / 5)",
            "= round(sqrt($.payload.list[0]) * PI)",
            "= if($.payload.temp_c > 5, 1, 0)",
            "= $.payload_binary.size + $.qos",
        ],
    )
    def test_working_value_is_accepted(self, config_dict, bridge, value):
        """Test a value that works is not reported."""
        config_dict["points"][0]["fields"]["value"] = value
        assert find_problems(Config.model_validate(config_dict)) == []
        assert bridge._get_value(value, self.MESSAGE) is not None

    @pytest.mark.parametrize(
        "value, problem",
        [
            ("$.payload.", "Invalid JSONPath"),
            ("$.payload.list[0", "Invalid JSONPath"),
            ("$.payload.a b", "Invalid JSONPath"),
            ("text $.payload", "Invalid JSONPath"),
            ("$.paylod.temp_c", "JSONPath that no message contains"),
            ("$.Payload", "JSONPath that no message contains"),
            ("$.topic[3]", "JSONPath that no message contains"),
            ("$.topic.kitchen", "JSONPath that no message contains"),
            ("$.payload_binary.length", "JSONPath that no message contains"),
            ("$.base64decoded.other.hex", "JSONPath that no message contains"),
            ("=", "Invalid expression"),
            ("= $.payload.temp_c *", "Invalid expression"),
            ("= ($.payload.temp_c", "Invalid expression"),
            ("= $.payload['pm2.5'] * 2", "Invalid expression"),
            ("= temp_c * 2", "Unknown name in the expression"),
            ("= $.payload.a-b", "Unknown name in the expression"),
            ("= square($.payload.temp_c)", "Unknown name in the expression"),
            ("= $.paylod.temp_c * 2", "JSONPath that no message contains"),
            ("= $.payload.temp_c * $.topic[3]", "JSONPath that no message contains"),
        ],
    )
    def test_wrong_value_is_found(self, config_dict, bridge, value, problem):
        """Test a value that gives nothing for every message is reported."""
        config_dict["points"][0]["fields"]["value"] = value
        assert find_problems(Config.model_validate(config_dict)) == [
            f"points.0.fields.value: {problem}: {value}"
        ]
        assert bridge._get_value(value, self.MESSAGE) is None

    def test_all_places_are_checked(self, config_dict):
        """Test every place with a value is checked, and all problems are reported."""
        config_dict["base64decode"]["source"] = "$.paylod.data"
        config_dict["points"].append(
            {
                "measurement": "$.topic[7]",
                "topic": "node/+/temperature",
                "fields": {
                    "simple": "$.x",
                    "typed": {"value": "$.x", "type": "float"},
                },
                "tags": {"room": "$.x"},
                "httpcontent": {"key": "$.x"},
            }
        )
        problem = "JSONPath that no message contains"
        assert find_problems(Config.model_validate(config_dict)) == [
            f"base64decode.source: {problem}: $.paylod.data",
            f"points.1.measurement: {problem}: $.topic[7]",
            f"points.1.fields.simple: {problem}: $.x",
            f"points.1.fields.typed: {problem}: $.x",
            f"points.1.tags.room: {problem}: $.x",
            f"points.1.httpcontent.key: {problem}",
        ]

    @pytest.mark.parametrize("password", ["=secret", "my$.secret.", "= 1 + secret"])
    def test_password_is_not_shown(self, config_dict, password):
        """Test a password in httpcontent does not get to the log."""
        config_dict["points"][0]["httpcontent"] = {"password": password}
        problems = find_problems(Config.model_validate(config_dict))
        assert len(problems) == 1
        assert "secret" not in problems[0]

    def test_topic_with_any_number_of_levels(self, config_dict):
        """Test # can stand for more levels, unlike +."""
        config_dict["points"][0]["topic"] = "node/#"
        config_dict["points"][0]["fields"]["value"] = "$.topic[9]"
        assert find_problems(Config.model_validate(config_dict)) == []

    def test_decoded_data_without_base64decode(self, config_dict):
        """Test decoded data is reported when nothing is decoded."""
        del config_dict["base64decode"]
        config_dict["points"][0]["fields"]["value"] = "$.base64decoded.data.hex"
        assert len(find_problems(Config.model_validate(config_dict))) == 1

    @pytest.mark.parametrize("source", ["$.payload", "payload.data", "$.topic[1]"])
    def test_base64_source(self, config_dict, source):
        """Test a source that works is not reported, also without $."""
        config_dict["base64decode"]["source"] = source
        assert find_problems(Config.model_validate(config_dict)) == []


class TestCrontabRegex:
    """Tests for crontab regex pattern."""

    def test_standard_patterns(self):
        """Test standard cron patterns match."""
        patterns = [
            "* * * * *",
            "0 0 * * *",
            "30 4 * * *",
            "0 22 * * 1-5",
            "*/15 * * * *",
            "0 9,17 * * *",
        ]
        for pattern in patterns:
            assert CRONTAB_REGEX.match(pattern), f"Pattern should match: {pattern}"

    def test_invalid_patterns(self):
        """Test clearly invalid cron patterns don't match."""
        patterns = [
            "invalid",
            "abc * * * *",  # Non-numeric
            "hello world",  # Completely invalid
        ]
        for pattern in patterns:
            assert not CRONTAB_REGEX.match(pattern), (
                f"Pattern should not match: {pattern}"
            )


class TestEnvironmentVariables:
    """Tests for environment variable substitution."""

    def test_env_var_substitution(self, monkeypatch):
        """Test ${VAR} substitution works."""
        monkeypatch.setenv("MQTT2INFLUXDB_INFLUXDB_TOKEN", "secret-token-123")

        yaml_content = """
mqtt:
  host: localhost
  port: 1883
influxdb:
  host: localhost
  port: 8181
  token: ${MQTT2INFLUXDB_INFLUXDB_TOKEN}
  org: test-org
  bucket: test-bucket
points:
  - measurement: test
    topic: test/#
    fields:
      value: $.payload
"""
        config = load_config(StringIO(yaml_content))
        assert config.influxdb.token == "secret-token-123"

    def test_env_var_with_default(self, monkeypatch):
        """Test ${VAR:default} substitution uses default when var not set."""
        monkeypatch.delenv("MQTT2INFLUXDB_MQTT_HOST", raising=False)

        yaml_content = """
mqtt:
  host: ${MQTT2INFLUXDB_MQTT_HOST:localhost}
  port: 1883
influxdb:
  host: localhost
  port: 8181
  token: test-token
  org: test-org
  bucket: test-bucket
points:
  - measurement: test
    topic: test/#
    fields:
      value: $.payload
"""
        config = load_config(StringIO(yaml_content))
        assert config.mqtt.host == "localhost"

    def test_env_var_with_default_override(self, monkeypatch):
        """Test ${VAR:default} uses env var value when set."""
        monkeypatch.setenv("MQTT2INFLUXDB_MQTT_HOST", "mqtt.example.com")

        yaml_content = """
mqtt:
  host: ${MQTT2INFLUXDB_MQTT_HOST:localhost}
  port: 1883
influxdb:
  host: localhost
  port: 8181
  token: test-token
  org: test-org
  bucket: test-bucket
points:
  - measurement: test
    topic: test/#
    fields:
      value: $.payload
"""
        config = load_config(StringIO(yaml_content))
        assert config.mqtt.host == "mqtt.example.com"

    def test_env_var_empty_default(self, monkeypatch):
        """Test ${VAR:} leaves an optional value unset, as the README says."""
        monkeypatch.delenv("MQTT2INFLUXDB_MQTT_USERNAME", raising=False)

        yaml_content = """
mqtt:
  host: localhost
  port: 1883
  username: ${MQTT2INFLUXDB_MQTT_USERNAME:}
influxdb:
  host: localhost
  port: 8181
  token: test-token
  org: test-org
  bucket: test-bucket
points:
  - measurement: test
    topic: test/#
    fields:
      value: $.payload
"""
        config = load_config(StringIO(yaml_content))
        assert config.mqtt.username is None

    def test_env_var_missing_raises_error(self, monkeypatch):
        """Test missing required env var raises ConfigError."""
        monkeypatch.delenv("MQTT2INFLUXDB_INFLUXDB_TOKEN", raising=False)

        yaml_content = """
mqtt:
  host: localhost
  port: 1883
influxdb:
  host: localhost
  port: 8181
  token: ${MQTT2INFLUXDB_INFLUXDB_TOKEN}
  org: test-org
  bucket: test-bucket
points:
  - measurement: test
    topic: test/#
    fields:
      value: $.payload
"""
        with pytest.raises(ConfigError) as exc_info:
            load_config(StringIO(yaml_content))
        assert "MQTT2INFLUXDB_INFLUXDB_TOKEN" in str(exc_info.value)

    def test_multiple_env_vars_in_string(self, monkeypatch):
        """Test multiple env vars in one string."""
        monkeypatch.setenv("MQTT2INFLUXDB_HTTP_HOST", "api.example.com")
        monkeypatch.setenv("MQTT2INFLUXDB_HTTP_PORT", "443")

        yaml_content = """
mqtt:
  host: localhost
  port: 1883
influxdb:
  host: localhost
  port: 8181
  token: test-token
  org: test-org
  bucket: test-bucket
http:
  destination: https://${MQTT2INFLUXDB_HTTP_HOST}:${MQTT2INFLUXDB_HTTP_PORT}/api
  action: post
points:
  - measurement: test
    topic: test/#
    fields:
      value: $.payload
"""
        config = load_config(StringIO(yaml_content))
        assert config.http.destination == "https://api.example.com:443/api"

    def test_env_var_influxdb_port(self, monkeypatch):
        """Test InfluxDB port from environment variable."""
        monkeypatch.setenv("MQTT2INFLUXDB_INFLUXDB_HOST", "influxdb.example.com")
        monkeypatch.setenv("MQTT2INFLUXDB_INFLUXDB_PORT", "8087")

        yaml_content = """
mqtt:
  host: localhost
  port: 1883
influxdb:
  host: ${MQTT2INFLUXDB_INFLUXDB_HOST}
  port: ${MQTT2INFLUXDB_INFLUXDB_PORT:8181}
  token: test-token
  org: test-org
  bucket: test-bucket
points:
  - measurement: test
    topic: test/#
    fields:
      value: $.payload
"""
        config = load_config(StringIO(yaml_content))
        assert config.influxdb.host == "influxdb.example.com"
        assert config.influxdb.port == 8087

    def test_env_var_in_nested_config(self, monkeypatch):
        """Test env var substitution in nested structures."""
        monkeypatch.setenv("MQTT2INFLUXDB_HTTP_USERNAME", "api-user")
        monkeypatch.setenv("MQTT2INFLUXDB_HTTP_PASSWORD", "api-secret")

        yaml_content = """
mqtt:
  host: localhost
  port: 1883
influxdb:
  host: localhost
  port: 8181
  token: test-token
  org: test-org
  bucket: test-bucket
http:
  destination: https://api.example.com
  action: post
  username: ${MQTT2INFLUXDB_HTTP_USERNAME}
  password: ${MQTT2INFLUXDB_HTTP_PASSWORD}
points:
  - measurement: test
    topic: test/#
    fields:
      value: $.payload
"""
        config = load_config(StringIO(yaml_content))
        assert config.http.username == "api-user"
        assert config.http.password == "api-secret"

    def test_env_var_mqtt_port(self, monkeypatch):
        """Test MQTT port from environment variable."""
        monkeypatch.setenv("MQTT2INFLUXDB_MQTT_PORT", "8883")

        yaml_content = """
mqtt:
  host: localhost
  port: ${MQTT2INFLUXDB_MQTT_PORT:1883}
influxdb:
  host: localhost
  port: 8181
  token: test-token
  org: test-org
  bucket: test-bucket
points:
  - measurement: test
    topic: test/#
    fields:
      value: $.payload
"""
        config = load_config(StringIO(yaml_content))
        assert config.mqtt.port == 8883

    def test_env_var_mqtt_port_default(self, monkeypatch):
        """Test MQTT port uses default when env var not set."""
        monkeypatch.delenv("MQTT2INFLUXDB_MQTT_PORT", raising=False)

        yaml_content = """
mqtt:
  host: localhost
  port: ${MQTT2INFLUXDB_MQTT_PORT:1883}
influxdb:
  host: localhost
  port: 8181
  token: test-token
  org: test-org
  bucket: test-bucket
points:
  - measurement: test
    topic: test/#
    fields:
      value: $.payload
"""
        config = load_config(StringIO(yaml_content))
        assert config.mqtt.port == 1883
