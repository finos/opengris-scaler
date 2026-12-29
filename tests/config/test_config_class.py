import contextlib
import dataclasses
import io
import tomllib
import unittest
from enum import Enum
from typing import Any, Dict, List, Optional, Self, Tuple, Type
from unittest.mock import mock_open, patch

from typing_extensions import override

from scaler.config.config_class import ConfigClass
from scaler.config.mixins import ConfigType
from scaler.config.section.aws_ecs_worker_manager import ECSWorkerManagerConfig
from scaler.config.section.native_worker_manager import NativeWorkerManagerConfig
from scaler.config.section.scheduler import SchedulerConfig
from scaler.config.type_utils import parse_bool, parse_comma_separated_dict, parse_comma_separated_list
from scaler.config.types.address import AddressConfig
from scaler.config.types.capability import CapabilitiesConfig
from scaler.config.types.http import HTTPConfig


@dataclasses.dataclass
class _MultipleValuesConfig(ConfigClass):
    capabilities: CapabilitiesConfig = dataclasses.field(default_factory=CapabilitiesConfig)
    subnets: List[str] = dataclasses.field(default_factory=list, metadata=dict(type=parse_comma_separated_list))
    paths: Tuple[str, ...] = dataclasses.field(default=(), metadata=dict(type=str, nargs="*"))
    tags: Dict[str, str] = dataclasses.field(default_factory=dict, metadata=dict(type=parse_comma_separated_dict))
    monitor_address: Optional[AddressConfig] = None


class MockArgParser:
    args: List[Tuple[Tuple[str, ...], Dict[str, Any]]]

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        self.args = []

    def add_argument(self, *args: str, **kwargs: Any) -> None:
        self.args.append((args, kwargs))


class TestConfigClass(unittest.TestCase):
    """Tests the behavior of ConfigClass"""

    def test_config_class(self) -> None:
        def parse_hex(s: str) -> int:
            return int(s, 16)

        class MyConfigType(ConfigType):
            _s: str

            def __init__(self, s: str) -> None:
                self._s = s

            @override
            @classmethod
            def from_string(cls, value: str) -> Self:
                return cls(value)

            @override
            def __str__(self) -> str:
                return self._s

        @dataclasses.dataclass
        class MyConfig(ConfigClass):
            my_int: int
            positional_one: str = dataclasses.field(metadata=dict(positional=True))
            positional_two: str = dataclasses.field(metadata=dict(positional=True))

            config_type: MyConfigType = dataclasses.field(metadata=dict(short="-ct", help="help"))

            optional_int: Optional[int]
            optional_config_type: Optional[MyConfigType]

            a_bool: bool
            flag: bool = dataclasses.field(metadata=dict(action="store_true"))

            list_one: List[int]
            list_two: List[int] = dataclasses.field(metadata=dict(nargs="+"))

            custom_type: int = dataclasses.field(metadata=dict(type=parse_hex))

            with_default: int = 42

            passthrough: int = dataclasses.field(
                default=-1, metadata=dict(any=0, field=1, can=2, be=3, passed=4, through=5)
            )

            renamed: int = dataclasses.field(default=0, metadata=dict(long="--new-name"))

        parser = MockArgParser()
        MyConfig.configure_parser(parser)  # type: ignore[arg-type]
        args = parser.args

        # a ConfigType is parsed by a wrapper of its from_string()
        for arg_i in (3, 5):
            config_type_value = args[arg_i][1].pop("type")("value")
            self.assertIsInstance(config_type_value, MyConfigType)
            self.assertEqual(str(config_type_value), "value")

        # Q: What is the "dest" kwarg?
        # A: It sets the key returned in dict when arguments are parsed
        # it helps us be more robust, we know exactly what the key will be
        self.assertEqual(args[0], (("--my-int",), {"type": int, "dest": "my_int"}))
        self.assertEqual(args[1], (("positional_one",), {"type": str}))
        self.assertEqual(args[2], (("positional_two",), {"type": str}))
        self.assertEqual(args[3], (("--config-type", "-ct"), {"help": "help", "dest": "config_type"}))
        self.assertEqual(args[4], (("--optional-int",), {"type": int, "required": False, "dest": "optional_int"}))
        self.assertEqual(args[5], (("--optional-config-type",), {"required": False, "dest": "optional_config_type"}))
        self.assertEqual(args[6], (("--a-bool",), {"type": parse_bool, "dest": "a_bool"}))
        self.assertEqual(args[7], (("--flag",), {"action": "store_true", "dest": "flag"}))
        self.assertEqual(args[8], (("--list-one",), {"type": int, "nargs": "*", "dest": "list_one"}))
        self.assertEqual(args[9], (("--list-two",), {"type": int, "nargs": "+", "dest": "list_two"}))
        self.assertEqual(args[10], (("--custom-type",), {"type": parse_hex, "dest": "custom_type"}))
        self.assertEqual(args[11], (("--with-default",), {"type": int, "default": 42, "dest": "with_default"}))
        self.assertEqual(
            args[12],
            (
                ("--passthrough",),
                {
                    "type": int,
                    "default": -1,
                    "any": 0,
                    "field": 1,
                    "can": 2,
                    "be": 3,
                    "passed": 4,
                    "through": 5,
                    "dest": "passthrough",
                },
            ),
        )
        self.assertEqual(args[13], (("--new-name",), {"type": int, "default": 0, "dest": "renamed"}))

    def test_the_command_line_shows_why_a_config_type_rejects_a_value(self) -> None:
        @dataclasses.dataclass
        class MyConfig(ConfigClass):
            bind_address: AddressConfig = dataclasses.field(metadata=dict(positional=True))
            monitor_address: Optional[AddressConfig] = None
            http_address: Optional[HTTPConfig] = None
            peers: List[AddressConfig] = dataclasses.field(default_factory=list)

        address = "tcp://127.0.0.1:1234"
        expected_format = "valid address config should be like tcp://127.0.0.1:12345"
        cases: List[Tuple[List[str], str]] = [
            (["invalid"], f"argument bind_address: {expected_format}"),
            (["tcp://127.0.0.1"], "argument bind_address: type tcp should have `port`"),
            ([address, "--monitor-address", "invalid"], f"argument --monitor-address: {expected_format}"),
            ([address, "--peers", address, "invalid"], f"argument --peers: {expected_format}"),
            # HTTPConfig raises a TypeError for an empty host
            (
                [address, "--http-address", ":80"],
                "argument --http-address: Host should be a non-empty string, given ''",
            ),
        ]
        for argv, message in cases:
            with (
                self.subTest(argv=argv),
                patch("sys.argv", ["script", *argv]),
                contextlib.redirect_stderr(io.StringIO()) as stderr,
                self.assertRaises(SystemExit),
            ):
                MyConfig.parse("script", "my_config")
            self.assertEqual(stderr.getvalue().splitlines()[-1], f"script: error: {message}")

    def _parse_toml(self, config_class: Type[ConfigClass], toml: str) -> Any:
        return config_class.parse_with_section("script", tomllib.loads(toml), argv=[])

    def test_toml_takes_native_lists_and_tables(self) -> None:
        config = self._parse_toml(
            _MultipleValuesConfig,
            """
            capabilities = ["linux", "gpu"]
            subnets = ["subnet-a", "subnet-b"]
            paths = ["a.log"]
            tags = { Name = "my-worker" }
            """,
        )
        self.assertEqual(config.capabilities, CapabilitiesConfig.from_set({"linux", "gpu"}))
        self.assertEqual(config.subnets, ["subnet-a", "subnet-b"])
        self.assertEqual(config.paths, ["a.log"])
        self.assertEqual(config.tags, {"Name": "my-worker"})

    def test_toml_takes_empty_lists_and_tables(self) -> None:
        config = self._parse_toml(_MultipleValuesConfig, "capabilities = []\nsubnets = []\ntags = {}")
        self.assertEqual(config, _MultipleValuesConfig())

    def test_toml_rejects_a_value_of_the_wrong_shape(self) -> None:
        cases: List[Tuple[str, str]] = [
            (
                'capabilities = "linux, gpu"',
                """capabilities must be a list, such as ["linux", "gpu"], got 'linux, gpu'""",
            ),
            ('subnets = "subnet-a"', """subnets must be a list, such as ["subnet-a"], got 'subnet-a'"""),
            ('paths = "a.log"', """paths must be a list, such as ["a.log"], got 'a.log'"""),
            (
                'tags = "Name=my-worker"',
                """tags must be a table of strings, such as { key = "value" }, got 'Name=my-worker'""",
            ),
            ("tags = { N = 1 }", """tags must be a table of strings, such as { key = "value" }, got {'N': 1}"""),
            ("subnets = [1]", "subnets must be a list of strings, got [1]"),
            ("capabilities = [1]", "capabilities: Capability names must be strings"),
            (
                'capabilities = ["linux,gpu"]',
                "capabilities: Invalid capability name 'linux,gpu'. "
                "Use one or more letters, digits, dots, underscores or hyphens only.",
            ),
            (
                'monitor-address = ["tcp://127.0.0.1:1234"]',
                "monitor-address must be a single value, got ['tcp://127.0.0.1:1234']",
            ),
        ]
        for toml, message in cases:
            with self.subTest(toml=toml), self.assertRaises(ValueError) as context:
                self._parse_toml(_MultipleValuesConfig, toml)
            self.assertEqual(str(context.exception), message)

    def test_the_command_line_takes_comma_separated_values(self) -> None:
        argv = ["--capabilities", "linux,gpu", "--subnets", "subnet-a,subnet-b", "--tags", "Name=my-worker,Env=prod"]
        config = _MultipleValuesConfig.parse_with_section("script", {"capabilities": ["cpu"]}, argv=argv)
        self.assertEqual(config.capabilities, CapabilitiesConfig.from_set({"linux", "gpu"}))
        self.assertEqual(config.subnets, ["subnet-a", "subnet-b"])
        self.assertEqual(config.tags, {"Name": "my-worker", "Env": "prod"})

    @patch("sys.argv", ["script"])
    def test_empty(self) -> None:
        @dataclasses.dataclass
        class MyConfigClass(ConfigClass):
            pass

        MyConfigClass.parse("this is a test config", "my_config")

    @patch("sys.argv", ["script", "--config", "file", "--command-line", "99"])
    @patch.dict("os.environ", {"ENV_VAR_ONE": "99", "ENV_VAR_TWO": "98"})
    @patch(
        "builtins.open",
        mock_open(
            read_data=b"""
            [my_config]
            config-file = 99

            [unused_section]
            another-one = 97
            """
        ),
    )
    def test_precedence(self) -> None:
        @dataclasses.dataclass
        class MyConfigClass(ConfigClass):
            default: int = dataclasses.field(default=0)
            config_file: int = dataclasses.field(default=1)
            env_var: int = dataclasses.field(default=2, metadata=dict(env_var="ENV_VAR_ONE"))
            command_line: int = dataclasses.field(default=3, metadata=dict(env_var="ENV_VAR_TWO"))

        config = MyConfigClass.parse("this is a test config", "my_config")

        self.assertEqual(config, MyConfigClass(default=0, config_file=99, env_var=99, command_line=99))

    def test_the_config_file_can_hold_the_required_arguments(self) -> None:
        @dataclasses.dataclass
        class MyConfig(ConfigClass):
            address: str = dataclasses.field(metadata=dict(positional=True, required=True))
            name: str = dataclasses.field(metadata=dict(required=True))

        cases: List[Tuple[bytes, List[str]]] = [
            (b"[my_config]\naddress = 'here'\nname = 'this'", []),
            (b"[my_config]\nname = 'this'", ["here"]),
            (b"[my_config]\naddress = 'there'", ["here", "--name", "this"]),
        ]
        for config_file, argv in cases:
            with self.subTest(argv=argv), patch("builtins.open", mock_open(read_data=config_file)):
                with patch("sys.argv", ["script", "--config", "file", *argv]):
                    self.assertEqual(MyConfig.parse("script", "my_config"), MyConfig(address="here", name="this"))

                with patch("sys.argv", ["script", *argv[:1]]), self.assertRaises(SystemExit):
                    MyConfig.parse("script", "my_config")

    def test_unknown_keys_are_named(self) -> None:
        """A misspelled key or section starts the command with a default that the user did not ask for."""
        config_file = b"""
            [schedular]
            [gui]
            unknown_to_the_scheduler = 1

            [scheduler]
            bind-address = "tcp://127.0.0.1:1"
            object_storage_address = "tcp://127.0.0.1:2"
            worker_timeout_second = 600
            protected = true
            something_else = 1
            type = "scheduler"

            [scheduler.logging_config]
            logging-pahts = "/dev/stdout"
            logging_level = "INFO"
            """
        with (
            patch("sys.argv", ["scaler_scheduler", "--config", "file"]),
            patch("builtins.open", mock_open(read_data=config_file)),
            contextlib.redirect_stderr(io.StringIO()) as stderr,
        ):
            SchedulerConfig.parse("scaler_scheduler", "scheduler")

        self.assertEqual(
            stderr.getvalue().splitlines(),
            [
                "warning: ignoring unknown config section [schedular], did you mean scheduler?",
                "warning: ignoring unknown config key worker_timeout_second in [scheduler],"
                " did you mean worker_timeout_seconds?",
                "warning: ignoring unknown config key something_else in [scheduler]",
                "warning: ignoring unknown config key type in [scheduler]",
                "warning: ignoring unknown config key logging-pahts in [scheduler.logging_config],"
                " did you mean logging_paths?",
            ],
        )

    def test_a_table_given_a_value_is_named(self) -> None:
        """A plain value where a table belongs is ignored, so the warning says that it must be a table."""
        config_file = b"""
            [scheduler]
            bind-address = "tcp://127.0.0.1:1"
            object_storage_address = "tcp://127.0.0.1:2"
            logging_config = "debug"
            """
        with (
            patch("sys.argv", ["scaler_scheduler", "--config", "file"]),
            patch("builtins.open", mock_open(read_data=config_file)),
            contextlib.redirect_stderr(io.StringIO()) as stderr,
        ):
            SchedulerConfig.parse("scaler_scheduler", "scheduler")

        self.assertEqual(
            stderr.getvalue(), "warning: ignoring config key logging_config in [scheduler], which must be a table\n"
        )

    @patch("sys.argv", ["script", "--outer", "0", "--inner", "1"])
    def test_config_class_field(self) -> None:
        @dataclasses.dataclass
        class InnerConfig(ConfigClass):
            inner: int

        @dataclasses.dataclass
        class OuterConfig(ConfigClass):
            outer: int

            # nested
            inner_config: InnerConfig

        config = OuterConfig.parse(program_name="outer", section="the outer config")

        self.assertEqual(config.outer, 0)
        self.assertEqual(config.inner_config.inner, 1)

    @patch("sys.argv", ["script", "--color", "RED"])
    def test_enum_field(self) -> None:
        class Color(Enum):
            RED = "red"
            GREEN = "green"
            BLUE = "blue"

        @dataclasses.dataclass
        class MyConfig(ConfigClass):
            color: Color

        config = MyConfig.parse(program_name="script", section="script")

        self.assertEqual(config.color, Color.RED)

    @patch("sys.argv", ["script", "--config", "file"])
    @patch(
        "builtins.open",
        mock_open(
            read_data=b"""
            [my_config]
            my_int = 10
            my-other-int = 20
            """
        ),
    )
    def test_underscore_toml_parsing(self) -> None:
        @dataclasses.dataclass
        class MyConfigClass(ConfigClass):
            my_int: int
            my_other_int: int

        config = MyConfigClass.parse("test underscore", "my_config")
        self.assertEqual(config.my_int, 10)
        self.assertEqual(config.my_other_int, 20)

    @patch("sys.argv", ["script", "--config", "file"])
    @patch(
        "builtins.open",
        mock_open(
            read_data=b"""
            [my_config]
            color = "RED"
            """
        ),
    )
    def test_enum_from_toml(self) -> None:
        """Enum fields loaded from TOML should be converted to the enum type, not left as strings."""

        class Color(Enum):
            RED = "red"
            GREEN = "green"
            BLUE = "blue"

        @dataclasses.dataclass
        class MyConfigClass(ConfigClass):
            color: Color

        config = MyConfigClass.parse("test enum toml", "my_config")
        self.assertEqual(config.color, Color.RED)
        self.assertIsInstance(config.color, Color)

    @patch("sys.argv", ["script", "--config", "file"])
    @patch(
        "builtins.open",
        mock_open(
            read_data=b"""
            [my_config]
            my_value = "hello"
            """
        ),
    )
    def test_config_type_from_toml(self) -> None:
        """ConfigType fields loaded from TOML should be converted via from_string(), not left as strings."""

        class MyConfigType(ConfigType):
            def __init__(self, value: str) -> None:
                self.value = value

            @classmethod
            def from_string(cls, value: str) -> "MyConfigType":
                return cls(value.upper())

            def __eq__(self, other: object) -> bool:
                return isinstance(other, MyConfigType) and self.value == other.value

            def __str__(self) -> str:
                return self.value

        @dataclasses.dataclass
        class MyConfigClass(ConfigClass):
            my_value: MyConfigType

        config = MyConfigClass.parse("test config_type toml", "my_config")
        self.assertIsInstance(config.my_value, MyConfigType)
        self.assertEqual(config.my_value, MyConfigType("HELLO"))


class TestPreloadCLIArgument(unittest.TestCase):
    """Tests that --preload is properly exposed as a CLI argument on worker manager configs."""

    def test_native_worker_manager_config_has_preload_argument(self) -> None:
        parser = MockArgParser()
        NativeWorkerManagerConfig.configure_parser(parser)  # type: ignore[arg-type]

        preload_args = [a for a in parser.args if "--preload" in a[0]]
        self.assertEqual(len(preload_args), 1)

        args, kwargs = preload_args[0]
        self.assertIn("--preload", args)
        self.assertEqual(kwargs["dest"], "preload")
        self.assertEqual(kwargs["required"], False)
        self.assertEqual(kwargs["default"], None)
        self.assertIn("help", kwargs)

    def test_ecs_worker_manager_config_has_preload_argument(self) -> None:
        parser = MockArgParser()
        ECSWorkerManagerConfig.configure_parser(parser)  # type: ignore[arg-type]

        preload_args = [a for a in parser.args if "--preload" in a[0]]
        self.assertEqual(len(preload_args), 1)

        args, kwargs = preload_args[0]
        self.assertIn("--preload", args)
        self.assertEqual(kwargs["dest"], "preload")
        self.assertEqual(kwargs["required"], False)
        self.assertEqual(kwargs["default"], None)
        self.assertIn("help", kwargs)

    @patch(
        "sys.argv",
        [
            "script",
            "tcp://127.0.0.1:8516",
            "--worker-manager-id",
            "test_wm",
            "--preload",
            "mypackage.init:setup('production')",
        ],
    )
    def test_native_worker_manager_config_parses_preload(self) -> None:
        config = NativeWorkerManagerConfig.parse("test", "native_worker_manager")
        self.assertEqual(config.worker_config.preload, "mypackage.init:setup('production')")

    @patch("sys.argv", ["script", "tcp://127.0.0.1:8516", "--worker-manager-id", "test_wm"])
    def test_native_worker_manager_config_preload_defaults_to_none(self) -> None:
        config = NativeWorkerManagerConfig.parse("test", "native_worker_manager")
        self.assertIsNone(config.worker_config.preload)
