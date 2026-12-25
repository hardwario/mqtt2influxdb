"""Expression parsing utilities for mqtt2influxdb."""

import re
from functools import lru_cache

import jsonpath_ng
import py_expression_eval


class ExpressionError(ValueError):
    """Error parsing mathematical expression."""

    pass


# Regex to match array bracket notation like [0], [1], etc.
BRACKET_REGEX = re.compile(r"\[(\d+)\]")

# Regex to match a JSONPath inside an expression, like $.payload.temp_c or $.topic[1]
JSONPATH_REGEX = re.compile(r"\$(?:\.\w+|\[\d+\])+")

# Swaps "." and "_", so an underscore in a field name is not taken for a separator.
# The expression parser accepts both characters in variable names.
SWAP_SEPARATORS = str.maketrans("._", "_.")


# Parsing is slow and the paths come from the configuration, so parse each path once
parse_jsonpath = lru_cache(maxsize=None)(jsonpath_ng.parse)


def jsonpath_to_variable(path: str) -> str:
    """Convert JSONPath ($.) to valid expression variable (JSON__).

    Handles array bracket notation by converting [n] to _n_.
    Example: $.topic[1] -> JSON__topic_1_, $.payload.temp_c -> JSON__payload_temp.c

    Args:
        path: JSONPath expression starting with $.

    Returns:
        Valid expression variable name.
    """
    result = path.translate(SWAP_SEPARATORS)
    # Convert brackets [n] to _n_ to avoid parser confusion
    result = BRACKET_REGEX.sub(r"_\1_", result)
    return result.replace("$", "JSON_")


def variable_to_jsonpath(var) -> str:
    """Convert expression variable back to JSONPath.

    Reverses the conversion done by jsonpath_to_variable.
    Example: JSON__topic_1_ -> $.topic[1]

    Args:
        var: Expression variable (either string or object with .var attribute).

    Returns:
        JSONPath expression starting with $.
    """
    name = var.var if hasattr(var, "var") else str(var)
    result = name.replace("JSON_", "$", 1).translate(SWAP_SEPARATORS)
    # Then convert back _n_ patterns to [n] (now they are .n.)
    result = re.sub(r"\.(\d+)\.", r"[\1]", result)
    return result


@lru_cache(maxsize=None)
def parse_expression(text: str) -> py_expression_eval.Expression:
    """Parse expression string into evaluable expression.

    Args:
        text: Expression string, optionally starting with =.

    Returns:
        Parsed expression object.

    Raises:
        ExpressionError: If expression cannot be parsed.
    """
    try:
        # Remove leading = sign
        text = text.lstrip("=").strip()
        # Convert only the JSONPaths, to keep decimal numbers like 1.8 intact
        text_with_variables = JSONPATH_REGEX.sub(
            lambda match: jsonpath_to_variable(match.group()), text
        )
        return py_expression_eval.Parser().parse(text_with_variables)
    except Exception as e:
        raise ExpressionError(f"Invalid expression: {text}") from e
