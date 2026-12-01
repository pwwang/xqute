"""Check documented plugin implementations against their hook specifications."""

from __future__ import annotations

import ast
import inspect
import re
from pathlib import Path

from xqute import plugin


ROOT = Path(__file__).resolve().parents[1]
CODE_BLOCK = re.compile(r"(?ms)^```[^\n]*\n(.*?)^```[ \t]*$")


def test_documented_plugin_signatures():
    errors = []
    checked = 0
    for path in [ROOT / "README.md", *sorted((ROOT / "docs").glob("*.md"))]:
        text = path.read_text(encoding="utf-8")
        for block in CODE_BLOCK.finditer(text):
            if not re.search(r"@(?:pm|plugin)\.impl\b", block[1]):
                continue
            tree = ast.parse(block[1], filename=str(path))
            for function in ast.walk(tree):
                if not isinstance(function, (ast.FunctionDef, ast.AsyncFunctionDef)):
                    continue
                decorators = [
                    decorator.func if isinstance(decorator, ast.Call) else decorator
                    for decorator in function.decorator_list
                ]
                if not any(
                    isinstance(decorator, ast.Attribute)
                    and decorator.attr == "impl"
                    and isinstance(decorator.value, ast.Name)
                    and decorator.value.id in {"pm", "plugin"}
                    for decorator in decorators
                ):
                    continue
                checked += 1
                line = text.count("\n", 0, block.start(1)) + function.lineno
                location = f"{path.relative_to(ROOT)}:{line}"
                spec = plugin.hooks._specs.get(function.name)
                if spec is None:
                    errors.append(f"{location}: unknown hook {function.name}")
                    continue
                args = function.args
                actual = [arg.arg for arg in args.posonlyargs + args.args]
                if args.vararg:
                    actual.append(args.vararg.arg)
                actual.extend(arg.arg for arg in args.kwonlyargs)
                if args.kwarg:
                    actual.append(args.kwarg.arg)
                expected = list(inspect.signature(spec.spec).parameters)
                if actual != expected:
                    errors.append(
                        f"{location}: {function.name}: "
                        f"expected {expected}, got {actual}"
                    )
    assert checked, "No documented plugin implementations were checked"
    assert not errors, "\n" + "\n".join(errors)
