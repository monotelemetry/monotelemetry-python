import doctest
import inspect
import pkgutil
import sys
from importlib import import_module

import monotelemetry


def public_modules():
    yield monotelemetry
    for module in pkgutil.walk_packages(monotelemetry.__path__, monotelemetry.__name__ + "."):
        if any(part.startswith("_") for part in module.name.split(".")):
            continue
        if module.name == "monotelemetry.scopedb" and sys.version_info < (3, 11):
            continue
        yield import_module(module.name)


def public_members(module):
    for name in getattr(module, "__all__", vars(module)):
        if name.startswith("_"):
            continue
        value = getattr(module, name)
        if not (inspect.isfunction(value) or inspect.isclass(value)):
            continue
        if not hasattr(module, "__all__") and value.__module__ != module.__name__:
            continue
        yield value
        if inspect.isclass(value):
            for key, member in inspect.getmembers(value):
                if key.startswith("_") and key not in {
                    "__init__",
                    "__call__",
                    "__enter__",
                    "__exit__",
                }:
                    continue
                if isinstance(member, property):
                    member = member.fget
                if (inspect.ismethod(member) or inspect.isfunction(member)) and (
                    member.__module__ or ""
                ).startswith("monotelemetry."):
                    yield member


def main():
    runner = doctest.DocTestRunner()
    parser = doctest.DocTestParser()
    seen = set()
    errors = []
    for module in public_modules():
        if not module.__doc__:
            errors.append(f"{module.__name__} needs a module docstring")
        for member in public_members(module):
            if member in seen:
                continue
            seen.add(member)
            name = f"{member.__module__}.{member.__qualname__}"
            if not member.__doc__:
                errors.append(f"{name} needs a docstring")
                continue
            source = inspect.unwrap(member)
            test = parser.get_doctest(
                inspect.cleandoc(member.__doc__),
                {},
                name,
                inspect.getfile(source),
                inspect.getsourcelines(source)[1],
            )
            if not inspect.isclass(member) and not test.examples:
                errors.append(f"{name} needs an example")
            runner.run(test)
    for error in errors:
        print(error, file=sys.stderr)
    result = runner.summarize()
    if result.failed or errors:
        sys.exit(1)
    print(f"Checked {len(seen)} public APIs and ran {result.attempted} doctest statements.")


if __name__ == "__main__":
    main()
