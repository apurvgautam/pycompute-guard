"""Exercise the actual wheel independently of source and development tools."""

import os
from pathlib import Path
import subprocess
import sys
import venv
import zipfile

import pytest


ROOT = Path(__file__).resolve().parents[2]


def run(*args: str, cwd: Path) -> None:
    env = os.environ.copy()
    env.pop("PYTHONPATH", None)
    env.pop("PYTHONHOME", None)
    subprocess.run(args, cwd=cwd, env=env, check=True, timeout=240)


@pytest.fixture(scope="module")
def wheel(tmp_path_factory: pytest.TempPathFactory) -> Path:
    output = tmp_path_factory.mktemp("wheel")
    run(sys.executable, "-m", "build", "--wheel", "--outdir", str(output), cwd=ROOT)
    (artifact,) = output.glob("*.whl")
    return artifact


def test_wheel_contents(wheel: Path) -> None:
    with zipfile.ZipFile(wheel) as archive:
        names = archive.namelist()
    assert "pycompute_guard/__init__.py" in names
    assert "pycompute_guard/py.typed" in names
    assert any(name.endswith(".dist-info/licenses/LICENSE") for name in names)
    assert not any(name.startswith(("tests/", "docs/", "examples/")) for name in names)


@pytest.mark.parametrize("extra", ["base", "minimum", "latest"])
def test_clean_install(wheel: Path, tmp_path: Path, extra: str) -> None:
    environment = tmp_path / "env"
    venv.EnvBuilder(with_pip=True).create(environment)
    python = environment / ("Scripts/python.exe" if os.name == "nt" else "bin/python")
    requirements = [str(wheel)]
    if extra != "base":
        requirements = [f"{wheel}[fastapi]"]
        if extra == "minimum":
            requirements.append("fastapi==0.165.0")
    run(str(python), "-m", "pip", "install", "--disable-pip-version-check", *requirements, cwd=tmp_path)
    run(str(python), "-m", "pip", "check", cwd=tmp_path)
    run(
        str(python),
        "-I",
        "-c",
        """
import importlib.metadata as metadata
import importlib.util
import pathlib
import sys
import pycompute_guard

assert "fastapi" not in sys.modules

assert pathlib.Path(pycompute_guard.__file__).resolve().is_relative_to(sys.prefix)
dist = metadata.distribution("pycompute-guard")
assert dist.version == "0.1.0.dev0"
assert "fastapi" in dist.metadata.get_all("Provides-Extra")
assert all("extra ==" in requirement for requirement in dist.requires or [])
assert pathlib.Path(pycompute_guard.__file__).with_name("py.typed").is_file()
mode = sys.argv[1]
if mode == "base":
    assert importlib.util.find_spec("fastapi") is None
else:
    import fastapi
    print("FastAPI:", fastapi.__version__)
    if mode == "minimum":
        assert fastapi.__version__ == "0.165.0"
""",
        extra,
        cwd=tmp_path,
    )
    run(str(python), "-m", "pip", "list", cwd=tmp_path)
