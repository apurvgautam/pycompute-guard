"""Verify the optional transport requirements in the built wheel."""

from email.parser import BytesParser
import os
from pathlib import Path
import subprocess
import sys
import venv
import zipfile

from packaging.requirements import Requirement
import pytest


ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture(scope="module")
def wheel(tmp_path_factory: pytest.TempPathFactory) -> Path:
    output = tmp_path_factory.mktemp("shared-extras-wheel")
    subprocess.run(
        [sys.executable, "-m", "build", "--wheel", "--outdir", str(output)],
        cwd=ROOT, check=True, timeout=240,
    )
    (artifact,) = output.glob("*.whl")
    return artifact


def test_wheel_extra_requirements(wheel: Path) -> None:
    with zipfile.ZipFile(wheel) as archive:
        (name,) = (name for name in archive.namelist() if name.endswith(".dist-info/METADATA"))
        metadata = BytesParser().parsebytes(archive.read(name))
    assert metadata["Version"] == "0.5.0"
    assert {"shared", "coordinator"} <= set(metadata.get_all("Provides-Extra", []))
    requirements = [Requirement(value) for value in metadata.get_all("Requires-Dist", [])]

    def selected(extra: str) -> dict[str, str]:
        return {
            requirement.name: str(requirement.specifier)
            for requirement in requirements
            if requirement.marker is None or requirement.marker.evaluate({"extra": extra})
        }

    assert selected("") == {}
    assert selected("shared") == {"httpx": "<0.29,>=0.28"}
    assert selected("coordinator") == {"h11": "<0.17,>=0.16", "httpx": "<0.29,>=0.28"}
    assert selected("prometheus") == {"prometheus-client": "<1,>=0.25"}
    assert selected("dev")["httpx"] == "<0.29,>=0.28"


def test_base_wheel_has_no_transport_dependencies(wheel: Path, tmp_path: Path) -> None:
    environment = tmp_path / "env"
    venv.EnvBuilder(with_pip=True).create(environment)
    python = environment / ("Scripts/python.exe" if os.name == "nt" else "bin/python")
    env = os.environ.copy()
    env.pop("PYTHONPATH", None)
    env.pop("PYTHONHOME", None)
    subprocess.run(
        [str(python), "-m", "pip", "install", "--no-index", str(wheel)],
        cwd=tmp_path, env=env, check=True, timeout=240,
    )
    subprocess.run(
        [str(python), "-I", "-c",
         "import importlib.util; import pycompute_guard; "
         "assert importlib.util.find_spec('httpx') is None; "
         "assert importlib.util.find_spec('h11') is None"],
        cwd=tmp_path, env=env, check=True, timeout=30,
    )


@pytest.mark.parametrize("extra", ["shared", "coordinator"])
@pytest.mark.parametrize("httpx_mode", ["minimum", "latest"])
def test_transport_extra_clean_install(
    wheel: Path, tmp_path: Path, extra: str, httpx_mode: str,
) -> None:
    environment = tmp_path / "env"
    venv.EnvBuilder(with_pip=True).create(environment)
    bin_dir = environment / ("Scripts" if os.name == "nt" else "bin")
    python = bin_dir / ("python.exe" if os.name == "nt" else "python")
    cli = bin_dir / ("pycompute-guard.exe" if os.name == "nt" else "pycompute-guard")
    env = os.environ.copy()
    env.pop("PYTHONPATH", None)
    env.pop("PYTHONHOME", None)

    def run(*args: str) -> str:
        return subprocess.run(
            args, cwd=tmp_path, env=env, check=True, timeout=240,
            text=True, stdout=subprocess.PIPE,
        ).stdout

    requirements = [f"{wheel}[{extra}]"]
    if httpx_mode == "minimum":
        requirements.append("httpx==0.28.0")
    # The latest case lets pip resolve the latest supported release under
    # the wheel's own constraints, rather than pinning a moving version.
    run(str(python), "-m", "pip", "install", "--disable-pip-version-check", *requirements)
    run(str(python), "-m", "pip", "check")
    output = run(
        str(python), "-I", "-c", """
import importlib.metadata as metadata
import importlib.util
from pathlib import Path
import sys

import pycompute_guard
from pycompute_guard import ComputeGuard, SharedConfig
from pycompute_guard._coordinator_client import CoordinatorClient

assert Path(pycompute_guard.__file__).resolve().is_relative_to(sys.prefix)
assert ComputeGuard().shared is None
assert importlib.util.find_spec("fastapi") is None
assert "fastapi" not in sys.modules
if sys.argv[1] == "coordinator":
    import h11
    from pycompute_guard._coordinator_service import run_coordinator_service
    print("h11:", metadata.version("h11"))
print("HTTPX:", metadata.version("httpx"))
""", extra,
    )
    print(output, end="")
    versions = dict(line.split(": ", 1) for line in output.splitlines())
    assert Requirement("httpx>=0.28,<0.29").specifier.contains(versions["HTTPX"])
    if httpx_mode == "minimum":
        assert versions["HTTPX"] == "0.28.0"
    if extra == "coordinator":
        assert Requirement("h11>=0.16,<0.17").specifier.contains(versions["h11"])

    for entry in ([str(cli)], [str(python), "-I", "-m", "pycompute_guard"]):
        help_text = run(*entry, "coordinator", "--help")
        assert all(command in help_text for command in (
            "bootstrap", "serve", "status", "projects", "fence", "recover",
        ))
        for command in ("serve", "status"):
            assert "usage:" in run(*entry, "coordinator", command, "--help").lower()
