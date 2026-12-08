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
    assert metadata["Version"] == "0.1.0"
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
