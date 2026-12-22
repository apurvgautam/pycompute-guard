"""Source-only static examples; build from a dirty fixture, not the checkout."""

from email.parser import BytesParser
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tarfile
import venv
import zipfile

from packaging.requirements import Requirement
import pytest


ROOT = Path(__file__).resolve().parents[2]

# Independent expected inventory, including Dockerfile-specific ignore files
# and the offline hybrid check invoked by the guide.
STATIC_EXAMPLES = {
    "examples/standalone.py",
    "examples/fastapi_app.py",
    "examples/django_asgi/README.md",
    "examples/django_asgi/app.py",
    "examples/django_asgi/requirements.txt",
    "examples/django_asgi/settings.py",
    "examples/django_asgi/views.py",
    "examples/flask_wsgi/README.md",
    "examples/flask_wsgi/app.py",
    "examples/flask_wsgi/requirements.txt",
    "examples/flask_wsgi/server.py",
    "examples/shared_native/README.md",
    "examples/shared_native/app.py",
    "examples/shared_native/provision.py",
    "examples/shared_compose/README.md",
    "examples/shared_compose/Dockerfile",
    "examples/shared_compose/Dockerfile.dockerignore",
    "examples/shared_compose/app.py",
    "examples/shared_compose/compose.yaml",
    "examples/shared_compose/compose.limits.yaml",
    "examples/shared_compose/observe.py",
    "examples/shared_compose/provision.py",
    "examples/shared_compose/read_limits.py",
    "examples/shared_compose/verify_mounts.py",
    "examples/shared_hybrid/README.md",
    "examples/shared_hybrid/Dockerfile",
    "examples/shared_hybrid/Dockerfile.dockerignore",
    "examples/shared_hybrid/provision.py",
    "examples/shared_hybrid/smoke.py",
    "examples/shared_hybrid/test_smoke.py",
    "examples/shared_kubernetes/README.md",
    "examples/shared_kubernetes/pins.json",
    "examples/shared_kubernetes/render.py",
    "examples/shared_kubernetes/provision.py",
    "examples/shared_kubernetes/workload.py",
    "examples/shared_kubernetes/Dockerfile",
    "examples/shared_kubernetes/Dockerfile.dockerignore",
}
REQUIRED_DOCS = {
    "docs/shared.md",
    "docs/design/08-coordinator-state.md",
    "docs/design/08-coordinator-transport.md",
    "docs/design/08-coordinator-integration.md",
    "docs/design/09-shared-functional-release-scope.md",
    "docs/design/10-advanced-resource-sharing.md",
}
DIRTY_FILES = {
    "examples/unreviewed.py",
    "examples/django_asgi/unreviewed.py",
    "examples/flask_wsgi/unreviewed.py",
    "docs/unreviewed.md",
    "docs/design/unreviewed.md",
    "examples/shared_kubernetes/kubeconfig",
    "examples/shared_kubernetes/rendered/bundle.json",
    "examples/shared_kubernetes/evidence/report.json",
    "examples/shared_kubernetes/wheelhouse/private.whl",
    "examples/shared_kubernetes/fixture/state/owner.lock",
    "scripts/shared_kubernetes_evidence.py",
    *{
        f"examples/shared_{topology}/{name}"
        for topology in ("native", "compose", "hybrid", "kubernetes")
        for name in (
            "unreviewed.py", "unreviewed.md", ".env", "server.key",
            "fixture/config.json", "fixture/ca.pem", "fixture/slot.token",
            "fixture/state/ledger.sqlite3",
            "fixture/state/ledger.sqlite3-journal",
            "fixture/logs/app.log", "fixture/Dockerfile",
            "__pycache__/app.cpython-311.pyc",
        )
    },
}
SYNTHETIC_MARKER = b"synthetic-unreviewed-artifact-do-not-package"


def run(*args: str, cwd: Path) -> str:
    env = os.environ.copy()
    env.pop("PYTHONPATH", None)
    env.pop("PYTHONHOME", None)
    return subprocess.run(
        args, cwd=cwd, env=env, check=True, timeout=240,
        text=True, stdout=subprocess.PIPE,
    ).stdout


@pytest.fixture(scope="module")
def artifacts(tmp_path_factory: pytest.TempPathFactory) -> Path:
    sandbox = tmp_path_factory.mktemp("shared-example-artifact")
    stage = sandbox / "source"
    stage.mkdir()
    for name in (
        "LICENSE", "README.md", "CHANGELOG.md", "CONTRIBUTING.md",
        "SECURITY.md", "MANIFEST.in", "IMPLEMENTATION_PLAN.md", "pyproject.toml",
    ):
        shutil.copy2(ROOT / name, stage / name)
    for name in ("src", "examples", "docs"):
        shutil.copytree(
            ROOT / name, stage / name,
            ignore=shutil.ignore_patterns("__pycache__", "*.egg-info", "*.pyc"),
        )
    for name in DIRTY_FILES:
        path = stage / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(SYNTHETIC_MARKER)
    output = sandbox / "dist"
    # Wheel is built from the actual generated source archive. No Docker,
    # provisioning, credentials, live processes or state needed.
    run(sys.executable, "-m", "build", "--outdir", str(output), cwd=stage)
    return output


def test_exact_example_sdist_allowlist(artifacts: Path) -> None:
    (artifact,) = artifacts.glob("*.tar.gz")
    with tarfile.open(artifact, "r:gz") as archive:
        names = {
            Path(*Path(member.name).parts[1:]).as_posix(): member
            for member in archive.getmembers() if not member.isdir()
        }
        assert {name for name in names if name.startswith("examples/")} == STATIC_EXAMPLES
        assert REQUIRED_DOCS <= names.keys()
        assert DIRTY_FILES.isdisjoint(names)
        assert not any(name.startswith(("tests/", "benchmarks/", "scripts/")) for name in names)
        assert all(member.isfile() for member in names.values())
        for name in STATIC_EXAMPLES | REQUIRED_DOCS:
            file = archive.extractfile(names[name])
            assert file is not None
            assert file.read() == (ROOT / name).read_bytes()
        for member in names.values():
            file = archive.extractfile(member)
            assert file is not None
            assert SYNTHETIC_MARKER not in file.read()


def test_offline_kubernetes_render_from_sdist(artifacts: Path, tmp_path: Path) -> None:
    (artifact,) = artifacts.glob("*.tar.gz")
    example = tmp_path / "fixture"
    example.mkdir()
    with tarfile.open(artifact, "r:gz") as archive:
        for name in ("render.py", "pins.json"):
            member = archive.extractfile(
                f"{artifact.name.removesuffix('.tar.gz')}/examples/shared_kubernetes/{name}"
            )
            assert member is not None
            (example / name).write_bytes(member.read())

    output = json.loads(run(sys.executable, "-I", str(example / "render.py"), cwd=tmp_path))
    assert output["review_only"] is True
    assert "kind" not in output
    assert output["phases"]
    assert sorted(path.name for path in example.iterdir()) == ["pins.json", "render.py"]


def test_sdist_built_wheel_clean_metadata(artifacts: Path, tmp_path: Path) -> None:
    (wheel,) = artifacts.glob("*.whl")
    with zipfile.ZipFile(wheel) as archive:
        names = archive.namelist()
        assert not any(name.startswith(("docs/", "examples/", "tests/", "benchmarks/", "scripts/"))
                       for name in names)
        (metadata_name,) = [name for name in names if name.endswith(".dist-info/METADATA")]
        metadata = BytesParser().parsebytes(archive.read(metadata_name))

    environment = tmp_path / "env"
    venv.EnvBuilder(with_pip=True).create(environment)
    python = environment / ("Scripts/python.exe" if os.name == "nt" else "bin/python")
    run(str(python), "-m", "pip", "install", "--no-index", "--no-deps", str(wheel), cwd=tmp_path)
    run(str(python), "-m", "pip", "check", cwd=tmp_path)
    installed = json.loads(run(
        str(python), "-I", "-c", """
import importlib.metadata as metadata
import importlib.util
import json
from pathlib import Path
import sys
import pycompute_guard
from pycompute_guard import ComputeGuard, SharedConfig

assert Path(pycompute_guard.__file__).resolve().is_relative_to(sys.prefix)
assert Path(pycompute_guard.__file__).with_name("py.typed").is_file()
assert ComputeGuard().shared is None
assert importlib.util.find_spec("httpx") is None
assert importlib.util.find_spec("h11") is None
assert importlib.util.find_spec("fastapi") is None
assert importlib.util.find_spec("flask") is None
assert importlib.util.find_spec("waitress") is None
dist = metadata.distribution("pycompute-guard")
print(json.dumps({
    "version": dist.version,
    "extras": dist.metadata.get_all("Provides-Extra"),
    "requirements": dist.metadata.get_all("Requires-Dist"),
}))
""", cwd=tmp_path,
    ))
    assert installed["version"] == metadata["Version"] == "0.7.0"
    assert set(installed["extras"]) == set(metadata.get_all("Provides-Extra"))
    assert {"shared", "coordinator", "fastapi", "dev"} <= set(installed["extras"])
    assert set(installed["requirements"]) == set(metadata.get_all("Requires-Dist"))
    requirements = [Requirement(value) for value in installed["requirements"]]

    def selected(extra: str) -> dict[str, str]:
        return {
            requirement.name: str(requirement.specifier)
            for requirement in requirements
            if requirement.marker is None or requirement.marker.evaluate({"extra": extra})
        }

    assert selected("") == {}
    assert selected("shared") == {"httpx": "<0.29,>=0.28"}
    assert selected("coordinator") == {"h11": "<0.17,>=0.16", "httpx": "<0.29,>=0.28"}
    assert selected("fastapi") == {"fastapi": "<0.166,>=0.165"}
