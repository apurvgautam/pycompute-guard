"""Exercise built distribution artifacts independently of the source checkout."""

import os
from pathlib import Path
import subprocess
import sys
import tarfile
import venv
import zipfile

import pytest


ROOT = Path(__file__).resolve().parents[2]
DJANGO_EXAMPLE_FILES = {
    "examples/django_asgi/README.md",
    "examples/django_asgi/app.py",
    "examples/django_asgi/requirements.txt",
    "examples/django_asgi/settings.py",
    "examples/django_asgi/views.py",
}
FLASK_EXAMPLE_FILES = {
    "examples/flask_wsgi/README.md",
    "examples/flask_wsgi/app.py",
    "examples/flask_wsgi/requirements.txt",
    "examples/flask_wsgi/server.py",
}


def run(*args: str, cwd: Path) -> None:
    env = os.environ.copy()
    env.pop("PYTHONPATH", None)
    env.pop("PYTHONHOME", None)
    subprocess.run(args, cwd=cwd, env=env, check=True, timeout=240)


@pytest.fixture(scope="module")
def distribution(tmp_path_factory: pytest.TempPathFactory) -> Path:
    output = tmp_path_factory.mktemp("distribution")
    # By default build creates an sdist, then builds the wheel from that sdist.
    run(sys.executable, "-m", "build", "--outdir", str(output), cwd=ROOT)
    return output


@pytest.fixture(scope="module")
def wheel(distribution: Path) -> Path:
    (artifact,) = distribution.glob("*.whl")
    return artifact


def test_sdist_contents(distribution: Path) -> None:
    from email.parser import BytesParser

    (artifact,) = distribution.glob("*.tar.gz")
    with tarfile.open(artifact, "r:gz") as archive:
        names = {
            Path(*Path(member.name).parts[1:]).as_posix(): member
            for member in archive.getmembers() if member.isfile()
        }
        required = {
            "LICENSE", "README.md", "MANIFEST.in", "pyproject.toml",
            "CHANGELOG.md", "CONTRIBUTING.md", "SECURITY.md",
            "examples/standalone.py", "examples/fastapi_app.py",
            "docs/fastapi.md", "docs/design/03-execution.md",
            "docs/observability.md", "docs/design/11-observability.md",
            "src/pycompute_guard/__init__.py", "src/pycompute_guard/py.typed",
            "PKG-INFO",
        }
        assert required | DJANGO_EXAMPLE_FILES | FLASK_EXAMPLE_FILES <= names.keys()
        assert not any(name.startswith(("tests/", "benchmarks/", ".git/")) for name in names)
        assert "CHECKLIST.md" not in names
        assert "docs/release-readiness.md" not in names
        assert not any(name.endswith((".pyc", ".pyo", ".DS_Store")) for name in names)

        license_file = archive.extractfile(names["LICENSE"])
        package_info = archive.extractfile(names["PKG-INFO"])
        assert license_file is not None and package_info is not None
        assert license_file.read() == (ROOT / "LICENSE").read_bytes()
        meta = BytesParser().parsebytes(package_info.read())
        assert meta["Version"] == "0.5.0"
        assert meta["License-Expression"] == "MIT"
        assert meta["License-File"] == "LICENSE"
        assert meta["Requires-Python"] == ">=3.11"


def test_wheel_contents(wheel: Path) -> None:
    from email.parser import BytesParser

    with zipfile.ZipFile(wheel) as archive:
        names = archive.namelist()
        (license_name,) = [name for name in names if name.endswith(".dist-info/licenses/LICENSE")]
        (metadata_name,) = [name for name in names if name.endswith(".dist-info/METADATA")]
        assert archive.read(license_name) == (ROOT / "LICENSE").read_bytes()
        meta = BytesParser().parsebytes(archive.read(metadata_name))
        assert meta["Version"] == "0.5.0"
        assert meta["License-Expression"] == "MIT"
        assert meta["Requires-Python"] == ">=3.11"
    assert "pycompute_guard/__init__.py" in names
    assert "pycompute_guard/py.typed" in names
    assert "pycompute_guard/fastapi.py" in names
    assert "pycompute_guard/prometheus.py" in names
    assert any(name.endswith(".dist-info/licenses/LICENSE") for name in names)
    assert not any(name.startswith(("tests/", "docs/", "examples/", "benchmarks/")) for name in names)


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
assert dist.version == "0.5.0"
assert "fastapi" in dist.metadata.get_all("Provides-Extra")
assert all("extra ==" in requirement for requirement in dist.requires or [])
assert pathlib.Path(pycompute_guard.__file__).with_name("py.typed").is_file()
mode = sys.argv[1]
if mode == "base":
    assert importlib.util.find_spec("fastapi") is None
    try:
        import pycompute_guard.fastapi
    except ImportError as exc:
        assert "pycompute-guard[fastapi]" in str(exc)
    else:
        raise AssertionError("adapter import unexpectedly succeeded")
else:
    import fastapi
    from pycompute_guard.fastapi import FastAPIAdapter
    guard = pycompute_guard.ComputeGuard()
    FastAPIAdapter(guard)
    assert guard.state == "new"
    print("FastAPI:", fastapi.__version__)
    if mode == "minimum":
        assert fastapi.__version__ == "0.165.0"
""",
        extra,
        cwd=tmp_path,
    )
    run(str(python), "-m", "pip", "list", cwd=tmp_path)
    if extra == "base":
        # Copy the standalone source example outside the checkout so the
        # generated worker imports the installed package, not repo source.
        example = tmp_path / "standalone.py"
        example.write_bytes((ROOT / "examples" / "standalone.py").read_bytes())
        env = os.environ.copy()
        env.pop("PYTHONPATH", None)
        env.pop("PYTHONHOME", None)
        result = subprocess.run(
            [str(python), str(example)], cwd=tmp_path, env=env,
            capture_output=True, text=True, check=True, timeout=30,
        )
        assert result.stdout.splitlines() == ["333383335000", "332833500"]


def test_cli_clean_wheel(wheel: Path, tmp_path: Path) -> None:
    """Both entry points work in a base-only installation, outside the source tree."""
    import json

    environment = tmp_path / "env"
    venv.EnvBuilder(with_pip=True).create(environment)
    bin_dir = environment / ("Scripts" if os.name == "nt" else "bin")
    python = bin_dir / ("python.exe" if os.name == "nt" else "python")
    cli = bin_dir / ("pycompute-guard.exe" if os.name == "nt" else "pycompute-guard")
    run(str(python), "-m", "pip", "install", "--no-deps", str(wheel), cwd=tmp_path)
    env = os.environ.copy()
    env.pop("PYTHONPATH", None)
    env.pop("PYTHONHOME", None)
    for entry in ([str(cli)], [str(python), "-m", "pycompute_guard"]):
        for command in ("inspect", "config", "doctor"):
            result = subprocess.run([*entry, command, "--json"], cwd=tmp_path, env=env,
                                    capture_output=True, text=True, check=True, timeout=30)
            assert not result.stderr
            assert json.loads(result.stdout)["status"] == "ok"
        result = subprocess.run([*entry, "--version"], cwd=tmp_path, env=env,
                                capture_output=True, text=True, check=True, timeout=30)
        assert result.stdout.strip() == "pycompute-guard 0.5.0"
    run(str(python), "-I", "-c",
        "import sys; from pycompute_guard.cli import main; "
        "assert main(['inspect', '--json']) == 0; assert 'fastapi' not in sys.modules",
        cwd=tmp_path)


@pytest.mark.parametrize("suffix", ["*.whl", "*.tar.gz"])
@pytest.mark.parametrize("enabled", [False, True])
def test_prometheus_install(
    distribution: Path, tmp_path: Path, suffix: str, enabled: bool,
) -> None:
    (artifact,) = distribution.glob(suffix)
    environment = tmp_path / "env"
    venv.EnvBuilder(with_pip=True).create(environment)
    python = environment / ("Scripts/python.exe" if os.name == "nt" else "bin/python")
    requirement = f"{artifact}[prometheus]" if enabled else str(artifact)
    run(str(python), "-m", "pip", "install", "--disable-pip-version-check", requirement, cwd=tmp_path)
    run(str(python), "-m", "pip", "check", cwd=tmp_path)
    run(
        str(python), "-I", "-c", """
import asyncio
from importlib import metadata, util
from pathlib import Path
import sys

from pycompute_guard import ComputeGuard, GuardConfig
from pycompute_guard.cli import main
import pycompute_guard

assert Path(pycompute_guard.__file__).resolve().is_relative_to(sys.prefix)
assert "prometheus" in metadata.metadata("pycompute-guard").get_all("Provides-Extra")
assert util.find_spec("httpx") is None
assert main(["inspect", "--json"]) == 0
assert ComputeGuard().state == "new"
assert "prometheus_client" not in sys.modules
if sys.argv[1] == "False":
    assert util.find_spec("prometheus_client") is None
    try:
        import pycompute_guard.prometheus
    except ImportError as exc:
        assert "pycompute-guard[prometheus]" in str(exc)
    else:
        raise AssertionError("integration import unexpectedly succeeded")
else:
    from prometheus_client import CollectorRegistry, generate_latest
    from pycompute_guard.prometheus import CoordinatorCollector, GuardCollector

    registry = CollectorRegistry()
    guard = ComputeGuard(GuardConfig(max_workers=1, max_queue=1), telemetry=GuardCollector(registry))
    assert guard.state == "new"
    assert b"pycompute_guard_metrics_valid 1" in generate_latest(registry)

    async def exercise():
        async with guard:
            assert await guard.run(abs, -3) == 3

    asyncio.run(exercise())
    assert b'pycompute_guard_calls_total{mode="standalone",outcome="success"} 1' in generate_latest(registry)
    assert b'pycompute_guard_local_reservations{mode="standalone",state="charged"} 0' in generate_latest(registry)
""", str(enabled), cwd=tmp_path,
    )


def install_example(distribution: Path, tmp_path: Path, suffix: str, files: set[str]) -> Path:
    (sdist,) = distribution.glob("*.tar.gz")
    with tarfile.open(sdist, "r:gz") as archive:
        for path in files:
            member = archive.extractfile(f"{sdist.name.removesuffix('.tar.gz')}/{path}")
            assert member is not None
            destination = tmp_path / path
            destination.parent.mkdir(parents=True, exist_ok=True)
            destination.write_bytes(member.read())

    (artifact,) = distribution.glob(suffix)
    environment = tmp_path / "env"
    venv.EnvBuilder(with_pip=True).create(environment)
    python = environment / ("Scripts/python.exe" if os.name == "nt" else "bin/python")
    run(str(python), "-m", "pip", "install", "--disable-pip-version-check", str(artifact), cwd=tmp_path)
    return python


@pytest.mark.parametrize("suffix", ["*.whl", "*.tar.gz"])
def test_installed_django_example(distribution: Path, tmp_path: Path, suffix: str) -> None:
    """Run the source-distributed recipe against each installed archive."""
    python = install_example(distribution, tmp_path, suffix, DJANGO_EXAMPLE_FILES)
    run(
        str(python), "-I", "-c",
        'from importlib.util import find_spec; import pycompute_guard; assert find_spec("django") is None',
        cwd=tmp_path,
    )
    run(str(python), "-m", "pip", "install", "--disable-pip-version-check", "-r",
        "examples/django_asgi/requirements.txt", cwd=tmp_path)
    run(str(python), "-m", "pip", "check", cwd=tmp_path)
    smoke = tmp_path / "django_smoke.py"
    smoke.write_text(
        """
import asyncio
from http.client import HTTPConnection
import json
from pathlib import Path
import socket
import sys

import django
import pycompute_guard
import uvicorn

from examples.django_asgi.app import app


def submit(host, port):
    conn = HTTPConnection(host, port, timeout=10)
    try:
        conn.request("POST", "/compute", b'{"n":4}', {"Content-Type": "application/json"})
        response = conn.getresponse()
        return response.status, json.load(response)
    finally:
        conn.close()


async def main():
    assert Path(pycompute_guard.__file__).resolve().is_relative_to(Path(sys.prefix))
    assert django.get_version() == "5.2.20"
    assert uvicorn.__version__ == "0.58.0"
    server = uvicorn.Server(uvicorn.Config(
        app, lifespan="on", http="h11", ws="none", access_log=False, log_level="critical",
    ))
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen()
        host, port = listener.getsockname()
        serving = asyncio.create_task(server.serve(sockets=[listener]))
        try:
            async with asyncio.timeout(15):
                while not server.started:
                    if serving.done():
                        raise RuntimeError("Server exited during startup")
                    await asyncio.sleep(.01)
                status, result = await asyncio.to_thread(submit, host, port)
                assert status == 200
                assert result == {"result": 14}
        finally:
            server.should_exit = True
            await asyncio.wait_for(serving, 15)
    assert app.guard is None


if __name__ == "__main__":
    asyncio.run(main())
""",
        encoding="utf-8",
    )
    run(str(python), "-E", "-s", str(smoke), cwd=tmp_path)


@pytest.mark.parametrize("suffix", ["*.whl", "*.tar.gz"])
def test_installed_flask_example(distribution: Path, tmp_path: Path, suffix: str) -> None:
    """Run the source-distributed launcher against each installed archive."""
    python = install_example(distribution, tmp_path, suffix, FLASK_EXAMPLE_FILES)
    run(str(python), "-I", "-c", """
from importlib.util import find_spec
from pathlib import Path
import sys
import pycompute_guard

assert Path(pycompute_guard.__file__).resolve().is_relative_to(sys.prefix)
assert find_spec("flask") is None
assert find_spec("waitress") is None
""", cwd=tmp_path)
    run(str(python), "-m", "pip", "install", "--disable-pip-version-check", "-r",
        "examples/flask_wsgi/requirements.txt", cwd=tmp_path)
    run(str(python), "-m", "pip", "check", cwd=tmp_path)
    smoke = tmp_path / "flask_smoke.py"
    smoke.write_text(
        """
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import redirect_stdout
from http.client import HTTPConnection
from importlib.metadata import version
import json
import multiprocessing
from pathlib import Path
import runpy
import signal
import sys

import pycompute_guard


class StartupOutput:
    def __init__(self, ready):
        self.ready = ready

    def write(self, text):
        if text.startswith("Serving on http://127.0.0.1:"):
            self.ready.set_result(int(text.rsplit(":", 1)[1]))
        return sys.__stdout__.write(text)

    def flush(self):
        sys.__stdout__.flush()


def submit(ready):
    conn = HTTPConnection("127.0.0.1", ready.result(timeout=20), timeout=10)
    try:
        conn.request("POST", "/compute", b'{"n":4}', {"Content-Type": "application/json"})
        with conn.getresponse() as response:
            assert response.status == 200
            assert json.load(response) == {"result": 14}
    finally:
        conn.close()
        signal.raise_signal(signal.SIGINT)


def main():
    assert Path(pycompute_guard.__file__).resolve().is_relative_to(sys.prefix)
    assert version("Flask") == "3.1.3"
    assert version("Waitress") == "3.0.2"
    ready = Future()
    module = "examples.flask_wsgi.server"
    sys.argv = [module, "--port", "0"]
    with ThreadPoolExecutor(max_workers=1) as executor, redirect_stdout(StartupOutput(ready)):
        exchange = executor.submit(submit, ready)
        try:
            runpy.run_module(module, run_name="__main__", alter_sys=True)
        except SystemExit as result:
            assert result.code == 0
        else:
            raise AssertionError("Flask launcher did not exit")
        exchange.result(timeout=20)
    assert not multiprocessing.active_children()


if __name__ == "__main__":
    main()
""",
        encoding="utf-8",
    )
    run(str(python), "-E", "-s", str(smoke), cwd=tmp_path)
