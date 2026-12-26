"""Exercise the real collection hooks in a process with all cluster calls blocked."""

import os
import subprocess
import sys

import pytest


@pytest.mark.parametrize(
    ("options", "exit_code", "summary"),
    [
        ([], 0, "5 skipped"),
        (["--canary"], 0, "5 skipped"),
        (["--canary-target", "429pro"], 0, "5 skipped"),
        (["--canary", "--canary-target", "unconfirmed"], 0, "5 skipped"),
        (["--canary", "--canary-target", "429pro", "-k", "test_e06"], 0, "1 skipped"),
        (["--canary", "--canary-target", "429pro", "-k", "test_e03"], 0, "1 passed"),
        (["-m", "not canary and not integration"], 5, "5 deselected"),
        (["--collect-only", "--canary"], 0, "5 tests collected"),
        (["--integration-probe"], 0, "1 skipped"),
        (["--integration-probe", "--canary"], 0, "1 skipped"),
        (["--integration-probe", "--canary", "--canary-target", "other"], 0, "1 skipped"),
        (["--integration-probe", "--canary", "--canary-target", "mock"], 0, "1 passed"),
    ],
)
def test_canary_gating(repo_root, tmp_path, options, exit_code, summary):
    env = dict(
        os.environ, PYTEST_ADDOPTS="", PYTEST_DISABLE_PLUGIN_AUTOLOAD="1",
        RUNLEDGER_CONFIG_DIR=str(tmp_path), RUNLEDGER_CONFIG_FILE=str(tmp_path / "credentials.toml"),
        PYTHONPATH=str(repo_root),
    )
    # 本测试只检验 --canary / --canary-target 门控钩子（SSH 已全部 monkeypatch 拦截）；
    # 显式在临时配置中声明测试目标，不依赖包内预置任何私有集群默认。
    (tmp_path / "credentials.toml").write_text(
        '[clusters.429pro]\nhost = "429pro.test.invalid"\n',
        encoding="utf-8",
    )
    result = subprocess.run(
        [sys.executable, __file__, *options], cwd=repo_root, env=env,
        capture_output=True, text=True, errors="replace", timeout=45,
    )
    assert result.returncode == exit_code, result.stdout + result.stderr
    assert summary in result.stdout


if __name__ == "__main__":
    from runledger.backends.ssh import SSHBackend

    calls = []

    def block(*args, **kwargs):
        calls.append(args)
        raise AssertionError("unexpected cluster operation")

    def fake_ssh(command, **kwargs):
        if "test_e03" in sys.argv and command[-2:] == ["python3", "--version"]:
            return subprocess.CompletedProcess(command, 0, "Python 3.11", "")
        return block(command)

    subprocess.run = fake_ssh
    subprocess.Popen = block
    SSHBackend.submit = SSHBackend.scancel = block
    options = sys.argv[1:]
    target = "tests/test_canary.py"
    if "--integration-probe" in options:
        options.remove("--integration-probe")
        target = "tests/test_canary_gating.py::test_integration_probe"
        os.environ["RUNLEDGER_TEST_PROBE"] = "1"
    code = pytest.main([target, "-o", "addopts=", "-q", "-p", "no:cacheprovider", *options])
    assert not calls, calls
    sys.exit(code)


if os.environ.get("RUNLEDGER_TEST_PROBE") == "1":
    @pytest.mark.integration("mock")
    def test_integration_probe():
        assert "mock" in sys.argv
