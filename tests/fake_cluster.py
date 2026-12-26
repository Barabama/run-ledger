"""真实子进程测试夹具：把临时目录里的 fake ssh / sbatch / squeue / scancel 跑起来。

它不是对 ``RunService`` 内部函数的 mock：CLI / ``SshDirectBackend`` / ``RunService``
通过真正的 ``subprocess`` 启动系统命令链，fake ``ssh`` 解析远端命令并在本机执行，
模拟 Slurm 命令读写同一个临时状态文件（跨进程共享）。

安全保证：所有状态都在 pytest ``tmp_path`` 下；不会连接任何真实主机。
"""

from __future__ import annotations

import json
import os
import shlex
import subprocess
import sys
import textwrap
from pathlib import Path
from typing import Any, Dict


_SSH_SHIM_PY = r"""
import json, os, re, shlex, subprocess, sys, time
from pathlib import Path

if hasattr(sys.stdin, "reconfigure"):
    sys.stdin.reconfigure(encoding="utf-8", errors="strict")
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")

args = sys.argv[1:]
state_dir = Path(os.environ["RL_FAKE_CLUSTER_DIR"])
log_file = state_dir / "ssh_calls.jsonl"
cfg = json.loads((state_dir / "scenario.json").read_text(encoding="utf-8"))
with log_file.open("a", encoding="utf-8") as fh:
    fh.write(json.dumps({"argv": args}) + "\n")

mode = cfg.get("mode", "normal")
if mode == "ssh_timeout":
    time.sleep(30)
    sys.exit(255)
if mode == "ssh_host_key_fail":
    sys.stderr.write("Host key verification failed.\n")
    sys.exit(255)

fake_home = state_dir / "remote_home"
fake_home.mkdir(parents=True, exist_ok=True)
env = dict(os.environ)
env["HOME"] = str(fake_home)
env["PATH"] = str(state_dir / "bin") + os.pathsep + env.get("PATH", "")
env["PYTHONUTF8"] = "1"

remote_cmd = args[-1]
stdin_data = sys.stdin.read()

# 模拟远端 POSIX sh 缓存安装命令（写入隔离的 fake HOME，纯字节写盘不走编码转换）
if ".cache/runledger" in remote_cmd and "cat >" in remote_cmd:
    raw_bytes = stdin_data.encode("utf-8")
    cache_dir = fake_home / ".cache" / "runledger"
    cache_dir.mkdir(parents=True, exist_ok=True)
    m_wrap = re.search(r'run_agent_([0-9a-f]+)\.sh', remote_cmd)
    m = re.search(r'rl_agent_([0-9a-f]+)\.py', remote_cmd)
    if m_wrap:
        fname = f"run_agent_{m_wrap.group(1)}.sh"
    else:
        fname = f"rl_agent_{m.group(1)}.py" if m else "rl_agent_test.py"
    (cache_dir / fname).write_bytes(raw_bytes)
    sys.exit(0)

# 模拟执行 run_agent_<sha>.sh：解析其中的 AGENT= 行确定目标 agent 文件后执行
m_sh = re.search(r'run_agent_[0-9a-f]+\.sh', remote_cmd)
if m_sh:
    sh_file = fake_home / ".cache" / "runledger" / m_sh.group(0)
    if sh_file.is_file():
        sh_txt = sh_file.read_text(encoding="utf-8")
        m_py = re.search(r'rl_agent_[0-9a-f]+\.py', sh_txt)
        remote_cmd = f"python3 $HOME/.cache/runledger/{m_py.group(0)}"
        tokens = ["python3", remote_cmd.split()[-1]]

tokens = shlex.split(remote_cmd)
if len(tokens) >= 3 and tokens[0] == "bash" and tokens[1] == "-lc":
    inner_tokens = shlex.split(tokens[2])
elif len(tokens) >= 3 and tokens[0] == "bash" and tokens[1] == "-l":
    inner_tokens = tokens[2:]
else:
    inner_tokens = tokens

# 展开 ~
expanded = []
for t in inner_tokens:
    if t.startswith("~"):
        expanded.append(str(fake_home) + t[1:])
    elif "$HOME" in t:
        expanded.append(t.replace("$HOME", str(fake_home)))
    else:
        expanded.append(t)
inner_tokens = expanded
if inner_tokens and inner_tokens[0] in ("python3", "python"):
    inner_tokens[0] = sys.executable

# 直接在独立命名空间执行 agent 源码，拦截对远端 sbatch/squeue/scancel 的调用，
# 不经任何 cmd.exe / .bat（避免 Windows %* 把 '|' 当管道二次解析）。
import io
from contextlib import redirect_stdout, redirect_stderr

req = json.loads(stdin_data)
# 把远端 POSIX workdir（如 /work/job1）映射到临时目录下的模拟远端文件系统
remote_fs_root = state_dir / "remote_fs"
remote_fs_root.mkdir(parents=True, exist_ok=True)
if isinstance(req.get("workdir"), str) and req["workdir"].startswith("/"):
    rel_wd = req["workdir"].lstrip("/")
    req["workdir"] = str((remote_fs_root / rel_wd).resolve())

def run_remote_cmd(cmd, timeout=15, **kwargs):
    prog = Path(str(cmd[0])).name.lower()
    rest = list(cmd[1:])
    if prog.endswith(".cmd") or prog.endswith(".exe") or prog.endswith(".py"):
        prog = prog.rsplit(".", 1)[0]
    state_dir_local = Path(os.environ["RL_FAKE_CLUSTER_DIR"])
    if prog == "sacct":
        # 模拟集群未启用 accounting（与 429pro 一致）
        sys.stderr.write("Slurm accounting storage is disabled\n")
        return subprocess.CompletedProcess(cmd, 1, "", "Slurm accounting storage is disabled")
    if prog in ("sbatch", "squeue", "scancel"):
        # 调用对应实现文件（直接 python 执行，不经 shell）
        impl = state_dir_local / "bin" / f"{prog}_impl.py"
        p = subprocess.run([sys.executable, "-B", str(impl), *rest], capture_output=True, text=True, encoding="utf-8", errors="replace", env=env)
        return p
    return subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8", errors="replace", env=env)

ns = {"__name__": "rl_remote_agent_sim"}
m_agent = re.search(r"rl_agent_[0-9a-f]+\.py", remote_cmd)
assert m_agent, f"could not find rl_agent filename in remote command: {remote_cmd!r}"
script_arg = fake_home / ".cache" / "runledger" / m_agent.group(0)
src = script_arg.read_text(encoding="utf-8")

# 模拟 bash -lc '候选链': 在模拟环境中只执行第一个能加载 agent 源码的解释器
# （提取候选命令列表而非盲目执行 shell 控制流，保证模拟环境不依赖 Windows cmd 引号转义）
out_buf, err_buf = io.StringIO(), io.StringIO()
try:
    try:
        exec(compile(src, str(script_arg), "exec"), ns)
    except Exception:
        import traceback as _tb
        sys.stderr.write("AGENT EXEC ERROR:\n" + _tb.format_exc() + "\n")
        sys.exit(1)
    if "handle_request" not in ns:
        sys.stderr.write(f"NS KEYS: {list(ns.keys())} SRC_HEAD: {src[:300]!r} SRC_LEN: {len(src)}\n")
        sys.exit(1)
    ns["_run_cmd"] = run_remote_cmd
    resp = ns["handle_request"](req)
    out_buf.write(json.dumps(resp, ensure_ascii=False) + "\n")
    rc = 0
except SystemExit as e:
    rc = int(e.code or 0)
except Exception as e:
    import traceback
    traceback.print_exc(file=err_buf)
    rc = 1

if cfg.get("drop_response_for_action") and req.get("action") == cfg.get("drop_response_for_action") and not (state_dir / "dropped_once.flag").exists():
    (state_dir / "dropped_once.flag").write_text("1", encoding="utf-8")
    sys.stderr.write("Connection to cluster closed by remote host.\n")
    sys.exit(255)

if cfg.get("inject_banner"):
    sys.stdout.write("Welcome to cluster login node!\nLast login: today\n")
sys.stdout.write(out_buf.getvalue())
sys.stderr.write(err_buf.getvalue())
sys.exit(rc)
"""


_SBATCH_SHIM_PY = r"""
import json, os, sys, time
from pathlib import Path

state_dir = Path(os.environ["RL_FAKE_CLUSTER_DIR"])
cfg = json.loads((state_dir / "scenario.json").read_text(encoding="utf-8"))
calls_path = state_dir / "sbatch_calls.json"
calls = json.loads(calls_path.read_text(encoding="utf-8")) if calls_path.exists() else []
calls.append(sys.argv[1:])
calls_path.write_text(json.dumps(calls), encoding="utf-8")

args = sys.argv[1:]
if "--help" in args:
    print("sbatch fake")
    sys.exit(0)

if cfg.get("sbatch_mode") == "reject":
    sys.stderr.write("sbatch: error: Invalid partition specified\n")
    sys.exit(1)
if cfg.get("sbatch_mode") == "bad_output":
    print("garbage-not-a-job-id")
    sys.exit(0)
if cfg.get("sbatch_mode") == "sleep_forever":
    time.sleep(60)

script_path = args[-1]
jobs_path = state_dir / "jobs.json"
jobs = json.loads(jobs_path.read_text(encoding="utf-8")) if jobs_path.exists() else {}
next_id = int(cfg.get("next_job_id", 80000))
cfg["next_job_id"] = next_id + 1
(state_dir / "scenario.json").write_text(json.dumps(cfg), encoding="utf-8")

comment = ""
export_arg = "ALL"
if "--comment" in args:
    comment = args[args.index("--comment") + 1]
if "--export" in args:
    export_arg = args[args.index("--export") + 1]

jobs[str(next_id)] = {
    "job_id": str(next_id), "state": "PENDING", "comment": comment,
    "script_path": script_path, "partition": "partCPU", "name": Path(script_path).stem[:20],
    "export": export_arg, "exit_code": None, "start_time": None, "end_time": None,
    "reason": "Resources",
}
try:
    stext = Path(script_path).read_text(encoding="utf-8")
    import re as _re
    m_name = _re.search(r"^#SBATCH\s+--job-name(?:=|\s+)(\S+)", stext, _re.MULTILINE)
    if m_name:
        jobs[str(next_id)]["name"] = m_name.group(1)
    m_part = _re.search(r"^#SBATCH\s+--partition(?:=|\s+)(\S+)", stext, _re.MULTILINE)
    if m_part:
        jobs[str(next_id)]["partition"] = m_part.group(1)
except Exception:
    pass
jobs_path.write_text(json.dumps(jobs), encoding="utf-8")
print(f"{next_id};fake-cluster")
sys.exit(0)
"""


def run_pending_jobs(fc_root: Path, workdir_map: Dict[str, str], only_job_id: str | None = None) -> None:
    """模拟调度器在计算节点上真正用 bash 执行排队的脚本并写出真实回执（POSIX 或 WSL）。

    ``workdir_map`` 值为远端 POSIX workdir（如 ``/work/real-run``），它对应模拟远端
    文件系统 ``fc_root / "remote_fs" / "work/real-run"``。执行前仅把该挂载点前缀映射为
    本机/WSL 路径，其余回执 trap、退出码、原子写入逻辑原样运行。
    """
    jobs_path = fc_root / "jobs.json"
    jobs = json.loads(jobs_path.read_text(encoding="utf-8"))
    for jid, job in jobs.items():
        if only_job_id is not None and str(jid) != str(only_job_id):
            continue
        if job.get("ran"):
            continue
        script_local = Path(job["script_path"])
        posix_wd = workdir_map.get(str(jid), str(script_local.parent.parent.parent))
        remote_fs_dir = (fc_root / "remote_fs" / posix_wd.lstrip("/")).resolve()
        local_wd = str(remote_fs_dir) if os.name != "nt" else _to_wsl_path(remote_fs_dir)
        script_text = script_local.read_text(encoding="utf-8").replace(posix_wd, local_wd)
        env = dict(os.environ, SLURM_JOB_ID=str(jid))
        exp = job.get("export") or "ALL"
        for item in exp.split(","):
            if "=" in item:
                k, v = item.split("=", 1)
                if k == "RL_ATTEMPT_ID":
                    env["RL_ATTEMPT_ID"] = v
        if os.name == "nt":
            runner = ["wsl.exe", "-d", "Ubuntu-24.04", "--exec", "env",
                      f"SLURM_JOB_ID={jid}", f"RL_ATTEMPT_ID={env.get('RL_ATTEMPT_ID', '')}",
                      "bash", "-c", f"cd '{local_wd}' && exec bash -s"]
            p = subprocess.run(runner, input=script_text.encode("utf-8"), capture_output=True, timeout=60)
        else:
            runner = ["env", f"SLURM_JOB_ID={jid}", f"RL_ATTEMPT_ID={env.get('RL_ATTEMPT_ID', '')}",
                      "bash", "-c", f"cd '{local_wd}' && exec bash -s"]
            p = subprocess.run(runner, input=script_text, capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=60)
        job["exit_code"] = p.returncode
        job["state"] = "COMPLETED" if p.returncode == 0 else "FAILED"
        job["ran"] = True
    jobs_path.write_text(json.dumps(jobs), encoding="utf-8")


def _to_wsl_path(p: Path) -> str:
    s = str(p.resolve())
    drive, rest = s.split(":", 1)
    return f"/mnt/{drive.lower()}{rest.replace(chr(92), '/')}"


_SQUEUE_SHIM_PY = r"""
import json, os, sys
from pathlib import Path

state_dir = Path(os.environ["RL_FAKE_CLUSTER_DIR"])
fmt = "%i|%T|%P|%j|%u|%k"
args = sys.argv[1:]
for i, a in enumerate(args):
    if a == "--format" and i + 1 < len(args):
        fmt = args[i + 1]
    elif a.startswith("--format="):
        fmt = a.split("=", 1)[1]

jobs = json.loads((state_dir / "jobs.json").read_text(encoding="utf-8")) if (state_dir / "jobs.json").exists() else {}
cfg = json.loads((state_dir / "scenario.json").read_text(encoding="utf-8")) if (state_dir / "scenario.json").exists() else {}
cnt_path = state_dir / "squeue_calls.json"
cnt = int(json.loads(cnt_path.read_text(encoding="utf-8"))) if cnt_path.exists() else 0
cnt += 1
cnt_path.write_text(json.dumps(cnt), encoding="utf-8")
fail_calls = set(cfg.get("squeue_fail_calls") or [])
if cfg.get("squeue_mode") == "fail" or cnt in fail_calls:
    sys.stderr.write("squeue: error: slurmctld unavailable (simulated)\n")
    sys.exit(1)
if cfg.get("squeue_fail_after_scancel") and (state_dir / "scancel_called.flag").exists():
    sys.stderr.write("squeue: error: slurmctld unavailable after scancel (simulated)\n")
    sys.exit(1)
rows = []
for j in jobs.values():
    if j.get("gone"):
        continue
    mapping = {
        "%i": j["job_id"], "%T": j["state"], "%P": j.get("partition", "partCPU"),
        "%j": j.get("name") or "", "%u": j.get("user") or "testuser",
        "%k": j.get("comment") or "", "%V": "2026-01-01T00:00:00", "%S": j.get("start_time") or "N/A",
        "%e": j.get("end_time") or "N/A", "%r": j.get("reason") or "",
    }
    line = fmt
    for k, v in mapping.items():
        line = line.replace(k, str(v))
    rows.append(line)
print("\n".join(rows))
"""


_SCANCEL_SHIM_PY = r"""
import json, os, sys
from pathlib import Path

state_dir = Path(os.environ["RL_FAKE_CLUSTER_DIR"])
args = sys.argv[1:]
if not args:
    sys.exit(1)
job_id = args[-1]
jobs_path = state_dir / "jobs.json"
jobs = json.loads(jobs_path.read_text(encoding="utf-8")) if jobs_path.exists() else {}
if job_id not in jobs or jobs[job_id].get("gone"):
    sys.stderr.write(f"scancel: error: Invalid job id specified: {job_id}\n")
    sys.exit(1)
jobs[job_id]["state"] = "CANCELLED"
jobs[job_id]["reason"] = "Cancelled by user"
jobs_path.write_text(json.dumps(jobs), encoding="utf-8")
(state_dir / "scancel_called.flag").write_text("1", encoding="utf-8")
sys.exit(0)
"""


def _write_executable(bin_dir: Path, name: str, py_source: str) -> None:
    """写跨平台可执行垫片：POSIX 用 shebang，Windows 同时写 ``.cmd`` 供直接调用。"""
    py_file = bin_dir / f"{name}_impl.py"
    py_file.write_text(textwrap.dedent(py_source), encoding="utf-8")
    script_path = bin_dir / name
    if os.name != "nt":
        script_path.write_text(
            f"#!{sys.executable}\n" + py_file.read_text(encoding="utf-8"),
            encoding="utf-8",
        )
        script_path.chmod(0o755)
    else:
        # Windows 下 subprocess 通过 CreateProcess 调用 .cmd，内部转交给当前 Python
        cmd_path = bin_dir / f"{name}.cmd"
        cmd_path.write_text(
            f'@"{sys.executable}" -B "{py_file}" %*\r\n',
            encoding="utf-8",
        )


class FakeClusterEnv:
    """把 fake ssh 命令目录挂到 PATH 前部；可在测试中实时切换故障场景和队列状态。"""

    def __init__(self, root: Path) -> None:
        self.root = root
        self.bin_dir = root / "bin"
        self.bin_dir.mkdir(parents=True, exist_ok=True)
        (root / "jobs.json").write_text("{}", encoding="utf-8")
        (root / "scenario.json").write_text(json.dumps({"mode": "normal"}), encoding="utf-8")
        _write_executable(self.bin_dir, "ssh", _SSH_SHIM_PY)
        _write_executable(self.bin_dir, "sbatch", _SBATCH_SHIM_PY)
        _write_executable(self.bin_dir, "squeue", _SQUEUE_SHIM_PY)
        _write_executable(self.bin_dir, "scancel", _SCANCEL_SHIM_PY)

    def scenario(self) -> Dict[str, Any]:
        return json.loads((self.root / "scenario.json").read_text(encoding="utf-8"))

    def set_scenario(self, **changes: Any) -> None:
        cfg = self.scenario()
        cfg.update(changes)
        (self.root / "scenario.json").write_text(json.dumps(cfg), encoding="utf-8")

    def jobs(self) -> Dict[str, Dict[str, Any]]:
        return json.loads((self.root / "jobs.json").read_text(encoding="utf-8"))

    def save_jobs(self, jobs: Dict[str, Dict[str, Any]]) -> None:
        (self.root / "jobs.json").write_text(json.dumps(jobs), encoding="utf-8")

    def sbatch_call_count(self) -> int:
        p = self.root / "sbatch_calls.json"
        return len(json.loads(p.read_text(encoding="utf-8"))) if p.exists() else 0

    def env_overrides(self) -> Dict[str, str]:
        return {
            "PATH": str(self.bin_dir) + os.pathsep + os.environ.get("PATH", ""),
            "RL_FAKE_CLUSTER_DIR": str(self.root),
        }

    def apply_env(self, monkeypatch) -> None:
        for k, v in self.env_overrides().items():
            monkeypatch.setenv(k, v)


def make_ssh_runner_for_local_testing(cluster_env: FakeClusterEnv):
    """给 ``SshDirectBackend`` 的单元测试用：拦截 subprocess.run 但真实调用 fake ssh shim。

    由于 Windows 上 fake `ssh.cmd` 无法在不指定扩展名时被 subprocess.run 找到
    （Python subprocess 不带 shell=True 不会自动追加 .cmd），测试里通过包装
    ``subprocess.run`` 把 ``ssh`` 重定向到临时 ``ssh.cmd`` 全路径，其余参数原样透传。
    """
    real_run = subprocess.run
    ssh_cmd = str(cluster_env.bin_dir / ("ssh.cmd" if os.name == "nt" else "ssh"))
    base_env = cluster_env.env_overrides()

    def _run(cmd, *args, **kwargs):
        new_cmd = list(cmd)
        if new_cmd and new_cmd[0] == "ssh":
            new_cmd[0] = ssh_cmd
        env = kwargs.pop("env", None) or dict(os.environ)
        merged = dict(env)
        merged.update(base_env)
        kwargs["env"] = merged
        return real_run(new_cmd, *args, **kwargs)

    return _run
