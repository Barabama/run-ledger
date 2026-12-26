# Phase 2: CLI + SSH + Ledger

> **状态说明（v0.1.0 起）**：本文是 RunLedger 规划/设计阶段的历史提案记录，保留原文以备溯源，**不代表当前实现或开发授权**。当前生效的统一架构、命令/工具表面、审批与兼容政策以 [`../architecture.md`](../architecture.md)、[`../development/v0.1.0-consolidation.md`](../development/v0.1.0-consolidation.md) 与 `main` 分支代码（v0.1.0）为准。文中提及的 `delivery`、`ssh_only`、L0–L3 专用工具分级等专用口子已在 v0.1.0 裁剪或收敛；旧 Python 入口在 0.1.x 保留并发 `DeprecationWarning`，计划于 0.2.x 移除。

**Target:** 2027-01 ~ 2027-02  
**Status:** PLANNING

---

## 2.1 CLI Design

### 2.1.1 Core Commands

| Command | Description | Output |
|---------|-------------|--------|
| `rl submit <script>` | Submit job from script file | `job_id`, `attempt_id`, `token` |
| `rl submit --inline` | Submit inline script via stdin | `job_id`, `attempt_id`, `token` |
| `rl status <job_id>` | Query job state | `state`, `slurm_state`, `start_time`, `end_time` |
| `rl status --token <token>` | Query by token (all attempts) | Array of attempts |
| `rl cancel <job_id>` | Cancel job | `cancelled: bool` |
| `rl reconcile <token>` | Recover job_id from ledger | `job_id`, `state` |
| `rl watch <job_id>` | Poll job until terminal state | Events stream |
| `rl ls [--limit N]` | List recent jobs | Table of jobs |
| `rl config` | Show cluster config | YAML |

### 2.1.2 Common Flags

```bash
--cluster <name>        # Cluster profile (429pro, B5070, etc.)
--ledger <path>         # Override ledger path
--partition <name>      # Slurm partition
--ntasks <N>            # Number of tasks
--mem <size>            # Memory (e.g., 256M, 1G)
--time <duration>       # Time limit (e.g., 01:00:00)
--gres <spec>           # Generic resources (e.g., gpu:1)
--nodelist <nodes>      # Specific nodes (comma-separated)
```

### 2.1.3 Output Formats

| Flag | Description |
|------|-------------|
| `--json` | Machine-readable JSON |
| `--table` | Human-readable table |
| `--watch` | Watch mode (stream events) |

---

## 2.2 SSH Backend Design

### 2.2.1 SSH Profiles

**Cluster profiles stored in `~/.runledger/credentials.yaml`:**

```yaml
clusters:
  429pro:
    host: 10.144.144.1
    user: mcmf429
    identity_file: ~/.ssh/id_rsa_429
    ledger_path: /nfs_hdd/2025/gaominliang/.runledger/ledger.db
    helper_command: python3 -m runledger.helper
    timeout_sec: 30
    submit_timeout_sec: 180
    sacct_available: false

  B5070:
    host: 10.144.144.11
    user: mcmf507
    identity_file: ~/.ssh/id_rsa_b5070
    ledger_path: /nfs_hdd/2025/gaominliang/.runledger/ledger.db
    helper_command: python3 -m runledger.helper
    timeout_sec: 30
    submit_timeout_sec: 180
    sacct_available: false

  hy_fzu:
    host: 10.5.10.4
    user: hy_fzu_wubo
    identity_file: ~/.ssh/id_rsa_fzu
    ledger_path: /home/hy_fzu_wubo/.runledger/ledger.db
    helper_command: python3 -m runledger.helper
    timeout_sec: 30
    submit_timeout_sec: 180
    sacct_available: true
```

### 2.2.2 SSH Transport

**Options:**
- `BatchMode=yes` (no password prompts)
- `ConnectTimeout=10` (quick failure)
- `StrictHostKeyChecking=accept-new` (auto-accept new hosts)
- `IdentitiesOnly=yes` (use specific key)

---

## 2.3 Ledger Design

### 2.3.1 Database Schema

```sql
-- Attempts table
CREATE TABLE attempts (
    id INTEGER PRIMARY KEY,
    intent_key TEXT NOT NULL,
    command TEXT NOT NULL,
    workdir TEXT NOT NULL,
    input_manifest TEXT NOT NULL,
    resource_fingerprint TEXT NOT NULL,
    expected_artifacts TEXT,
    state TEXT NOT NULL,
    slurm_state TEXT,
    job_id TEXT,
    attempt_token TEXT NOT NULL UNIQUE,
    error_message TEXT,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);

-- Indexes
CREATE INDEX idx_attempts_intent_key ON attempts(intent_key);
CREATE INDEX idx_attempts_state ON attempts(state);
CREATE INDEX idx_attempts_token ON attempts(attempt_token);

-- Jobs table (legacy, for migration)
CREATE TABLE jobs (
    id INTEGER PRIMARY KEY,
    job_id TEXT UNIQUE,
    attempt_id INTEGER,
    cluster TEXT,
    created_at INTEGER NOT NULL,
    FOREIGN KEY(attempt_id) REFERENCES attempts(id)
);
```

### 2.3.2 Transactional Submit

```python
def submit(self, job: JobSpec, resource: ResourceSpec) -> SubmissionResult:
    with self.conn.begin():  # IMMEDIATE transaction
        # 1. Check for existing active attempt
        existing = self.get_active_attempt(job.intent_key)
        if existing:
            return SubmissionResult.from_attempt(existing)
        
        # 2. Create attempt with SUBMISSION_PENDING state
        attempt = self.create_attempt(job, resource)
        
        # 3. Commit before calling sbatch
        self.conn.commit()  # Lock held until sbatch completes
        
        # 4. Call backend.submit()
        try:
            result = self.backend.submit(job.script, attempt.attempt_token)
        except SbatchRejected as e:
            self.update_attempt_state(attempt.id, AttemptState.REJECTED, error=str(e))
            raise
        except SbatchOutcomeUnknown as e:
            self.update_attempt_state(attempt.id, AttemptState.SUBMISSION_UNKNOWN, error=str(e))
            raise
        
        # 5. Update with success
        self.update_attempt_state(attempt.id, AttemptState.QUEUED, job_id=result.job_id)
        return SubmissionResult.from_attempt(attempt)
```

---

## 2.4 Watch-Mode Implementation

### 2.4.1 State Machine

```
QUEUED ──► RUNNING ──► COMPLETED_UNVALIDATED
          │          └──► FAILED
          │             └──► TIMEOUT
          │                └──► NODE_FAIL
          │                   └──► CANCELLED
          │                      └───► SUBMISSION_UNKNOWN (vanish/no sacct)
          └───► SUBMISSION_UNKNOWN (timeout)
```

### 2.4.2 API

```python
def watch_jobs(
    backend,
    job_ids: List[str],
    interval_sec: float = 15.0,
    timeout_sec: float = 3600.0,
    on_state_change: Optional[Callable] = None,
    use_sacct: Optional[bool] = None,
    verbose: bool = False,
) -> WatchResult:
```

### 2.4.3 Output Format

```json
{
  "watch_event": "state_change",
  "job_id": "1234",
  "from": "queued",
  "to": "running",
  "ts": "2026-12-11T02:30:00Z"
}
```

---

## 2.5 Testing Strategy

| Test | Description | Mock |
|------|-------------|------|
| T1 | Submit script, verify ledger entry | FakeSlurmBackend |
| T2 | SSH submit to 429pro | SSH mock |
| T3 | SSH submit to B5070 | SSH mock |
| T4 | Watch-mode with state progression | FakeSlurmBackend |
| T5 | Watch-mode with sacct query | FakeSlurmBackend + sacct |
| T6 | Watch-mode timeout | Time injection |
| T7 | Reconcile zero match | FakeSlurmBackend |
| T8 | Reconcile single match | FakeSlurmBackend |
| T9 | Reconcile multi match | FakeSlurmBackend |
| T10 | Concurrent submits (dedupe) | FakeSlurmBackend |
| T11 | SSH timeout handling | SSH mock |
| T12 | Windows gbk encoding fix | subprocess mock |

---

## 2.6 Deliverables

### 2.6.1 Code

| File | Description |
|------|-------------|
| `runledger/cli.py` | CLI entry point (click) |
| `runledger/config.py` | Cluster profile loading |
| `runledger/backends/ssh.py` | SSHBackend with watch-mode |
| `runledger/backends/local.py` | LocalSlurmBackend (for testing) |
| `runledger/watcher.py` | Watch-mode implementation |

### 2.6.2 Documentation

| File | Description |
|------|-------------|
| `docs/cli.md` | CLI reference |
| `docs/ssh-configuration.md` | SSH setup guide |
| `docs/ledger-design.md` | Database schema |
| `docs/watch-mode.md` | Watch-mode usage |

### 2.6.3 Examples

| File | Description |
|------|-------------|
| `examples/basic.sh` | Simple job submission |
| `examples/watch.py` | Watch-mode Python example |
| `examples/ssh-submit.sh` | SSH profile example |

---

## 2.7 Acceptance Criteria

- [ ] `rl submit` works with script file
- [ ] `rl status --token <token>` recovers job_id
- [ ] Watch-mode detects state changes
- [ ] SSH submit to 429pro succeeds
- [ ] SSH submit to B5070 succeeds
- [ ] All tests pass (100% coverage)

---

## 2.8 Risks

| Risk | Mitigation |
|------|------------|
| SSH key authentication fails | Document SSH setup; fallback to agent |
| Ledger path not writable | Check permissions before submit |
| sacct unavailable | Graceful fallback to squeue + ledger |
| Multi-agent duplicate | Document intent dedupe limitation |
