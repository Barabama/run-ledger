# 尚未实现 / 待补齐的测试清单

这里只记录**尚无实现、因此不能写黑盒断言**的真实需求，不用 skip 用例虚增测试数。
实现某项时，在本清单删除该行，并新增对应用例（若已被其他用例覆盖，直接删行即可）。

- **T19 — Artifact path_pattern 匹配与 INVALID/MISSING 判定**：缺少检查器公共接口。
- **T20 — workdir / command 注入防护**：校验规则尚未定稿（需明确 `shell=False` 与转义边界）；当前仅覆盖 SSH argv 结构化构造与已知 option-like 参数拒绝。
- **T21 — Ledger 事件日志完整性**（所有状态转换均有记录且不可改写）：缺少事件表公共接口。
- **T22 — SSH 传输层断线后按 token 找回 job_id 的端到端用例**：现有 `tests/test_recovery.py::test_restart_reconcile_recovers_job_id`、`tests/test_fault_injection.py::test_f2_accepted_but_response_lost_recovered_by_token` 覆盖账本与 fake 后端路径；缺真实 SSH 传输层断线注入接口，暂不写 skip 用例。

已覆盖并从旧占位清单移除：

- **T13 — SSH 断线恢复（timeout_after_accept + token 找回）**：由 `tests/test_fault_injection.py::test_f2_accepted_but_response_lost_recovered_by_token` 覆盖；纯 SSH 传输断线的端到端场景仍缺真实故障注入接口，不计为已覆盖。
