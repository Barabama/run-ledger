# 测试合并与精简映射（旧用例 → 处置）

> **状态说明（v0.1.0 起）**：本文是 RunLedger 规划/设计阶段的历史提案记录，保留原文以备溯源，**不代表当前实现或开发授权**。当前生效的统一架构、命令/工具表面、审批与兼容政策以 [`../architecture.md`](../architecture.md)、[`../development/v0.1.0-consolidation.md`](../development/v0.1.0-consolidation.md) 与 `main` 分支代码（v0.1.0）为准。文中提及的 `delivery`、`ssh_only`、L0–L3 专用工具分级等专用口子已在 v0.1.0 裁剪或收敛；旧 Python 入口在 0.1.x 保留并发 `DeprecationWarning`，计划于 0.2.x 移除。

原则：只保留用户可感知的公开行为（黑盒）；重复行为合并到最清晰的一处；删掉只断言私有属性/内部 SQL/私有方法调用顺序、琐碎默认值、以及"只断言不抛异常"的冗长用例。
两棵测试树：`tests/`（顶层）与 `runledger/tests/`（包内）。下表逐文件列出旧用例的处置；`→` 表示迁移到合并后的 `tests/` 目标用例名（文件名可因合并略有出入，以实际文件为准）。

## `tests/test_core.py`（14）

| 旧用例 | 处置 | 理由 / 目标 |
|---|---|---|
| `test_intent_key_stable` | 合并 | → `tests/test_models_and_keys.py::test_intent_key_v2_single_field_changes`，固定其他字段后逐项验证 |
| `test_resource_fingerprint_differs` | 合并 | → `tests/test_models_and_keys.py::test_intent_key_v2_resources_do_not_change_key`，同时验证资源指纹随资源变化 |
| `test_concurrent_submit_same_intent` | 删除 | 直接调用私有 `create_attempt`，断言 `len >= 1` 过弱；公开 `submit()` 并发已被 F1 覆盖 |
| `test_sbatch_timeout` | 删除 | 名为超时但只断言 `sbatch()` 返回非 None，无超时语义；真实超时契约在 fake/ssh/local 测试中 |
| `test_reconcile_zero_match` | 合并 | → `tests/test_fake_slurm.py::test_reconcile_zero_one_many_match`（后端侧 0/1/多合一） |
| `test_reconcile_zero_one_many_match` | 合并 | 同上（1 匹配分支） |
| `test_reconcile_multiple_matches` | 删除 | 直接写私有 `_jobs`/`FakeJob` 构造冲突；公开入口 `force_duplicate_token()` 已覆盖 |
| `test_slurm_state_transitions` | 删除 | `sleep 0.6/1.0` 的墙钟测试慢且被 deterministic 状态机测试覆盖；保留一条公共 API 映射即可 |
| `test_job_cancel` | 合并 | → `tests/test_fake_slurm.py::test_cancel_terminal_and_missing` |
| `test_artifact_validation` | 合并 | → `tests/test_models_and_keys.py::test_artifact_defaults_to_unchecked`（含更完整的校验断言） |
| `test_sqlite_concurrent_writes` | 删除 | 私有 `create_attempt` 并发；公开并发提交已被 F1 与 ledger 并发用例覆盖 |
| `test_attempt_state_tracking` | 删除 | 私有 `update_attempt_state` 调用顺序；`get_state_history` 的顺序测试已覆盖 |
| `test_slurm_config_compat` | 迁移 | → `tests/test_compat.py::test_slurm_config_roundtrip` |
| `test_intent_idempotent_register` | 合并 | → `tests/test_ledger_submit.py::test_register_intent_is_idempotent` |

## `tests/test_fault_injection.py`（3，全部保留）

| 旧用例 | 处置 | 理由 / 目标 |
|---|---|---|
| `test_f1_concurrent_submit_calls_sbatch_once` | 保留 | 硬契约 1：8 线程同 intent 只调用一次 sbatch、同一 attempt |
| `test_f2_accepted_but_response_lost_recovered_by_token` | 保留 | 硬契约 4/8：接受后丢响应 → SUBMISSION_UNKNOWN → token 唯一找回，不重提 |
| `test_f3_vanished_job_stays_unknown_and_not_resubmitted` | 保留 | 硬契约 5：作业从队列消失不等于完成/未提交；再次 submit 不重提 |

## `tests/test_submit_semantics.py`（5，全部保留）

| 旧用例 | 处置 | 理由 / 目标 |
|---|---|---|
| `test_s1_rejection_allows_new_attempt` | 保留 | 硬契约 2：SbatchRejected → REJECTED 且允许新 attempt |
| `test_s1_timeout_forbids_auto_resubmit` | 保留 | 硬契约 2：结果未知禁止自动重提 |
| `test_s2_multi_match_token_stays_unknown` | 保留 | 硬契约 4：token 多匹配保持 UNKNOWN、不择一、不重提；追加再次 submit 断言 |
| `test_s3_empty_job_id_maps_to_unknown` | 保留 | 硬契约 2：空 job_id 仍返回 UNKNOWN 且禁止重提 |
| `test_s4_attempt_committed_before_sbatch_and_no_lock_held` | 保留 | 硬契约 3：sbatch 前 attempt+token 已对另一个 Ledger 连接可见 |

## `tests/test_pending_matrix.py`（5，全部删除）

| 旧用例 | 处置 | 理由 / 目标 |
|---|---|---|
| `test_t13_ssh_disconnect_recovery_via_token` | 删除 | 占位 skip；后端侧 F2 已覆盖，SSH 侧超时/断线已由 `test_ssh_backend.py` 覆盖 |
| `test_t19_artifact_path_pattern_matching` | 删除 | 占位 skip → 清单保留在 `tests/PENDING.md` |
| `test_t20_command_injection_guard_on_workdir` | 删除 | 占位 skip → 清单保留在 `tests/PENDING.md`；现有注入防护测试已覆盖路径/参数部分 |
| `test_t21_ledger_event_log_integrity` | 删除 | 占位 skip → 清单保留在 `tests/PENDING.md` |
| `test_t22_recover_lost_job_id_by_token_end_to_end` | 删除 | 占位 skip；重启后按 token 找回已由 `test_recovery.py::test_restart_reconcile_recovers_job_id` 覆盖 |

## `tests/test_local_backend.py`（27 个用例 / 44 收集项，精简后见目标文件）

| 旧用例 | 处置 | 理由 / 目标 |
|---|---|---|
| `test_detects_missing_slurm` | 合并 | → `test_local_backend.py::test_detects_missing_slurm`（与包内 `test_local_detects_missing_slurm_on_empty_path`、`test_local_sbatch_without_slurm_is_rejected` 合并） |
| `test_bat_wrapper_is_unsupported` | 保留 | 公开行为：.bat 判为不可用并抛 UnsupportedClientError / SbatchRejected |
| `test_is_supported_client` | 删除 | 纯私有函数断言；上面的 .bat 黑盒用例已覆盖同一行为 |
| `test_run_refuses_unresolved_client` | 删除 | 直接设私有 `_paths` 并断言私有 `_run` 内部调用 Popen 与否；`sbatch()` 无工具抛 SbatchRejected 已覆盖 |
| `test_run_refuses_unsupported_client` | 删除 | 同上，私有实现细节 |
| `test_parse_empty_queue`（3 参数） | 合并 | → `test_local_backend.py::test_squeue_malformed_output_is_error`，改为喂受控 squeue 输出给公共 `squeue()` |
| `test_parse_error_is_not_empty_queue`（4 参数） | 合并 | 同上；保留"解析失败 ≠ 空队列"的关键契约 |
| `test_parse_records_and_null_comment` | 合并 | → `test_local_backend.py::test_reconcile_matrix`（改用公共 `squeue()`） |
| `test_comment_token_exact_field`（9 参数） | 删除 | 私有 `_comment_has_token`；`test_squeue_by_token_ignores_prefix_matches` 从公共入口测同一 边界 |
| `test_state_mapping`（13 参数） | 合并 | → `test_local_backend.py::test_reconcile_state_mapping`（改用 squeue 垫片 + 公共 `reconcile_by_token`，不再调用私有 `_state_from_slurm`） |
| `test_slurm_version` | 删除 | 琐碎 getter，只断言 sinfo 输出原样返回 |
| `test_sbatch_success_strips_cluster_suffix` | 保留 | 公共契约：`12345;cluster` → job_id `12345` |
| `test_sbatch_rejected_on_nonzero_exit` | 保留 | 公共契约：returncode≠0 → SbatchRejected |
| `test_sbatch_unparseable_output_is_outcome_unknown` | 保留 | 公共契约：解析失败 → SbatchOutcomeUnknown |
| `test_sbatch_blank_script_rejected_locally` | 保留 | 公共契约：空脚本本地拒绝 |
| `test_squeue_failure_raises_not_empty` | 合并 | → `test_local_backend.py::test_squeue_failure_raises_not_empty` / `test_reconcile_query_failure_propagates`（与 reconcile 失败合并） |
| `test_scancel_semantics` | 保留 | 公共契约：scancel 的 True/False |
| `test_scancel_rejects_option_like_ids`（5 参数） | 保留 | 硬契约 7：选项式 job_id 不得启动进程 |
| `test_reconcile_matrix` | 合并 | → `test_local_backend.py::test_reconcile_zero_one_many_match` |
| `test_reconcile_query_failure_propagates` | 合并 | → `test_squeue_failure_raises_not_empty` |
| `test_squeue_by_token_ignores_prefix_matches` | 保留 | 公共契约：token 精确匹配 |
| `test_timeout_kills_process_tree` | 保留 | 公共契约：超时抛 SlurmTimeoutError 且及时返回 |
| `test_sbatch_timeout_is_outcome_unknown` | 保留 | 公共契约：sbatch 超时 → SbatchOutcomeUnknown |
| `test_sbatch_dash_script_is_not_an_option`（2 参数） | 保留 | 硬契约 7：`--` 保护 |
| `test_squeue_argv_is_preserved` | 保留 | 硬契约 7：无 shell=True，argv 完整传递 |
| `test_sbatch_argv_is_preserved` | 保留 | 硬契约 7：token 以 `--comment rl:...` 原样传递 |
| `test_percent_args_are_not_expanded` | 保留 | 硬契约 7：`%NAME%` 不被展开 |

## `tests/test_ssh_backend.py`（38，基本保留，少量合并）

| 旧用例 | 处置 | 理由 / 目标 |
|---|---|---|
| `test_submit_sends_script_token_and_ssh_options` | 合并 | 吸收包内 `test_t17_ssh_target_and_options`、`test_t17_submit_sends_script_and_token`：同一请求行为，不重复 |
| `test_submit_rejection_maps_to_rejected` | 合并 | 吸收 `test_t07_ssh_helper_rejection`（同契约：error_kind=rejected → REJECTED） |
| `test_submit_timeout_maps_to_unknown` | 合并 | 吸收 `test_t07_ssh_timeout_is_unknown` |
| `test_submit_connection_failure_maps_to_unknown` | 合并 | 吸收 `test_t07_ssh_connection_failure_is_unknown` 的 reconcile 侧 SSHConnectionError 断言 |
| `test_submit_banner_before_json` | 保留 | helper 输出前导 banner 的协议兼容 |
| `test_submit_garbage_output_is_unknown` | 合并 | 吸收 `test_t17_bad_json_is_protocol_error`、`test_t17_helper_error_without_state_is_unknown`：统一为非法/无状态响应 → UNKNOWN |
| `test_submit_validates_inputs_locally` | 合并 | 吸收 `test_t17_invalid_token_and_blank_script`：token 与脚本的本地校验 |
| `test_submit_duplicate_response_stays_rejected` | 保留 | helper 重复提交返回既有 REJECTED，不重跑 sbatch |
| `test_reconcile_zero_one_many_match` | 合并 | 吸收 `test_reconcile_zero_one_many` |
| `test_reconcile_zero_one_many_match` | 合并 | 吸收 `test_t17_reconcile_zero_match` |
| `test_reconcile_zero_one_many_match` | 保留 | 公共契约：多匹配 NEEDS_RECONCILE，不择一 |
| `test_reconcile_query_failure_is_error_not_zero_match` | 合并 | 吸收 `test_reconcile_ssh_timeout_raises`（超时与失败均不得伪装为 0 匹配） |
| `test_squeue_by_token_parses_job_records` | 保留 | 公共契约：jobs 结构解析 |
| `test_get_attempt_state_reads_helper_state` / `test_get_attempt_state_reads_helper_state` | 合并 | 合并为一条：两个状态查询分支 |
| `test_legacy_sbatch_and_scancel_contract` / `test_sbatch_legacy_rejected` / `test_sbatch_legacy_timeout_raises_unknown` | 合并 | 三条 legacy 入口合并为一条参数化测试；吸收 `test_t17_legacy_sbatch_errors` |
| `test_legacy_sbatch_and_scancel_contract` | 合并 | 吸收 `test_t17_scancel_and_state_lookup` 的 cancel 分支 |
| `test_ssh_config_and_option_injection_guard` | 合并 | 吸收 `test_t17_ssh_alias_target` |
| `test_ssh_config_and_option_injection_guard` | 合并 | 吸收 `test_t17_bad_host_rejected`、`test_requires_host_or_alias` |
| `test_ssh_config_and_option_injection_guard` | 保留 | SSH 配置契约：别名自带端口不被覆盖 |
| `test_ssh_config_and_option_injection_guard` + `test_ssh_config_and_option_injection_guard` | 合并 | 同一配置校验面，合为一条 |
| `test_helper_submit_then_duplicate_does_not_resbatch` | 保留 | helper JSON 协议：同 token 不重复 sbatch |
| `test_helper_rejected_and_unknown_protocols` | 保留 | helper error_kind/rejected 落盘且不重试 |
| `test_helper_rejected_and_unknown_protocols` | 保留 | helper 超时 → error_kind=unknown |
| `test_helper_rejected_and_unknown_protocols` | 保留 | helper 解析失败 → UNKNOWN |
| `test_helper_reconcile_zero_one_many` | 保留 | helper 对账三分支一次覆盖 |
| `test_helper_query_failure_and_exact_token_filter` | 保留 | helper 查询失败不得伪装为 0 匹配 |
| `test_helper_query_failure_and_exact_token_filter` | 保留 | helper token 精确匹配 |
| `test_helper_state_unknown_attempt` | 合并 | 与 `test_get_attempt_state_reads_helper_state` 同行为：保留 SSHBackend 侧，helper 侧并入协议测试 |
| `test_helper_legacy_command_request` | 保留 | 旧式 `{"command": "sbatch"}` 协议兼容 |
| `test_helper_main_reads_stdin_writes_single_json` | 保留 | helper 的 stdin/stdout 单 JSON 协议 |
| `test_helper_rejects_unknown_action_and_relative_path` + `test_helper_rejects_unknown_action_and_relative_path` | 合并 | 两条输入校验合为一条 |
| `test_t17_attempt_id_for_token_is_deterministic` | 删除 | 琐碎 helper 的确定性断言；超时用例已断言同一 fallback 值 |

## `runledger/tests/test_backends.py`（20）

| 旧用例 | 处置 | 理由 / 目标 |
|---|---|---|
| `test_local_detects_missing_slurm_on_empty_path` | 合并 | → `test_local_backend.py::test_detects_missing_slurm` |
| `test_local_detects_slurm_when_tools_present` | 合并 | 同上（可用分支） |
| `test_local_sbatch_without_slurm_is_rejected` | 合并 | 同上（无工具 → SbatchRejected） |
| `test_local_rejects_windows_wrappers` | 合并 | → `test_local_backend.py::test_bat_wrapper_is_unsupported`（保留 .bat 黑盒入口，删私有 `_is_supported_client` 直接断言） |
| `test_t17_ssh_target_and_options` / `test_t17_submit_sends_script_and_token` | 合并 | → `test_ssh_backend.py::test_submit_sends_script_and_token` |
| `test_t17_ssh_alias_target` | 合并 | → `test_ssh_config_and_option_injection_guard` |
| `test_t17_bad_host_rejected` | 合并 | → `test_ssh_config_and_option_injection_guard` |
| `test_reconcile_zero_one_many` / `test_t17_reconcile_zero_match` | 合并 | → `test_reconcile_zero_one_many_match` / `test_reconcile_zero_one_many_match` |
| `test_t07_ssh_timeout_is_unknown` | 合并 | → `test_submit_timeout_maps_to_unknown` |
| `test_t07_ssh_connection_failure_is_unknown` | 合并 | → `test_submit_connection_failure_maps_to_unknown`（含 reconcile 侧断言） |
| `test_t07_ssh_helper_rejection` | 合并 | → `test_submit_rejection_maps_to_rejected` |
| `test_t17_helper_error_without_state_is_unknown` | 合并 | → `test_submit_garbage_output_is_unknown` |
| `test_t17_success_without_job_id_is_unknown` | 保留 | → `test_ssh_backend.py::test_submit_empty_job_id_is_unknown`（硬契约 2：成功但无 job_id 不可信） |
| `test_t17_bad_json_is_protocol_error` | 合并 | → `test_reconcile_query_failure_is_error_not_zero_match` |
| `test_t17_legacy_sbatch_errors` | 合并 | → legacy 参数化用例 |
| `test_t17_invalid_token_and_blank_script` | 合并 | → `test_submit_validates_inputs_locally` |
| `test_t17_attempt_id_for_token_is_deterministic` | 删除 | 琐碎 helper 断言 |
| `test_t17_scancel_and_state_lookup` | 合并 | → `test_legacy_sbatch_and_scancel_contract` / 状态查询用例 |

## `runledger/tests/test_fake_slurm.py`（20，基本保留）

| 旧用例 | 处置 | 理由 / 目标 |
|---|---|---|
| `test_t18_concurrent_submissions_are_distinct` / `test_t18_concurrent_same_token_yields_one_job` | 保留 | fake 的公开并发/token 唯一契约， ledger 侧无法替代 |
| `test_t18_duplicate_token_rejected` / `test_t18_duplicate_token_dedupe_mode_returns_same_job` / `test_t18_duplicate_intent_rejected` | 保留 | fake 的 token/intent 去重契约 |
| `test_t18_submit_requires_token` | 保留 | 公开入口参数校验 |
| `test_t08_reconcile_finds_job_by_token` / `test_t08_reconcile_reports_zero_match` / `test_t08_reconcile_reports_multi_match` | 合并 | → `tests/test_fake_slurm.py::test_reconcile_zero_one_many_match`（含顶层 `test_core.py` 的 0/1/多分支） |
| `test_t08_squeue_by_token_is_exact` | 保留 | 公开查询的精确匹配契约 |
| `test_t09_deterministic_transitions` / `test_t09_failed_exit_maps_to_failed` | 保留 | 公开确定性状态机（替代顶层墙钟 `sleep` 用例） |
| `test_t09_reconcile_maps_slurm_states` | 保留 | SlurmState → AttemptState 映射契约；fake 无公开状态注入器，用 `force` 数据推进 |
| `test_t09_cancel_terminal_and_missing` | 合并 | 吸收顶层 `test_job_cancel` |
| `test_t09_advance_missing_job_raises` | 删除 | 纯错误路径，弱断言且属 fake 内部推进器 |
| `test_t09_vanish_and_min_job_age` | 保留 | 硬契约 5 的后端侧：消失 ≠ 从未提交 |
| `test_t07_timeout_all_raises_outcome_unknown` / `test_t07_reject_all_raises_rejected` / `test_t07_timeout_after_accept_leaves_job` / `test_t07_latency_over_timeout_is_unknown` | 保留 | fake 故障注入契约（返回码/超时语义），ledger 侧有对应端到端用例但不替代 |

## `runledger/tests/test_models.py`（22）

| 旧用例 | 处置 | 理由 / 目标 |
|---|---|---|
| `test_t01_create_job_spec_pair` | 合并 | → `test_models_and_keys.py::test_intent_and_resource_spec_public_contract`，保留 workdir 规范化与 sbatch flags |
| `test_t01_defaults_are_usable` | 删除 | 琐碎 dataclass 默认值断言 |
| `test_t01_invalid_specs_are_rejected`（6 参数） | 保留 | 公开构造校验 |
| `test_t05_same_intent_same_fingerprint` | 合并 | → `test_intent_key_v2_single_field_changes`（含顶层 `test_intent_key_stable`） |
| `test_t05_manifest_order_does_not_matter` | 保留 | 公开 key 契约：排序后稳定 |
| `test_t05_intent_changes_change_fingerprint` | 重写 | → `test_intent_key_v2_single_field_changes`：旧用例每次同时改多个字段，无法证明单项；改为逐字段只改一处 |
| `test_t05_resources_do_not_affect_intent_key` | 重写 | → `test_intent_key_v2_resources_do_not_change_key`：只改资源/kwargs，断言 key 不变、指纹改变 |
| `test_t05_intent_validate_rejects_bad_manifest_entries` / `test_t05_duplicate_artifact_names_rejected` | 合并 | → `test_intent_validate_rejects_bad_entries` |
| `test_t09_attempt_state_values_and_lookup` | 删除 | 琐碎枚举值/名称查找 |
| `test_t09_valid_attempt_passes_validation` / `test_t09_rejected_requires_reason` / `test_t09_succeeded_requires_zero_exit_code` / `test_t09_timestamp_order_enforced` | 合并 | → `test_models_and_keys.py::test_attempt_validation_contract`（一条内覆盖四类校验） |
| `test_t09_attempt_coerces_string_ids_and_state` / `test_t09_submission_and_reconciliation_results_coerce` | 合并 | → `test_models_and_keys.py::test_db_style_string_fields_coerce` |
| `test_resource_spec_sbatch_flags` | 保留 | 公开 API：sbatch 参数渲染 |
| `test_resource_spec_toml_roundtrip` / `test_resource_spec_toml_nested_table_rejected` | 合并 | → `test_resource_spec_toml_contract` |
| `test_artifact_defaults_to_unchecked` | 合并 | 吸收顶层 `test_artifact_validation` |
| `test_slurm_config_bridges_units` | 迁移 | → `tests/test_compat.py::test_slurm_config_roundtrip`（与顶层兼容层用例合并） |
| `test_job_record_normalises_null_timestamps` | 保留 | 公开模型校验：N/A → None |

## `runledger/tests/test_ledger.py`（15）

| 旧用例 | 处置 | 理由 / 目标 |
|---|---|---|
| `test_t01_register_intent_is_idempotent` | 合并 | → `tests/test_ledger_submit.py::test_register_intent_is_idempotent`（含顶层 `test_intent_idempotent_register`） |
| `test_t01_create_attempt_persists_token_before_submit` | 保留 | 硬契约 3 的账本侧：token 先落盘 |
| `test_t01_create_attempt_reuses_active` | 保留 | 公开行为：活跃 attempt 复用 |
| `test_t01_unregistered_intent_rejected` | 保留（精简） | 只保留 `get_or_create_attempt` 的公开 ValueError，删掉直接 SQL 插入断言 IntegrityError |
| `test_t01_get_or_create_mismatched_intent_rejected` | 保留 | 公开入口参数校验 |
| `test_t01_get_or_create_creates_next_number` | 保留 | 公开行为：REJECTED 后 attempt 编号递增 |
| `test_t09_update_attempt_state_appends_history` | 保留 | 公开 `get_state_history` 顺序 |
| `test_t09_running_sets_started_and_terminal_sets_exited` | 保留 | 公开 `get_attempt_history` 时间戳行为 |
| `test_t09_update_unknown_attempt_returns_false` | 删除 | 弱返回值断言 |
| `test_t09_close_attempt_rejects_non_terminal` | 保留 | 公开 API 终态校验 |
| `test_t09_active_attempt_lookup` | 保留 | 公开 `find_active_attempt` 行为 |
| `test_t11_concurrent_creates_yield_one_attempt` | 保留 | 硬契约 1 的账本侧 |
| `test_t11_concurrent_state_updates_are_serialised` | 保留 | 公开并发行为：历史不丢 |
| `test_t11_failed_transaction_leaves_db_usable` | 删除 | 直接写内部 SQL 表/列，非公开 API |
| `test_t11_reopen_sees_committed_rows` | 保留 | 公开跨实例可见性 |

## `runledger/tests/test_idempotency.py`（8）

| 旧用例 | 处置 | 理由 / 目标 |
|---|---|---|
| `test_duplicate_submit_reuses_attempt` | 保留 | 提交语义：同 intent 复用 attempt |
| `test_re_register_intent_is_idempotent` | 合并 | → `test_register_intent_is_idempotent` |
| `test_different_resources_same_intent_reuse_attempt` | 保留 | 硬契约 6：资源变化复用同一 attempt |
| `test_t06_concurrent_submit_same_intent` | 合并 | → `test_fault_injection.py::test_f1_concurrent_submit_calls_sbatch_once`（同一行为，F1 断言更严格） |
| `test_t08_reconcile_after_unknown_adopts_job` | 合并 | → `test_recovery.py::test_accepted_but_response_lost_recovered_by_token` |
| `test_t08_reconcile_zero_match_stays_unknown` | 合并 | → `test_recovery.py::test_vanished_job_stays_unknown_and_not_resubmitted` |
| `test_t08_reconcile_multi_match_needs_reconcile` | 合并 | → `test_recovery.py::test_multi_match_token_stays_unknown`（追加再次 submit 断言） |
| `test_reconcile_without_active_attempt` | 保留 | 公开边界：无活跃 attempt 的对账结果 |

## `runledger/tests/test_recovery.py`（9）

| 旧用例 | 处置 | 理由 / 目标 |
|---|---|---|
| `test_t07_timeout_leaves_submission_unknown` / `test_t07_unknown_attempt_is_not_resubmitted` | 合并 | → `test_recovery.py::test_timeout_forbids_auto_resubmit` |
| `test_t07_rejected_allows_retry` | 合并 | → `test_recovery.py::test_rejection_allows_new_attempt` |
| `test_t08_restart_reconcile_recovers_job_id` | 保留 | 跨 Ledger 实例（模拟进程重启）按 token 找回，独有覆盖 |
| `test_t08_reconciliation_lookup_by_token` | 保留 | 公开 API：token → attempt 查找 |
| `test_vanished_job_is_no_longer_reconcilable` / `test_vanished_job_reconcile_zero_match_refused_as_resubmit` | 合并 | → `test_recovery.py::test_vanished_job_stays_unknown_and_not_resubmitted` |
| `test_receipt_fallback_marks_finished_unverified` | 保留（strict xfail） | 对应未实现特性：回执回退（NOT_FOUND + exit receipt → FINISHED_UNVERIFIED）；改为按文档真实写入回执文件 |
| `test_ssh_timeout_in_recovery_does_not_lose_attempt` | 保留 | SSH 传输超时下 attempt 持久且为 UNKNOWN |

## 契约覆盖差异与疑似生产问题

- **intent_key v2**：`Intent.intent_key()` 的实际输入为 `command` / `workdir` / `input_manifest` / `expected_artifacts`（名称与路径模式）。产物字段变化也会改变 key，这与用户描述中"改命令/workdir/input_manifest 才变"不完全一致（产物变化在语义上也是"改了计算内容"）。`resources` / `time_limit` / `run_id` / `attempt` / 时间戳 / `job_id` / `labels` 中，`resources`/`time_limit` 通过 `ResourceSpec` + `submit()` 验证不参与 key；`run_id`/`labels`/`job_id`/时间戳无公开输入入口，不做直接验证。
- **多匹配且已取得 job_id**：从 `QUEUED` 状态对账遇多匹配时，`reconcile()` 返回 `NEEDS_RECONCILE`，但 `find_active_attempt()` 仍保留原 `QUEUED`+job_id，再次 `submit()` 复用同一 attempt 且 sbatch 仍为 1 次。**已修复（用户批准）**：`runledger/ledger.py` 的 `reconcile()` 在多匹配时把 attempt 写成 `NEEDS_RECONCILE`，保留原 job_id 作为证据、不择一；`tests/test_recovery.py::test_multi_match_from_queued_needs_reconcile` 现在同时断言账本读回状态、job_id 保留、再次 submit 不重提。
- **strict xfail**：回执回退特性（docs/planning/08-ssh-and-local-backend.md §4）未实现，保留 strict xfail 以在该特性落地时转为失败。
