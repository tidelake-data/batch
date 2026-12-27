---
spec: 016   # 메인 레포 docs/changes/016-batch-reprocess-compaction/spec.md
repo: batch
---

# 016 작업 목록 (batch)

작업 하나는 요구사항 하나의 TDD 사이클이다. 실제 클러스터가 필요한 요구사항은 메인 레포의 e2e와 infra에서 검증한다.

| 작업 | 요구사항 | 통과해야 할 테스트 | 상태 |
| --- | --- | --- | --- |
| T1 | BATCH-R1 | `tests/jobs/rebuild_silver/test_transform.py::test_batch_r1_*` | 완료 |
| T2 | BATCH-R2 | `tests/jobs/rebuild_gold/test_transform.py::test_batch_r2_*` | 완료 |
| T3 | BATCH-R3 | `tests/jobs/merge_cdc/test_transform.py::test_batch_r3_*` | 완료 |
| T4 | BATCH-R4 | `tests/quality/test_compare.py`, `tests/quality/test_report.py`, `tests/jobs/test_launch.py`, `tests/integration/test_reprocess.py::test_batch_r4_*` | 완료 |
| T5 | BATCH-R5 | `tests/integration/test_reprocess.py::test_batch_r5_*` | 완료 |
| T6 | BATCH-R6 | `tests/integration/test_reprocess.py::test_batch_r6_replacing_twice_gives_the_same_rows_as_once` | 완료 |
| T7 | BATCH-R7 | `tests/integration/test_reprocess.py::test_batch_r7_*` | 완료 |
| T8 | BATCH-R10 | `tests/integration/test_maintenance.py::test_batch_r10_*` | 완료 |
| T9 | BATCH-R11 | `tests/integration/test_maintenance.py::test_batch_r11_*` | 완료 |
| T10 | BATCH-R13 | `tests/integration/test_maintenance.py::test_batch_r13_*`, `tests/jobs/test_configs.py::test_batch_r13_*` | 완료 |
| T11 | BATCH-R16 | `tests/integration/test_maintenance.py::test_batch_r16_rollback_restores_the_rows_of_the_snapshot` | 완료 |
| T12 | BATCH-R17 | `tests/dags/test_dags.py::test_batch_r17_*`, `tests/test_submit.py::test_batch_r17_*` (실제 클러스터의 `airflow dags test`는 대기) | 진행 중 |
| T13 | BATCH-R8 | 메인 `e2e/` (실제 클러스터) | 대기 |
| T14 | BATCH-R9 | 메인 `e2e/` (실제 클러스터) | 대기 |
| T15 | BATCH-R12 | 메인 `e2e/` (실제 클러스터의 동등 삭제 파일) | 대기 |
| T16 | BATCH-R14 | 메인 `e2e/` (스트리밍 중 유지보수) | 대기 |
| T17 | BATCH-R15 | 메인 `e2e/` (스트리밍 잡 재시작 횟수) | 대기 |
| T18 | BATCH-R18 | infra 정적·클러스터 테스트(계정 `batch`의 권한) | 대기 |
| T19 | BATCH-R10, R11, R14, R2 | contracts 0.7.0의 `gold.category_activity_1m`을 유지 대상에 넣고 재처리에서 뺀다: `tests/test_tables.py::test_batch_r14_*`, `tests/dags/test_dags.py::test_batch_r14_*`, `tests/jobs/test_configs.py::test_batch_r10_maintenance_jobs_accept_the_category_table`, `tests/integration/test_maintenance.py::test_batch_r11_maintaining_the_category_table_keeps_rows_that_went_down`, `tests/integration/test_reprocess.py::test_batch_r2_rebuild_gold_leaves_the_category_table_alone`, `tests/tools/test_generate_types.py::test_gold_tables_read_the_version_column_and_default_to_event_count` | 완료 |

## 마무리

- [ ] 이 레포의 작업이 모두 끝났다
- [ ] 이 파일에 섞여 든 메모를 제자리로 옮겼다
- [ ] 이 변경 폴더를 삭제했다(마지막 PR에 포함)
