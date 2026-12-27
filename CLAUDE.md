# batch

Iceberg 테이블을 날짜 구간 단위로 다시 계산해 대조하거나 교체하는 Spark 잡과, 테이블의 컴팩션·스냅숏 만료·되돌리기 잡, 이것들을 제출하는 Airflow DAG다. Spark와 Airflow는 클러스터가 아니라 호스트에서 돈다(메인 레포 ADR-0011).
요구사항은 메인 레포의 변경 016(`../../docs/changes/016-batch-reprocess-compaction/`)에 있다. 현재 동작 문서 `BATCH.md`는 변경을 마무리할 때 생긴다.

## 구조

| 경로 | 내용 |
| --- | --- |
| `src/tidelake_batch/jobs/<잡>/` | 잡 하나가 패키지 하나다. `__main__.py`(진입점, 커버리지 제외), `config.py`(인자와 설정), `job.py`(주입한 세션으로 읽기→계산→대조·쓰기), 데이터 잡은 `transform.py`(DataFrame→DataFrame 순수 함수)와 `schema.py`를 더 둔다 |
| `jobs/rebuild_silver`, `rebuild_gold`, `merge_cdc` | 재처리 잡(BATCH-R1~R7). `--mode verify`는 대조만, `replace`는 대상 구간을 교체한다 |
| `jobs/compact_table`, `expire_snapshots`, `rollback_table` | 유지보수 잡(BATCH-R10~R13, R16) |
| `jobs/args.py`, `launch.py`, `reprocess.py` | 잡끼리 같이 쓰는 인자 해석, 실행 틀(실패하면 종료 코드 1), 재처리의 대조·교체 흐름 |
| `src/tidelake_batch/tables/` | Iceberg 읽기·교체·프로시저 호출 어댑터와 테이블 이름 목록. 잡은 테이블 이름과 SQL을 여기서만 얻는다 |
| `src/tidelake_batch/quality/` | 행 집합 비교(양방향 `exceptAll`)와 결과 한 줄 |
| `src/tidelake_batch/submit.py` | DAG 태스크의 셸 명령 조립. Airflow 템플릿은 그대로 두고 나머지 값만 따옴표로 감싼다 |
| `src/tidelake_batch/config.py`, `session.py` | 접속 설정(환경변수)과 Spark 설정 묶음, 세션 생성(`session.py`는 커버리지 제외) |
| `src/tidelake_batch/model.py` | 날짜 구간, 모드 값 객체 |
| `src/tidelake_batch/contract.py` | 계약(0.7.0)에서 생성한 gold 테이블(키, 버전 컬럼, 컬럼)·CDC 원천·이벤트 필드. 직접 고치지 않는다 |
| `dags/` | `rebuild_behavior`, `rebuild_cdc`, `maintain_tables`. 정의만 있다 |
| `contracts.lock`, `tools/generate_types.py` | 맞추는 `contracts`의 버전과 커밋, 그 커밋에서 타입 생성 |
| `tests/integration/` | 임시 디렉터리의 hadoop 카탈로그 위에서 교체·충돌·유지보수를 실제 Iceberg로 검증 |

## 명령

JDK 21이 필요하다(`JAVA_HOME`). 처음 Spark를 띄울 때 Iceberg jar를 Maven Central에서 `~/.ivy2.5.2`로 받는다.

```bash
uv run python -m tidelake_batch.jobs.rebuild_silver --start 2026-12-27 --end 2026-12-28 --mode verify
uv run python -m tidelake_batch.jobs.rebuild_gold --start 2026-12-27 --end 2026-12-28 --mode replace
uv run python -m tidelake_batch.jobs.merge_cdc --table products --mode verify
uv run python -m tidelake_batch.jobs.compact_table --table gold.behavior_counts_1m --before 2026-12-27
uv run python -m tidelake_batch.jobs.compact_table --table silver.products   # 시각 컬럼이 없는 테이블은 전체
uv run python -m tidelake_batch.jobs.expire_snapshots --table silver.products \
  --older-than 2026-12-20 --retain-last 20
uv run python -m tidelake_batch.jobs.rollback_table --table silver.products --snapshot-id <번호>
AIRFLOW_HOME=$PWD/.airflow uv run airflow db migrate                 # 메타데이터 DB(SQLite)
AIRFLOW_HOME=$PWD/.airflow AIRFLOW__CORE__DAGS_FOLDER=$PWD/dags AIRFLOW__CORE__LOAD_EXAMPLES=False \
  uv run airflow dags test rebuild_behavior 2026-12-28               # 2026-12-27 하루를 처리한다
uv run pytest                      # 테스트와 커버리지 하한(90%, 분기 포함). 약 2분
uv run mypy && ruff check . && ruff format --check .
uv run lint-imports                # 의존 방향 검사
uv run python tools/generate_types.py   # 계약에서 타입 다시 만들기
python3 .claude/harness/check.py   # 하네스 배포 파일이 고쳐지지 않았는지
```

작업을 끝내기 전에 모두 돌리고 결과를 그대로 보고한다.

## 이 레포의 규칙

공통 작업 규칙은 메인 레포 `CLAUDE.md`에, 구조와 테스트는 `.claude/rules/`(`batch.md`, `python.md`)에 있다. 여기에는 자주 틀리는 것만 적는다.

- **결과는 테이블마다 한 줄이다.** `job=.. mode=.. table=.. input=.. output=.. differing=.. previous_snapshot=..`. 메인 레포의 e2e가 이 줄을 읽는다. 형식을 바꾸면 e2e도 함께 고친다.
- **교체는 읽은 스냅숏에서 직렬 검증으로 커밋한다.** `isolation-level=serializable`과 `validate-from-snapshot-id`를 빼면 읽은 뒤 들어온 스트리밍 커밋을 덮어쓴다(BATCH-R7).
- **대조는 계약의 필드만 비교한다.** silver 이벤트의 Kafka 위치 셋은 스트리밍과 다를 수 있다.
- **`airflow dags test <DAG> D`는 D 전날을 처리한다.** DAG는 `CronDataIntervalTimetable`을 쓰고, 수동 실행의 데이터 구간은 [D-1, D)다. 문자열 `"@daily"`로 바꾸면 구간 길이가 0이 되어 잡이 인자를 거절한다.
- **`expire_snapshots`의 `--retain-last`는 10 이상이다.** Flink의 Iceberg 커미터는 스냅숏 요약의 체크포인트 번호로 같은 커밋을 다시 하지 않으므로, Flink가 쓴 스냅숏이 모두 만료되면 안 된다.
- **유지보수 대상과 재처리 대상은 다르다.** `tables.MAINTAINED`는 계약의 gold 테이블 전부를 자동으로 담아 `maintain_tables`가 돈다(BATCH-R14). `rebuild_gold`는 silver만으로 계산되는 두 테이블만 다시 쓴다. `gold.session_funnel`(GOLD-R4)과 `gold.category_activity_1m`(상품·주문과의 시점 결합, 변경 014)은 넣지 않는다.
- **잡에서 테이블을 만들거나 컬럼을 바꾸지 않는다.** 계정 `batch`에는 그 권한이 없다. 테스트의 DDL은 `tests/integration/conftest.py`에만 있다.
- `transform`, `quality`, `submit`은 `tables`, `session`을 import하지 않고, 패키지 전체가 `airflow`를 import하지 않는다(import-linter).
- 접속 정보를 코드나 파일에 적지 않는다. `.env` 계열 파일은 읽지 않는다.
- `.harness.lock`에 적힌 파일(`.claude/`, `CONSTRAINTS.md`, `ruff.toml`, CI 워크플로, `lefthook.yml`)은 메인 레포에서 배포된 것이다. 여기서 고치지 않는다.
