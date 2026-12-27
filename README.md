# batch

[tidelake-data/platform](https://github.com/tidelake-data/platform)의 Iceberg 테이블을 다시 계산하고 관리하는 Spark 잡과 Airflow DAG다. 스트리밍 잡이 만든 결과를 같은 규칙으로 다시 계산해 대조하거나 교체하고, 작은 파일을 합치고 오래된 스냅숏을 지운다.

```
bronze.behavior_events ──rebuild_silver──▶ silver.behavior_events ──rebuild_gold──▶ gold 구간 테이블 둘
bronze.cdc_<테이블>    ──merge_cdc──────▶ silver.<테이블>
모든 테이블            ──compact_table, expire_snapshots (maintain_tables DAG), rollback_table(손으로)
```

## 하는 일

- **대조와 교체**: 재처리 잡은 날짜 구간(UTC)을 다시 계산한다. `verify`는 테이블을 바꾸지 않고 다른 행 수를 출력하며, 다르면 실패로 끝난다. `replace`는 대상 구간만 교체하고, 읽은 뒤 그 구간에 다른 커밋이 생기면 교체하지 않고 실패한다.
- **멱등성**: 같은 인자로 다시 돌리면 결과가 같다. 처리 구간은 인자로만 받는다.
- **유지보수**: 파티션마다 작은 파일과 위치 삭제 파일을 합치고, 지정한 시각보다 오래된 스냅숏을 최근 N개(10 이상)만 남기고 지운다. 잘못된 커밋은 스냅숏 번호로 되돌린다.

결과는 테이블마다 한 줄(`job=.. mode=.. table=.. input=.. output=.. differing=.. previous_snapshot=..`)로 출력한다.

## 실행

Python 3.12, [uv](https://docs.astral.sh/uv/), JDK 21이 필요하다. 접속 정보는 환경변수로 받는다(이름은 `.env.example`). 로컬 클러스터는 [infra](https://github.com/tidelake-data/infra)의 `up.sh`가 띄우고 접속 정보를 만들어 준다.

```bash
uv sync
uv run python -m tidelake_batch.jobs.rebuild_silver --start 2026-12-27 --end 2026-12-28 --mode verify
uv run python -m tidelake_batch.jobs.merge_cdc --table orders --mode replace

export AIRFLOW_HOME=$PWD/.airflow AIRFLOW__CORE__DAGS_FOLDER=$PWD/dags AIRFLOW__CORE__LOAD_EXAMPLES=False
uv run airflow db migrate
uv run airflow dags test rebuild_behavior 2026-12-28   # 데이터 구간 [2026-12-27, 2026-12-28)
```

## 검사

```bash
uv run pytest            # 단위·통합 테스트(로컬 Spark와 임시 Iceberg 카탈로그), 커버리지 90% 이상
uv run mypy && uv run ruff check . && uv run ruff format --check . && uv run lint-imports
```
