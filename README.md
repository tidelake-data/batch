# batch

[tidelake-data/platform](https://github.com/tidelake-data/platform)의 Iceberg 테이블을 다시 계산하고 관리하는 Spark 잡과 Airflow DAG다. 스트리밍 잡이 만든 결과를 같은 규칙으로 다시 계산해 대조하거나 교체하고, 작은 파일을 합치고 오래된 스냅숏을 지운다.

```
bronze.behavior_events ──rebuild_silver──▶ silver.behavior_events ──rebuild_gold──▶ gold 구간 테이블 둘
bronze.cdc_<테이블>    ──merge_cdc──────▶ silver.<테이블>
모든 테이블            ──compact_table, expire_snapshots (maintain_tables DAG), rollback_table(손으로)
```

맞추는 계약은 `contracts` 0.7.0(`contracts.lock`)이다. 유지보수 대상은 bronze 넷, silver 넷, 계약의 gold 테이블 넷(`gold.behavior_counts_1m`, `gold.product_activity_1m`, `gold.session_funnel`, `gold.category_activity_1m`)이고, 계약에 gold 테이블이 늘면 목록과 DAG에 자동으로 들어간다.

## 하는 일

- **대조와 교체**: 재처리 잡은 날짜 구간(UTC)을 다시 계산한다. `verify`는 테이블을 바꾸지 않고 다른 행 수를 출력하며, 다르면 실패로 끝난다. `replace`는 대상 구간만 교체하고, 읽은 뒤 그 구간에 다른 커밋이 생기면 교체하지 않고 실패한다.
- **멱등성**: 같은 인자로 다시 돌리면 결과가 같다. 처리 구간은 인자로만 받는다.
- **유지보수**: 파티션마다 작은 파일과 위치 삭제 파일을 합치고, 지정한 시각보다 오래된 스냅숏을 최근 N개(10 이상)만 남기고 지운다. 잘못된 커밋은 스냅숏 번호로 되돌린다.

결과는 테이블마다 한 줄(`job=.. mode=.. table=.. input=.. output=.. differing=.. previous_snapshot=..`)로 출력한다.

## 아직 없는 것

- **`gold.session_funnel`의 재처리**: 값이 도착 순서에 따른 세션 종료에 달려 있어(GOLD-R4) silver만으로 같은 값을 계산하지 못한다.
- **`gold.category_activity_1m`의 재처리**: 이벤트를 그 시각의 상품 정보와 주문(bronze CDC의 변경 이력)에 시점 결합한 값이라(변경 014) silver 이벤트만으로 다시 계산하지 못한다. `rebuild_gold`는 이 테이블을 다시 쓰지 않는다. 컴팩션·스냅숏 만료·되돌리기는 다른 테이블과 같이 한다.
- 교체한 gold 값을 ClickHouse에 다시 싣는 일, 고아 파일 정리(`remove_orphan_files`).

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
