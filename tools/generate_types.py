"""고정한 contracts 커밋의 정의에서 테이블의 컬럼과 키를 생성한다.

    uv run python tools/generate_types.py            # 생성물을 다시 쓴다
    uv run python tools/generate_types.py --check    # 생성물이 최신인지 확인만 한다

contracts 레포는 옆 폴더(../contracts)나 CONTRACTS_DIR에서 찾는다.
"""

import json
import os
import subprocess
import sys
import tomllib
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
TARGET = ROOT / "src/tidelake_batch/contract.py"
TOPIC = "commerce.behavior.v1"
TIMESTAMPTZ = "timestamptz"
# tables.toml의 version은 선택 항목이다. 없으면 event_count다(contracts 0.7.0, ENRICHOPS-R1).
DEFAULT_VERSION = "event_count"


@dataclass(frozen=True, slots=True)
class Gold:
    """tables.toml의 gold 테이블 하나. schema는 Avro 스키마의 본문이다."""

    name: str
    key: tuple[str, ...]
    version: str
    schema: str


@dataclass(frozen=True, slots=True)
class Source:
    """sources.toml의 원천 테이블 하나. columns는 (이름, 원천 타입)의 순서 목록이다."""

    name: str
    primary_key: tuple[str, ...]
    columns: tuple[tuple[str, str], ...]


def _tuple(values: Sequence[str]) -> str:
    joined = ", ".join(f'"{value}"' for value in values)
    # 값이 하나면 튜플이 되게 쉼표를 붙인다.
    return f"({joined}{',' if len(values) == 1 else ''})"


def _field_names(schema_text: str) -> tuple[str, ...]:
    return tuple(field["name"] for field in json.loads(schema_text)["fields"])


def gold_tables(listed: Mapping[str, Mapping[str, Any]], read: Callable[[str], str]) -> list[Gold]:
    """tables.toml의 [tables]를 Gold로 옮긴다. read는 계약 레포의 경로를 받아 본문을 준다."""
    return [
        Gold(
            name=name,
            key=tuple(meta["key"]),
            version=meta.get("version", DEFAULT_VERSION),
            schema=read(meta["schema"]),
        )
        for name, meta in listed.items()
    ]


def render(
    event_schema: str,
    gold: Sequence[Gold],
    sources: Sequence[Source],
    commit: str,
) -> str:
    """이벤트의 필드, gold 테이블(이름, 키, 버전 컬럼, 스키마), 원천 테이블을 상수로 옮긴다."""
    lines = [
        f'"""contracts {commit}의 topics.toml, tables.toml, sources.toml과 스키마에서 생성했다.',
        "",
        "직접 고치지 않는다. 다시 만들기: uv run python tools/generate_types.py",
        '"""',
        "",
        "from dataclasses import dataclass",
        "from typing import Final",
        "",
        "",
        "@dataclass(frozen=True, slots=True)",
        "class GoldTable:",
        "    name: str",
        "    key: tuple[str, ...]",
        "    # ClickHouse 사본이 키마다 남길 행을 가리는 컬럼(tables.toml의 version).",
        "    version: str",
        "    columns: tuple[str, ...]",
        "",
        "",
        "@dataclass(frozen=True, slots=True)",
        "class CdcSource:",
        "    table: str",
        "    primary_key: tuple[str, ...]",
        "    columns: tuple[str, ...]",
        "    timestamp_columns: tuple[str, ...]",
        "",
        "",
        f"# {TOPIC}의 필드. 행동 이벤트의 bronze와 silver는 뒤에 Kafka 위치 셋을 둔다.",
        f"EVENT_FIELDS: Final = {_tuple(_field_names(event_schema))}",
        "",
        "GOLD_TABLES: Final = (",
    ]
    for table in gold:
        columns = _tuple(_field_names(table.schema))
        lines.append(
            f'    GoldTable(name="{table.name}", key={_tuple(table.key)}, '
            f'version="{table.version}", columns={columns}),'
        )
    lines += [
        ")",
        "",
        "# 원천 테이블. silver.<table>의 컬럼은 columns 뒤에 source_lsn이다.",
        "CDC_SOURCES: Final = (",
    ]
    for source in sources:
        names = [name for name, _ in source.columns]
        times = [name for name, kind in source.columns if kind == TIMESTAMPTZ]
        lines += [
            "    CdcSource(",
            f'        table="{source.name.rsplit(".", 1)[-1]}",',
            f"        primary_key={_tuple(source.primary_key)},",
            f"        columns={_tuple(names)},",
            f"        timestamp_columns={_tuple(times)},",
            "    ),",
        ]
    lines.append(")")
    return "\n".join(lines) + "\n"


def contract_file(contracts: Path, commit: str, path: str) -> str:
    shown = subprocess.run(  # noqa: S603  # 고정된 git 명령이고 커밋 값은 레포의 잠금 파일에서 온다
        ["git", "-C", str(contracts), "show", f"{commit}:{path}"],  # noqa: S607
        capture_output=True,
        text=True,
        check=True,
    )
    return shown.stdout


def generate(root: Path, contracts: Path) -> str:
    commit = tomllib.loads((root / "contracts.lock").read_text(encoding="utf-8"))["commit"]
    topic = tomllib.loads(contract_file(contracts, commit, "topics.toml"))["topics"][TOPIC]
    event_schema = contract_file(contracts, commit, topic["schema"])
    tables = tomllib.loads(contract_file(contracts, commit, "tables.toml"))["tables"]
    gold = gold_tables(tables, lambda path: contract_file(contracts, commit, path))
    listed = tomllib.loads(contract_file(contracts, commit, "sources.toml"))["sources"]
    sources = [
        Source(
            name=name,
            primary_key=tuple(meta["primary_key"]),
            columns=tuple((column["name"], column["type"]) for column in meta["columns"]),
        )
        for name, meta in listed.items()
    ]
    return formatted(render(event_schema, gold, sources, commit[:12]))


def formatted(text: str) -> str:
    """레포의 포맷 기준(ruff.toml)으로 맞춘다. 생성물도 포맷 검사를 받는다."""
    result = subprocess.run(  # noqa: S603  # 이 환경의 ruff에 고정된 인자만 넘긴다
        [sys.executable, "-m", "ruff", "format", "--stdin-filename", str(TARGET), "-"],
        input=text,
        capture_output=True,
        text=True,
        check=True,
        cwd=ROOT,
    )
    return result.stdout


def main(argv: list[str]) -> int:
    contracts = Path(os.environ.get("CONTRACTS_DIR", ROOT.parent / "contracts"))
    generated = generate(ROOT, contracts)
    if "--check" in argv:
        if TARGET.read_text(encoding="utf-8") != generated:
            print(
                "생성한 정의가 계약과 다르다. tools/generate_types.py를 다시 돌린다.",
                file=sys.stderr,
            )
            return 1
        return 0
    TARGET.write_text(generated, encoding="utf-8")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
