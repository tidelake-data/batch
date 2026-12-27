"""계약에서 생성한 컬럼 정의가 고정한 커밋과 맞는지, 생성 도구가 정의를 제대로 옮기는지 본다."""

import json
from pathlib import Path

import generate_types
import pytest

EVENT = json.dumps(
    {
        "type": "record",
        "name": "Sample",
        "fields": [
            {"name": "id", "type": {"type": "string", "logicalType": "uuid"}},
            {"name": "at", "type": {"type": "long", "logicalType": "timestamp-millis"}},
        ],
    }
)
GOLD = json.dumps(
    {
        "type": "record",
        "name": "Count",
        "fields": [{"name": "window_start", "type": "long"}, {"name": "n", "type": "long"}],
    }
)


def test_generated_contract_matches_the_pinned_commit() -> None:
    """커밋된 생성물이 contracts.lock의 스키마에서 다시 만든 것과 같다."""
    assert generate_types.main(["--check"]) == 0


def test_check_fails_when_the_generated_file_is_stale(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    stale = tmp_path / "contract.py"
    stale.write_text("# 옛 생성물\n", encoding="utf-8")
    monkeypatch.setattr(generate_types, "TARGET", stale)

    assert generate_types.main(["--check"]) == 1
    assert "다시 돌린다" in capsys.readouterr().err


def test_main_rewrites_the_generated_file(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    committed = generate_types.TARGET.read_text(encoding="utf-8")
    target = tmp_path / "contract.py"
    monkeypatch.setattr(generate_types, "TARGET", target)

    assert generate_types.main([]) == 0

    assert target.read_text(encoding="utf-8") == committed


def test_render_lists_event_fields_gold_tables_and_cdc_sources() -> None:
    sources = [
        generate_types.Source(
            name="db.public.items",
            primary_key=("item_id",),
            columns=(("item_id", "text"), ("updated_at", "timestamptz")),
        )
    ]

    gold = [generate_types.Gold("gold.counts", ("window_start",), "n", GOLD)]

    rendered = generate_types.render(EVENT, gold, sources, "abc")

    assert 'EVENT_FIELDS: Final = ("id", "at")' in rendered
    assert (
        'GoldTable(name="gold.counts", key=("window_start",), version="n", '
        'columns=("window_start", "n"))' in rendered
    )
    assert 'table="items"' in rendered
    assert 'primary_key=("item_id",)' in rendered
    assert 'columns=("item_id", "updated_at")' in rendered
    assert 'timestamp_columns=("updated_at",)' in rendered


def test_gold_tables_read_the_version_column_and_default_to_event_count() -> None:
    """tables.toml의 version은 선택 항목이고 없으면 event_count다(contracts 0.7.0)."""
    listed = {
        "gold.counts": {"schema": "counts.avsc", "key": ["window_start"]},
        "gold.shrinking": {
            "schema": "shrinking.avsc",
            "key": ["window_start", "category"],
            "version": "emitted_at",
        },
    }

    gold = generate_types.gold_tables(listed, lambda path: f"<{path}>")

    assert gold == [
        generate_types.Gold("gold.counts", ("window_start",), "event_count", "<counts.avsc>"),
        generate_types.Gold(
            "gold.shrinking", ("window_start", "category"), "emitted_at", "<shrinking.avsc>"
        ),
    ]
