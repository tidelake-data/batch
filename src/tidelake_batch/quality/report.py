"""재처리 잡 하나의 결과. 결과 줄은 메인 레포의 e2e와 런북이 읽는다(형식을 바꾸면 함께 고친다)."""

from dataclasses import dataclass

from tidelake_batch.model import Mode


def _text(value: int | None) -> str:
    return "none" if value is None else str(value)


@dataclass(frozen=True, slots=True)
class MaintenanceResult:
    """유지 잡 하나의 결과. 실행 전후의 파일 수나 스냅숏 수를 한 줄로 남긴다(design "성능 목표")."""

    job: str
    table: str
    counts: tuple[tuple[str, int | None], ...]

    @property
    def ok(self) -> bool:
        # 프로시저가 실패하면 예외로 끝난다. 결과가 나왔으면 성공이다.
        return True

    def line(self) -> str:
        fields = " ".join(f"{name}={_text(value)}" for name, value in self.counts)
        return f"job={self.job} table={self.table} {fields}"


@dataclass(frozen=True, slots=True)
class RunResult:
    job: str
    mode: Mode
    table: str
    input_rows: int
    output_rows: int
    differing: int
    # 교체 전의 스냅숏. 되돌릴 때 rollback_table에 넘긴다. 테이블에 스냅숏이 없으면 None이다.
    previous_snapshot: int | None

    @property
    def ok(self) -> bool:
        """대조는 다른 행이 없어야 성공이다. 교체는 다른 행을 고치는 일이라 차이와 무관하다."""
        return self.mode is Mode.REPLACE or self.differing == 0

    def line(self) -> str:
        previous = _text(self.previous_snapshot)
        return (
            f"job={self.job} mode={self.mode} table={self.table} input={self.input_rows} "
            f"output={self.output_rows} differing={self.differing} previous_snapshot={previous}"
        )
