from pathlib import Path

import pytest

from vigil_eval.cli import list_scenarios, main


def test_list_scenarios(tmp_path: Path) -> None:
    (tmp_path / "b.yaml").write_text("x: 1")
    (tmp_path / "a.yaml").write_text("x: 1")
    (tmp_path / "ignore.txt").write_text("")
    assert list_scenarios(tmp_path) == ["a.yaml", "b.yaml"]


def test_run_is_not_implemented(capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["run"]) == 2
    assert "not implemented" in capsys.readouterr().err
