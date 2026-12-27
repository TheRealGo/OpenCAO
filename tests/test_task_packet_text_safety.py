from __future__ import annotations

# ruff: noqa: RUF001 -- Unicode punctuation is the input under regression.
import unicodedata

import pytest

from cao_control_plane.errors import ValidationError
from cao_control_plane.projection import sanitize_operator_text
from cao_control_plane.service import _require_worker_safe_task_payload


@pytest.mark.parametrize("text", [
    "共有利用枠70%/30%を維持する。",
    "直近49%/10080分枠は単時点値である。",
    "現在0%/ordinaryUsageAllowed=true、上限を維持する。",
    "確認OK（内容を確認済み）／成果物PRを記録する。",
    "資料の作成」／成果物は社内20ページ版・提示用19ページ版のPPTX/PDF。",
    "PPTX/PDFとgain/lossを確認する。",
    "比較はRun10（入力）／Run11・Run12（出力）で行う。",
    "Compare A1(first)/A2(second)/A3.",
])
def test_task_packet_accepts_measurement_and_enumeration_prose(text):
    _require_worker_safe_task_payload({"instruction": text})


def test_operator_readback_keeps_label_comparison_and_redacts_its_source():
    assert sanitize_operator_text("Compare R1(source /private/file.txt)/R2") == (
        "Compare R1(source [path-redacted])/R2"
    )
    assert sanitize_operator_text("Compare R1(source)/R2/private/file.txt") == (
        "Compare R1(source)[path-redacted]"
    )
    assert sanitize_operator_text("Compare Sheet(old)/CSV(from /owner/file.txt)") == (
        "Compare Sheet(old)/CSV(from [path-redacted])"
    )


@pytest.mark.parametrize("text", [
    "入力なし／表入力（手動）／図解（補足）／CSV添付（標準）を比較した。",
    "Compare Sheet(manual)/File(imported)/Table(saved).",
])
def test_annotated_alternatives_survive_admission_and_readback(text):
    _require_worker_safe_task_payload({"instruction": text})
    assert sanitize_operator_text(text) == unicodedata.normalize("NFKC", text)


@pytest.mark.parametrize("text", [
    "GET /api/items を確認する。",
    "そのIDのGET /api/items を確認する。",
    "準備はPOST /api/items で行う。",
])
def test_task_packet_accepts_explicit_http_routes_in_japanese_prose(text):
    _require_worker_safe_task_payload({"instruction": text})


@pytest.mark.parametrize("text", [
    "対話用 /usage で残量を確認。",
    "スラッシュコマンド ／usage を確認。",
    "Run the slash command /usage twice.",
])
def test_explicit_usage_command_survives_admission_and_readback(text):
    _require_worker_safe_task_payload({"instruction": text})
    assert sanitize_operator_text(text) == unicodedata.normalize("NFKC", text)


@pytest.mark.parametrize("text", [
    "参照先 /usage",
    "対話用 /usage/cache",
    "対話用 /usage.log",
    "対話用 /usage-backup",
    "対話用 /private",
    "対話用\n/usage",
    "対話用 /usage と /owner/file.txt",
    "slash command /usage /private/data",
])
def test_command_context_does_not_exempt_paths(text):
    with pytest.raises(ValidationError, match="private locator"):
        _require_worker_safe_task_payload({"instruction": text})
    assert "[path-redacted]" in sanitize_operator_text(text)


@pytest.mark.parametrize("text", [
    "/owner/private/evidence.txt",
    "確認済み)/owner/private/evidence.txt",
    "50%/owner/private/evidence.txt",
    "0%/ordinaryUsageAllowed=true/private/evidence.txt",
    "記録済み）／秘密／証拠.txt",
    "読む「／秘密／証拠.txt」",
    "読む /秘密・資料/証拠.txt",
    "読む ~/private/evidence.txt",
    "読む file:///owner/private/evidence.txt",
    "読む https://localhost/private/evidence.txt",
    "そのIDのGET /Users/example/private/evidence.txt を確認する。",
    "準備はPOST /etc/private/evidence.txt で行う。",
    "TARGETGET /api/items",
    "_GET /api/items",
    "Compare Run1(first)/Run2/private/file.txt",
    "Compare Run1(first)/Run2.csv",
    "Compare Run1(first)/private",
    "Compare Run1(first /private/file.txt)/Run2",
    "形式（旧）／CSV添付（標準）／private/file.txt",
    "Compare Mode(old)/Sheet(draft).csv",
    "Compare Run1(old)/Run2(draft).csv",
    "形式（旧）／CSV添付（参照 /owner/file.txt）",
])
def test_task_packet_still_rejects_concrete_private_locators(text):
    with pytest.raises(ValidationError):
        _require_worker_safe_task_payload({"instruction": text})
