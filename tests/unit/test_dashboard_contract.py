"""Static regression tests for lossless snowflake IDs in the dashboard."""

from pathlib import Path

WEB_FILE = Path(__file__).resolve().parents[2] / "web" / "index.html"


def test_dashboard_keeps_template_ids_as_strings() -> None:
    html = WEB_FILE.read_text(encoding="utf-8")

    assert "id='batch-template-id' type='text'" in html
    assert "id='claim-template-id' type='text'" in html
    assert 'byId("batch-template-id").value = String(data.template_id);' in html
    assert 'byId("claim-template-id").value = String(data.template_id);' in html
    assert 'byId("claim-stock").value = byId("tpl-stock").value;' in html
    assert 'const templateId = byId("claim-template-id").value.trim();' in html
    assert 'Number(byId("claim-template-id").value)' not in html


def test_dashboard_never_renders_untrusted_html() -> None:
    html = WEB_FILE.read_text(encoding="utf-8")

    assert "innerHTML" not in html
    assert "outerHTML" not in html
    assert "insertAdjacentHTML" not in html
