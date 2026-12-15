"""Regression tests proving snowflake IDs never pass through JSON numbers."""

from app.domain.schemas import BatchPushTaskStatus, TemplateCreateResponse


def test_template_response_serializes_large_id_as_string() -> None:
    response = TemplateCreateResponse(
        template_id="9007199254740993",
        shop_number=1,
        shard_db="coupon_db_0",
        shard_table="t_coupon_template_0",
        validation_trace=[],
    )

    assert response.model_dump(mode="json")["template_id"] == "9007199254740993"


def test_batch_status_serializes_large_ids_as_strings() -> None:
    status = BatchPushTaskStatus(
        task_id="9007199254740995",
        template_id="9007199254740993",
        status="PENDING",
    )

    payload = status.model_dump(mode="json")
    assert payload["task_id"] == "9007199254740995"
    assert payload["template_id"] == "9007199254740993"
