import json

from streaming.classification import classify_messages


BASE_EVENT = {
    "schema_version": 1,
    "event_id": "event-1",
    "run_id": "run-1",
    "source_file_id": "file-1",
    "source_row_number": 1,
    "read_at": "2026-12-04T08:00:00+07:00",
    "fx_date": "2026-12-04",
    "transaction_date": "2002-02-28",
    "transaction_time": "08:00:00",
    "user_id": "0",
    "card_id": "0",
    "amount_usd": "134.09",
    "merchant_name": "-123",
    "merchant_city": "La Verne",
    "errors": None,
    "is_fraud": False,
}


def test_classifies_each_message_in_contract_order(spark):
    cases = [
        ({"is_fraud": None, "transaction_date": "2002-02-30"}, "INVALID_SCHEMA"),
        ({"is_fraud": "No"}, "INVALID_SCHEMA"),
        ({"schema_version": 2}, "INVALID_SCHEMA"),
        ({"merchant_name": " "}, "INVALID_SCHEMA"),
        ({"transaction_date": "2002-02-30", "amount_usd": "bad"}, "INVALID_DATE"),
        ({"transaction_time": "24:00:00"}, "INVALID_DATE"),
        ({"amount_usd": "bad", "is_fraud": True}, "INVALID_AMOUNT"),
        ({"amount_usd": "1.001"}, "INVALID_AMOUNT"),
        ({"amount_usd": "1000000000000000000.00"}, "INVALID_AMOUNT"),
        ({"is_fraud": True, "errors": "Bad PIN"}, "FRAUD"),
        ({"errors": "Bad PIN,Technical Glitch"}, "SOURCE_ERROR"),
        ({"amount_usd": "-5.00", "merchant_city": None}, "ACCEPTED"),
        ({"errors": ""}, "ACCEPTED"),
    ]
    expected = [(json.dumps(BASE_EVENT | changes), status) for changes, status in cases]
    expected.extend(
        [
            ('{"malformed":', "INVALID_SCHEMA"),
            (json.dumps({k: v for k, v in BASE_EVENT.items() if k != "card_id"}), "INVALID_SCHEMA"),
            (None, "INVALID_SCHEMA"),
        ]
    )
    messages = spark.createDataFrame([(raw,) for raw, _ in expected], "raw_value string")
    actual = classify_messages(messages).select("raw_value", "status").collect()

    assert len(actual) == len(expected)
    assert {(row.raw_value, row.status) for row in actual} == set(expected)
