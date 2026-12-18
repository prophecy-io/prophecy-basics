"""RunningTotal: the BigQuery alert tells the user an order is required."""
import json

CODE = "{{ prophecy_basics.RunningTotal(['t'], [], ['amt'], 'RunTot_', []) }}"


def test_bigquery_alert_says_order_is_required(reopen):
    gem, _ = reopen(CODE)
    dialog = json.dumps(gem.dialog().json())
    assert "BigQuery" in dialog and "add at least one column" in dialog
    assert "non-deterministic" not in dialog
