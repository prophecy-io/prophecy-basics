"""Finance: help text describes the date columns the way the macro uses them.

The macro measures days from the first date column, not from the earliest date.
"""
import importlib.util
from pathlib import Path

GEM_PATH = Path(__file__).resolve().parents[4] / "gems" / "Finance.py"


def finance_tips():
    spec = importlib.util.spec_from_file_location("finance_gem", GEM_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.Finance.FUNCTION_TIPS


def test_help_text_does_not_call_the_first_date_the_earliest():
    for function_type, tip in finance_tips().items():
        assert "earliest date" not in tip, function_type
