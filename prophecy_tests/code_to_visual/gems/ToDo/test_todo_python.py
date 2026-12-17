import re
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[4] / "gems"))
from ToDo import ToDo  # noqa: E402


def run_python(message):
    gem = ToDo()
    gem.props = ToDo.ToDoProperties(diag_message=message)
    gem.applyPython(None)


def test_python_version_fails_with_the_message():
    with pytest.raises(Exception, match=re.escape("ToDo: fix this later")):
        run_python("fix this later")


@pytest.mark.parametrize("message", [None, ""])
def test_python_version_fails_without_a_message(message):
    with pytest.raises(Exception, match=re.escape("ToDo: No diagnostic provided.")):
        run_python(message)
