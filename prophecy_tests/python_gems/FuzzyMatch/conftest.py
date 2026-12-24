import sys
from abc import ABC
from typing import Optional
import pytest
from unittest.mock import Mock

for module_name in ("prophecy.cb.sql.Component", "prophecy.cb.server", "prophecy.cb.server.base",
                    "prophecy.cb.server.base.ComponentBuilderBase"):
    sys.modules.setdefault(module_name, type(sys)(module_name))

sys.modules["prophecy.cb.server.base.ComponentBuilderBase"].ABC = ABC
sys.modules["prophecy.cb.server.base.ComponentBuilderBase"].Optional = Optional


class SubscriptableComponent(Mock):
    def __class_getitem__(cls, item):
        return cls


sys.modules["prophecy.cb.sql.MacroBuilderBase"].Component = SubscriptableComponent

from FuzzyMatch import FuzzyMatch


@pytest.fixture
def create_gem():
    def _create(**kwargs):
        gem = FuzzyMatch()
        gem.props = Mock()

        gem.props.mode = kwargs.get("mode", "PURGE")
        gem.props.sourceIdCol = kwargs.get("sourceIdCol", "")
        gem.props.recordIdCol = kwargs.get("recordIdCol", "id")
        gem.props.matchFields = [
            FuzzyMatch.AddMatchField(columnName=name, matchFunction=function)
            for name, function in kwargs.get("match_fields", [])
        ]
        gem.props.matchThresholdPercentage = kwargs.get("matchThresholdPercentage", 0)
        gem.props.includeSimilarityScore = kwargs.get("includeSimilarityScore", True)

        return gem
    return _create
