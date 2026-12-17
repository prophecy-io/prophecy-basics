"""FuzzyMatch: "Add Match Field" returns a new state and leaves the previous one untouched."""
from prophecy.cb.sql.Component import Component, NodePorts, SqlNodeMetadata



def test_add_match_field_does_not_change_the_previous_state(project):
    gem = project.gems[("prophecy_basics", "FuzzyMatch")].instance
    one_field = gem.FuzzyMatchProperties(matchFields=[gem.AddMatchField(columnName="name", matchFunction="name")])
    before = Component(id="c1", component="FuzzyMatch", metadata=SqlNodeMetadata(label="FuzzyMatch"),
                       ports=NodePorts(inputs=[], outputs=[]), properties=one_field)

    after = gem.onButtonClick(before)

    assert len(after.properties.matchFields) == 2
    assert len(before.properties.matchFields) == 1
