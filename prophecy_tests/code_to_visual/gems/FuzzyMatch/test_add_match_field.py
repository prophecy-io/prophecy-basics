"""FuzzyMatch: "Add Match Field" returns a new state and leaves the previous one untouched."""
from prophecy.cb.sql.Component import Component, NodePorts, SqlNodeMetadata


def test_add_match_field_does_not_change_the_previous_state(project):
    gem = project.gems[("prophecy_basics", "FuzzyMatch")].instance
    name_field = gem.AddMatchField(columnName="name", matchFunction="name")
    one_field = gem.FuzzyMatchProperties(matchFields=[name_field])
    before = Component(id="c1", component="FuzzyMatch", metadata=SqlNodeMetadata(label="FuzzyMatch"),
                       ports=NodePorts(inputs=[], outputs=[]), properties=one_field)

    after = gem.onButtonClick(before)

    assert after.properties.matchFields == [name_field, gem.AddMatchField()]
    assert before.properties.matchFields == [name_field]
