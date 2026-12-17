"""Sample: the random seed box is offered for every mode that draws random rows, including "1 in N chance per row"."""
import json

CODE = "{{ prophecy_basics.Sample(['source'], '', 'sampleDataset', [], 1002, 'oneInN', 4) }}"


def test_dialog_offers_the_seed_for_one_in_n(reopen):
    gem, _ = reopen(CODE)
    assert json.dumps(gem.dialog().json()).count("Random Seed for Sample") == 3


def test_seed_is_passed_to_the_macro(reopen):
    gem, props = reopen(CODE)
    assert props.randomSeed == 1002
    assert "1002,'oneInN',4" in gem.apply(props)
