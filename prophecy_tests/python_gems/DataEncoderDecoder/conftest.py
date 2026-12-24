import pytest
from unittest.mock import Mock
from DataEncoderDecoder import DataEncoderDecoder


@pytest.fixture
def create_gem():
    def _create(**kwargs):
        gem = DataEncoderDecoder()
        gem.props = Mock()

        gem.props.column_names = kwargs.get("column_names", [])
        gem.props.enc_dec_method = kwargs.get("enc_dec_method", "")
        gem.props.enc_dec_charSet = kwargs.get("enc_dec_charSet", "UTF-8")
        gem.props.new_column_add_method = kwargs.get("new_column_add_method", "inplace_substitute")
        gem.props.prefix_suffix_option = kwargs.get("prefix_suffix_option", "Prefix")
        gem.props.prefix_suffix_added = kwargs.get("prefix_suffix_added", "")

        return gem
    return _create
