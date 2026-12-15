import importlib.util
import pathlib

import pytest

PLUGIN_ROOT = pathlib.Path(__file__).resolve().parents[2]


@pytest.fixture(scope='module')
def pii():
    spec = importlib.util.spec_from_file_location('pii_masking', PLUGIN_ROOT / 'utils' / 'pii_masking.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.mark.parametrize('text', [
    'write to jane.doe@example.com today',
    'call +375 29 123-45-67 please',
    'card 4111 1111 1111 1111',
    'IBAN DE89 3704 0044 0532 0130 00',
    'server 10.20.30.40',
])
def test_personal_data_is_redacted(pii, text):
    assert pii.PII_MASK in pii.mask_pii(text)


@pytest.mark.parametrize('text', ['score 95.07 on version 13', 'run 84 case 3', 'in 2024 we had 42 users'])
def test_ordinary_numbers_are_kept(pii, text):
    assert pii.mask_pii(text) == text


def test_non_strings_pass_through(pii):
    assert pii.mask_pii(None) is None and pii.mask_pii(7) == 7
