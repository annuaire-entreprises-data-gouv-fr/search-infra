import pytest

from data_pipelines_annuaire.workflows.data_pipelines.etl.data_fetch_clean.etablissements import (
    clean_code_aprm,
    combine_numero_voie,
    rank_code_aprm,
)

NaN = float("nan")


@pytest.mark.parametrize(
    "numero_voie, dernier_numero_voie, expected",
    [
        ("1", "3", "1-3"),
        ("10", "12", "10-12"),
        ("1", NaN, "1"),
        (NaN, "3", None),
        (NaN, NaN, None),
        ("5", NaN, "5"),
    ],
)
def test_combine_numero_voie(numero_voie, dernier_numero_voie, expected):
    assert combine_numero_voie(numero_voie, dernier_numero_voie) == expected


@pytest.mark.parametrize(
    "value, expected",
    [
        ("4321AB", "4321AB"),
        ("43.21A-B", "4321AB"),
        ("43.21 ab", "4321AB"),
        ("43.21A", None),
        ("4321ABC", None),
        ("", None),
        (None, None),
    ],
)
def test_clean_code_aprm(value, expected):
    assert clean_code_aprm(value) == expected


def test_rank_code_aprm_skips_invalid_codes_and_ranks_per_siret():
    activites = [
        ("12345678900011", "43.21A"),
        ("12345678900011", "43.21A-B"),
        ("12345678900011", "4322BC"),
        ("12345678900029", "4321AB"),
    ]
    assert list(rank_code_aprm(activites)) == [
        ("12345678900011", "4321AB", 1),
        ("12345678900011", "4322BC", 2),
        ("12345678900029", "4321AB", 1),
    ]
