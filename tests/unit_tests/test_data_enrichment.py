import json

import pytest

from data_pipelines_annuaire.workflows.data_pipelines.elasticsearch.data_enrichment import (
    format_dirigeants_pm,
    format_personnes_physiques,
    format_slug,
)


@pytest.mark.parametrize(
    "statut_diffusion, nature_juridique, est_protege_legacy, expected",
    [
        ("O", "5710", False, "societe-dupont-sd-123456789"),
        ("O", "5710", True, "societe-dupont-sd-123456789"),
        ("P", "5710", False, "societe-dupont-123456789"),
        ("O", "1000", False, "societe-dupont-sd-123456789"),
        ("P", "1000", False, "123456789"),
        ("O", "1000", True, "123456789"),
        ("O", "2110", True, "123456789"),
        ("O", None, True, "societe-dupont-sd-123456789"),
    ],
)
def test_format_slug(statut_diffusion, nature_juridique, est_protege_legacy, expected):
    slug = format_slug(
        "societe dupont",
        "123456789",
        sigle="SD",
        statut_diffusion=statut_diffusion,
        nature_juridique_unite_legale=nature_juridique,
        est_protege_legacy=est_protege_legacy,
    )
    assert slug == expected


DIRIGEANTS_PP = json.dumps(
    [
        {
            "siren": "123456789",
            "nom": "DUPONT",
            "nom_usage": None,
            "prenoms": "JEAN",
            "date_de_naissance": "1980-01",
            "nationalite": "Française",
            "role_description": "Président",
            "date_mise_a_jour": "2026-01-01",
            "est_protege": 0,
        },
        {
            "siren": "123456789",
            "nom": "MARTIN",
            "nom_usage": None,
            "prenoms": "MARIE",
            "date_de_naissance": "1975-06",
            "nationalite": "Française",
            "role_description": "Directeur général",
            "date_mise_a_jour": "2026-01-01",
            "est_protege": 0,
        },
    ]
)


def test_format_personnes_physiques_diffusible():
    dirigeants, liste_dirigeants = format_personnes_physiques(DIRIGEANTS_PP)
    assert sorted(liste_dirigeants) == ["JEAN DUPONT", "MARIE MARTIN"]
    assert {d["nom"] for d in dirigeants} == {"DUPONT", "MARTIN"}


def test_format_personnes_physiques_diffusion_partielle():
    dirigeants, liste_dirigeants = format_personnes_physiques(
        DIRIGEANTS_PP, ["SOCIETE DIRIGEANTE"], est_diffusion_partielle=True
    )
    assert liste_dirigeants == ["SOCIETE DIRIGEANTE"]
    # Both dirigeants are kept so search-api still return their roles
    assert sorted(d["role"] for d in dirigeants) == ["Directeur général", "Président"]
    for dirigeant in dirigeants:
        for field in ("nom", "prenoms", "date_de_naissance", "nationalite"):
            assert dirigeant[field] is None


DIRIGEANTS_PM = json.dumps(
    [
        {
            "siren": "123456789",
            "siren_dirigeant": "987654321",
            "denomination": "SOCIETE DIRIGEANTE",
            "role_description": "Président de SAS",
            "forme_juridique": "SAS",
            "date_mise_a_jour": "2026-01-01",
        }
    ]
)


def test_format_dirigeants_pm_are_added_to_liste_dirigeants():
    dirigeants, liste_dirigeants = format_dirigeants_pm(DIRIGEANTS_PM, ["JEAN DUPONT"])
    assert sorted(liste_dirigeants) == ["JEAN DUPONT", "SOCIETE DIRIGEANTE"]
    assert dirigeants[0]["denomination"] == "SOCIETE DIRIGEANTE"
