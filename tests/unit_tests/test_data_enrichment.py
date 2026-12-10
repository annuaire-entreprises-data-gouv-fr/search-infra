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
            "date_demission": None,
            "qualite_artisan": None,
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
            "date_demission": None,
            "qualite_artisan": None,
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
            "date_demission": None,
        }
    ]
)


def test_format_dirigeants_pm_are_added_to_liste_dirigeants():
    dirigeants, liste_dirigeants = format_dirigeants_pm(DIRIGEANTS_PM, ["JEAN DUPONT"])
    assert sorted(liste_dirigeants) == ["JEAN DUPONT", "SOCIETE DIRIGEANTE"]
    assert dirigeants[0]["denomination"] == "SOCIETE DIRIGEANTE"


def dirigeant_pp(nom, prenoms, role_description, nom_usage=None, est_protege=0):
    return {
        "siren": "123456789",
        "nom": nom,
        "nom_usage": nom_usage,
        "prenoms": prenoms,
        "date_de_naissance": "1850-08",
        "nationalite": "Française",
        "role_description": role_description,
        "date_mise_a_jour": "2026-01-01",
        "est_protege": est_protege,
        "date_demission": None,
        "qualite_artisan": None,
    }


def test_format_personnes_physiques_sorts_by_displayed_name_and_role():
    dirigeants, _ = format_personnes_physiques(
        json.dumps(
            [
                dirigeant_pp("ZOLA", "EMILE", "Gérant"),
                dirigeant_pp("SECRET", "ANNE", "Gérant", est_protege=1),
                dirigeant_pp("MARTIN", "GUY", "Gérant", nom_usage="DE MAUPASSANT"),
                dirigeant_pp("ÉMILE", "JULES", "Liquidateur"),
                dirigeant_pp("ÉMILE", "JULES", "Associé"),
            ]
        )
    )
    assert [(d["nom"], d["role"]) for d in dirigeants] == [
        ("DE MAUPASSANT (MARTIN)", "Gérant"),
        ("ÉMILE", "Associé"),
        ("ÉMILE", "Liquidateur"),
        ("ZOLA", "Gérant"),
        (None, "Gérant"),
    ]


def test_format_dirigeants_pm_sorts_by_siren_denomination_and_role():
    def dirigeant_pm(siren_dirigeant, denomination, role_description):
        return {
            "siren": "123456789",
            "siren_dirigeant": siren_dirigeant,
            "denomination": denomination,
            "role_description": role_description,
            "forme_juridique": "SAS",
            "date_mise_a_jour": "2026-01-01",
            "date_demission": None,
        }

    dirigeants, _ = format_dirigeants_pm(
        json.dumps(
            [
                dirigeant_pm(
                    None, "AUDIT CONSEIL", "Commissaire aux comptes titulaire"
                ),
                dirigeant_pm("987654321", "SOCIETE B", "Président de SAS"),
                dirigeant_pm("123456780", "SOCIETE A", "Président de SAS"),
                dirigeant_pm("123456780", "SOCIETE A", "Directeur général"),
            ]
        )
    )
    assert [(d["siren"], d["role"]) for d in dirigeants] == [
        ("123456780", "Directeur général"),
        ("123456780", "Président de SAS"),
        ("987654321", "Président de SAS"),
        (None, "Commissaire aux comptes titulaire"),
    ]
