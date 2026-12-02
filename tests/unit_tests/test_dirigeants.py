import json

import pandas as pd

from data_pipelines_annuaire.workflows.data_pipelines.elasticsearch.data_enrichment import (
    format_dirigeants_pm,
    format_personnes_physiques,
)
from data_pipelines_annuaire.workflows.data_pipelines.etl.data_fetch_clean.dirigeants import (
    DIRIGEANT_PP_KEYS,
    group_roles,
)
from data_pipelines_annuaire.workflows.data_pipelines.rne.database.map_rne import (
    map_rne_dirigeant_pp_to_ul,
)
from data_pipelines_annuaire.workflows.data_pipelines.rne.database.rne_model import (
    DescriptionPersonne,
    Entrepreneur,
)


def personne(prenoms, date_de_naissance, role, role_description, date_demission=None):
    return {
        "siren": "123456789",
        "nom": "DE MAUPASSANT",
        "prenoms": prenoms,
        "nom_usage": None,
        "date_de_naissance": date_de_naissance,
        "nationalite": None,
        "date_mise_a_jour": "1893-07-06",
        "role": role,
        "role_description": role_description,
        "date_demission": date_demission,
    }


def roles_by_personne(df):
    return sorted(zip(df["prenoms"], df["role_description"]))


def test_group_roles_aggregates_distinct_roles():
    df = pd.DataFrame(
        [
            personne("GUSTAVE", "1821-12", "75", "Associé"),
            personne("GUY", "1850-08", "75", "Associé indéfiniment responsable"),
            personne("GUY", "1850-08", "40", "Liquidateur"),
        ]
    )
    result = group_roles(df, DIRIGEANT_PP_KEYS)
    assert roles_by_personne(result) == [
        ("GUSTAVE", "Associé"),
        ("GUY", "Liquidateur, Associé indéfiniment responsable"),
    ]
    assert sorted(result["role"]) == ["40, 75", "75"]


def test_group_roles_splits_duplicated_role():
    df = pd.DataFrame(
        [
            personne("GUY", "1850-08", "40", "Liquidateur"),
            personne("GUY", "1850-08", "75", "Associé indéfiniment responsable"),
            personne("GUY", "1850-08", "40", "Liquidateur"),
            personne("GUY", "1850-08", "40", "Liquidateur"),
        ]
    )
    result = group_roles(df, DIRIGEANT_PP_KEYS)
    assert roles_by_personne(result) == [
        ("GUY", "Liquidateur"),
        ("GUY", "Liquidateur"),
        ("GUY", "Liquidateur, Associé indéfiniment responsable"),
    ]


def test_group_roles_keeps_missing_keys():
    df = pd.DataFrame(
        [
            personne("GUY", None, "40", "Liquidateur"),
            personne("GUY", None, "75", "Associé indéfiniment responsable"),
            personne("GUY", "1850-08", "40", "Liquidateur"),
        ]
    )
    result = group_roles(df, DIRIGEANT_PP_KEYS)
    assert len(result) == 2
    assert set(result["role"]) == {"40, 75", "40"}


def test_group_roles_sets_null_role_when_missing():
    df = pd.DataFrame([personne("GUY", "1850-08", None, None)])
    result = group_roles(df, DIRIGEANT_PP_KEYS)
    assert result["role"].tolist() == [None]
    assert result["role_description"].tolist() == [None]


def test_group_roles_keeps_one_row_without_role():
    df = pd.DataFrame(
        [
            personne("GUY", "1850-08", None, None),
            personne("GUY", "1850-08", None, None),
            personne("GUY", "1850-08", "40", "Liquidateur"),
        ]
    )
    result = group_roles(df, DIRIGEANT_PP_KEYS)
    assert result["role"].tolist() == ["40"]


def test_group_roles_keeps_resigned_role_apart():
    df = pd.DataFrame(
        [
            personne("GUY", "1850-08", "30", "Gérant", date_demission="1890-06-30"),
            personne("GUY", "1850-08", "75", "Associé indéfiniment responsable"),
        ]
    )
    result = group_roles(df, DIRIGEANT_PP_KEYS)
    assert sorted(zip(result["role"], result["date_demission"].fillna(""))) == [
        ("30", "1890-06-30"),
        ("75", ""),
    ]


def test_format_dirigeants_index_date_demission_only_when_set():
    pp = personne("GUY", "1850-08", "30", "Gérant", date_demission="1890-06-30")
    pm = {
        "siren": "123456789",
        "siren_dirigeant": "987654321",
        "denomination": "BEL AMI",
        "role_description": "Président de SAS",
        "forme_juridique": "5710",
        "date_mise_a_jour": "1893-07-06",
    }
    personnes, _ = format_personnes_physiques(
        json.dumps(
            [pp | {"est_protege": 0}, pp | {"est_protege": 0, "date_demission": None}]
        )
    )
    dirigeants_pm, _ = format_dirigeants_pm(
        json.dumps(
            [pm | {"date_demission": "1890-06-30"}, pm | {"date_demission": None}]
        )
    )
    assert [d.get("date_demission") for d in personnes] == ["1890-06-30", None]
    assert "date_demission" not in personnes[1]
    assert [d.get("date_demission") for d in dirigeants_pm] == ["1890-06-30", None]
    assert "date_demission" not in dirigeants_pm[1]


def test_map_dirigeant_pp_stores_missing_names_as_null():
    stock = Entrepreneur(
        descriptionPersonne=DescriptionPersonne(nom="", nomUsage="", prenoms=[])
    )
    flux = Entrepreneur(descriptionPersonne=DescriptionPersonne())
    for entrepreneur in (stock, flux):
        dirigeant = map_rne_dirigeant_pp_to_ul(entrepreneur)
        assert (dirigeant.nom, dirigeant.nom_usage, dirigeant.prenoms) == (
            None,
            None,
            None,
        )


def test_map_dirigeant_pp_joins_prenoms():
    entrepreneur = Entrepreneur(
        descriptionPersonne=DescriptionPersonne(prenoms=["Henri", "", "René"])
    )
    assert map_rne_dirigeant_pp_to_ul(entrepreneur).prenoms == "Henri René"
