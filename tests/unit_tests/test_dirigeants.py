import json
import sqlite3

import pytest

from data_pipelines_annuaire.workflows.data_pipelines.elasticsearch.data_enrichment import (
    format_dirigeants_pm,
    format_personnes_physiques,
)
from data_pipelines_annuaire.workflows.data_pipelines.etl.data_fetch_clean.dirigeants import (
    clean_qualite_artisan,
    preprocess_dirigeant_pm,
    preprocess_dirigeant_pp,
)
from data_pipelines_annuaire.workflows.data_pipelines.etl.sqlite.queries.dirigeants import (
    DATE_DEMISSION,
)
from data_pipelines_annuaire.workflows.data_pipelines.rne.database.map_rne import (
    map_rne_dirigeant_pp_to_ul,
)
from data_pipelines_annuaire.workflows.data_pipelines.rne.database.rne_model import (
    DescriptionPersonne,
    Entrepreneur,
)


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


def test_preprocess_dirigeant_pp_keeps_one_row_per_role():
    conn = sqlite3.connect(":memory:")
    conn.execute(
        "CREATE TABLE dirigeant_pp "
        "(siren, nom, prenoms, nom_usage, role, autre_role, qualite_artisan)"
    )
    conn.executemany(
        "INSERT INTO dirigeant_pp "
        "VALUES ('123456789', 'de Maupassant', 'Guy', NULL, ?, ?, ?)",
        [
            ("40", None, "MAITRE ARTISAN"),
            ("75", None, None),
            ("40", None, None),
            (None, None, None),
            ("99", "Censeur", None),
            ("99", None, None),
        ],
    )
    result = preprocess_dirigeant_pp(conn.execute("SELECT * FROM dirigeant_pp"))
    assert result["nom"].tolist() == ["DE MAUPASSANT"] * 6
    assert result["role_description"].tolist() == [
        "Liquidateur",
        "Associé indéfiniment responsable",
        "Liquidateur",
        None,
        "Censeur",
        "Autre",
    ]
    assert "autre_role" not in result
    assert result["qualite_artisan"].tolist() == ["Maître artisan"] + [None] * 5


def test_preprocess_dirigeant_pm_keeps_one_row_per_role():
    conn = sqlite3.connect(":memory:")
    conn.execute(
        "CREATE TABLE dirigeant_pm "
        "(siren, siren_dirigeant, denomination, role, autre_role)"
    )
    conn.executemany(
        "INSERT INTO dirigeant_pm VALUES ('123456789', '987654321', 'Bel Ami', ?, ?)",
        [("73", None), ("71", None), ("73", None), ("99", "Censeur")],
    )
    result = preprocess_dirigeant_pm(conn.execute("SELECT * FROM dirigeant_pm"))
    assert result["denomination"].tolist() == ["BEL AMI"] * 4
    assert result["role_description"].tolist() == [
        "Président de SAS",
        "Commissaire aux comptes titulaire",
        "Président de SAS",
        "Censeur",
    ]
    assert "autre_role" not in result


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
        "qualite_artisan": None,
    }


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


def test_date_demission_only_when_mention_demission_is_set():
    conn = sqlite3.connect(":memory:")
    conn.execute(
        "CREATE TABLE dirigeant_pp (mention_demission, date_mention_demission)"
    )
    conn.executemany(
        "INSERT INTO dirigeant_pp VALUES (?, ?)",
        [(1, "1890-06-30"), (0, "1890-06-30"), (None, "1890-06-30"), (None, None)],
    )
    rows = conn.execute(f"SELECT {DATE_DEMISSION} FROM dirigeant_pp").fetchall()
    assert rows == [("1890-06-30",), (None,), (None,), (None,)]


@pytest.mark.parametrize(
    "value, expected",
    [
        ("ARTISAN", "Artisan"),
        ("Artisan d'art", "Artisan en métier d'art"),
        ("MAITRE ARTISAN", "Maître artisan"),
        ("titre artisan maître", "Maître artisan"),
        ("  Maître   Artisan  ", "Maître artisan"),
        ("ARTISAN MAITRE D'ART", "Maître artisan en métier d'art"),
        ("Maître artisan métiers d'art", "Maître artisan en métier d'art"),
        ("SANS QUALIFICATION", None),
        ("Sans titre", None),
        ("", None),
        (None, None),
        ("Compagnon", "Compagnon"),
    ],
)
def test_clean_qualite_artisan(value, expected):
    assert clean_qualite_artisan(value) == expected
