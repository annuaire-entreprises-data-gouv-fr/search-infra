import sqlite3

from data_pipelines_annuaire.workflows.data_pipelines.etl.data_fetch_clean.dirigeants import (
    preprocess_dirigeant_pm,
    preprocess_dirigeant_pp,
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
    conn.execute("CREATE TABLE dirigeant_pp (siren, nom, prenoms, nom_usage, role)")
    conn.executemany(
        "INSERT INTO dirigeant_pp VALUES ('123456789', 'de Maupassant', 'Guy', NULL, ?)",
        [("40",), ("75",), ("40",), (None,)],
    )
    result = preprocess_dirigeant_pp(conn.execute("SELECT * FROM dirigeant_pp"))
    assert result["nom"].tolist() == ["DE MAUPASSANT"] * 4
    assert result["role_description"].tolist() == [
        "Liquidateur",
        "Associé indéfiniment responsable",
        "Liquidateur",
        None,
    ]


def test_preprocess_dirigeant_pm_keeps_one_row_per_role():
    conn = sqlite3.connect(":memory:")
    conn.execute(
        "CREATE TABLE dirigeant_pm (siren, siren_dirigeant, denomination, role)"
    )
    conn.executemany(
        "INSERT INTO dirigeant_pm VALUES ('123456789', '987654321', 'Bel Ami', ?)",
        [("73",), ("71",), ("73",)],
    )
    result = preprocess_dirigeant_pm(conn.execute("SELECT * FROM dirigeant_pm"))
    assert result["denomination"].tolist() == ["BEL AMI"] * 3
    assert result["role_description"].tolist() == [
        "Président de SAS",
        "Commissaire aux comptes titulaire",
        "Président de SAS",
    ]
