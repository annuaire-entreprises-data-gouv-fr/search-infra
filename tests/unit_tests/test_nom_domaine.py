import sqlite3

from data_pipelines_annuaire.workflows.data_pipelines.etl.sqlite.queries.nom_domaine import (
    create_table_nom_domaine_query,
)


def test_create_table_nom_domaine_keeps_raw_values_without_emails():
    connection = sqlite3.connect(":memory:")
    connection.execute("ATTACH DATABASE ':memory:' AS db_rne")
    connection.execute("CREATE TABLE db_rne.nom_domaine (siren, nom_domaine)")
    connection.executemany(
        "INSERT INTO db_rne.nom_domaine VALUES ('123456789', ?)",
        [
            ("https://www.BelAmi.fr/",),
            ("aucun",),
            ("guy@belami.fr",),
            ("belami.fr / contact@belami.fr",),
            ("  ",),
            (None,),
        ],
    )
    connection.execute(create_table_nom_domaine_query)
    rows = connection.execute("SELECT nom_domaine FROM main.nom_domaine").fetchall()
    assert rows == [("https://www.BelAmi.fr/",), ("aucun",)]
