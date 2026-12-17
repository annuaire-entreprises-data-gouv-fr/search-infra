import logging

from airflow.sdk import task

from data_pipelines_annuaire.config import (
    RNE_DATABASE_LOCATION,
    SIRENE_DATABASE_LOCATION,
)
from data_pipelines_annuaire.helpers.sqlite_client import SqliteClient
from data_pipelines_annuaire.workflows.data_pipelines.etl.sqlite.queries.nom_domaine import (
    create_table_nom_domaine_query,
)

logger = logging.getLogger(__name__)


@task
def create_nom_domaine_table():
    with SqliteClient(SIRENE_DATABASE_LOCATION) as sqlite_client:
        sqlite_client.connect_to_another_db(RNE_DATABASE_LOCATION, "db_rne")
        # rne.db has a nom_domaine table too
        # so every statement targets main explicitly
        sqlite_client.drop_table("main.nom_domaine")
        sqlite_client.execute(create_table_nom_domaine_query)
        sqlite_client.execute(
            "CREATE INDEX main.idx_siren_nom_domaine ON nom_domaine (siren)"
        )
        sqlite_client.detach_database("db_rne")
        count = sqlite_client.get_table_count("nom_domaine")
        logger.info(f"{count} noms de domaine copied from the RNE")
