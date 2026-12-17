import logging

from airflow.sdk import task

from data_pipelines_annuaire.config import (
    RNE_DATABASE_LOCATION,
    SIRENE_DATABASE_LOCATION,
)
from data_pipelines_annuaire.helpers.sqlite_client import SqliteClient
from data_pipelines_annuaire.workflows.data_pipelines.etl.data_fetch_clean.etablissements import (
    rank_code_aprm,
)
from data_pipelines_annuaire.workflows.data_pipelines.etl.sqlite.queries.etablissements import (
    create_table_code_aprm_query,
    insert_code_aprm_query,
    select_rne_activites_code_aprm_query,
)

logger = logging.getLogger(__name__)


@task
def create_code_aprm_table():
    with SqliteClient(SIRENE_DATABASE_LOCATION) as sqlite_client:
        sqlite_client.drop_table("code_aprm")
        sqlite_client.execute(create_table_code_aprm_query)
        sqlite_client.connect_to_another_db(RNE_DATABASE_LOCATION, "db_rne")
        # execute_many uses the client cursor while it reads the activités
        # and sqlite3 refuses a cursor reading and writing at the same time
        # so we read them with a separate cursor
        activites = sqlite_client.db_conn.execute(select_rne_activites_code_aprm_query)
        sqlite_client.execute_many(insert_code_aprm_query, rank_code_aprm(activites))
        sqlite_client.db_conn.commit()
        sqlite_client.detach_database("db_rne")
        logger.info(
            f"{sqlite_client.get_table_count('code_aprm')} RNE activités have a valid code APRM"
        )
