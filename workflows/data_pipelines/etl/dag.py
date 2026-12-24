import os
from datetime import UTC, datetime, timedelta

from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sdk import dag, task, task_group

from data_pipelines_annuaire.config import (
    AIRFLOW_ELK_DAG_NAME,
    AIRFLOW_ETL_DAG_NAME,
    EMAIL_LIST,
    SIRENE_DATABASE_LOCATION,
)
from data_pipelines_annuaire.helpers import EmailNotification, Notification
from data_pipelines_annuaire.helpers.database_constructor import (
    DatabaseTableConstructor,
)
from data_pipelines_annuaire.workflows.data_pipelines.achats_responsables.config import (
    ACHATS_RESPONSABLES_CONFIG,
)
from data_pipelines_annuaire.workflows.data_pipelines.administration.config import (
    ADMINISTRATION_BLACKLIST_CONFIG,
    ADMINISTRATION_CODES_JURIDIQUES_CONFIG,
    ADMINISTRATION_WHITELIST_CONFIG,
)
from data_pipelines_annuaire.workflows.data_pipelines.agence_bio.config import (
    AGENCE_BIO_CONFIG,
)
from data_pipelines_annuaire.workflows.data_pipelines.aides_ademe.config import (
    AIDES_ADEME_CONFIG,
)
from data_pipelines_annuaire.workflows.data_pipelines.aides_minimis.config import (
    AIDES_MINIMIS_CONFIG,
)
from data_pipelines_annuaire.workflows.data_pipelines.alim_confiance.config import (
    ALIM_CONFIANCE_CONFIG,
)
from data_pipelines_annuaire.workflows.data_pipelines.avocat.config import (
    AVOCAT_CONFIG,
)
from data_pipelines_annuaire.workflows.data_pipelines.bilan_ges.config import (
    BILAN_GES_CONFIG,
)
from data_pipelines_annuaire.workflows.data_pipelines.bilans_financiers.config import (
    BILANS_FINANCIERS_CONFIG,
)
from data_pipelines_annuaire.workflows.data_pipelines.bodacc.config import (
    ANNONCES_COUPLES_CONFIG,
    CREATIONS_CONFIG,
    PROCEDURES_COLLECTIVES_CONFIG,
    RADIATIONS_CONFIG,
)
from data_pipelines_annuaire.workflows.data_pipelines.colter.config import (
    COLTER_CONFIG,
    ELUS_CONFIG,
)
from data_pipelines_annuaire.workflows.data_pipelines.convcollective.config import (
    CONVENTION_COLLECTIVE_CONFIG,
)
from data_pipelines_annuaire.workflows.data_pipelines.egapro.config import EGAPRO_CONFIG
from data_pipelines_annuaire.workflows.data_pipelines.ess_france.config import (
    ESS_CONFIG,
)
from data_pipelines_annuaire.workflows.data_pipelines.etl.task_functions.create_code_aprm_table import (
    create_code_aprm_table,
)
from data_pipelines_annuaire.workflows.data_pipelines.etl.task_functions.create_dirig_tables import (
    add_protege_flags,
    create_dirig_pm_table,
    create_dirig_pp_table,
    get_latest_rne_database,
)
from data_pipelines_annuaire.workflows.data_pipelines.etl.task_functions.create_doublons_table import (
    create_doublons_table,
)
from data_pipelines_annuaire.workflows.data_pipelines.etl.task_functions.create_etablissements_tables import (
    apply_geo_stats_coordinates,
    count_nombre_etablissement,
    count_nombre_etablissement_ouvert,
    create_date_fermeture_etablissement_table,
    create_etablissement_table,
    create_flux_etablissement_table,
    create_geo_stats_table,
    create_historique_etablissement_table,
    insert_date_fermeture_etablissement,
    replace_etablissement_table,
)
from data_pipelines_annuaire.workflows.data_pipelines.etl.task_functions.create_immatriculation_table import (
    copy_immatriculation_table,
)
from data_pipelines_annuaire.workflows.data_pipelines.etl.task_functions.create_json_last_modified import (
    create_data_source_last_modified_file,
)
from data_pipelines_annuaire.workflows.data_pipelines.etl.task_functions.create_nom_domaine_table import (
    create_nom_domaine_table,
)
from data_pipelines_annuaire.workflows.data_pipelines.etl.task_functions.create_siege_tables import (
    add_rne_data_to_siege_etablissement,
    update_siege_fields_in_etablissement_table,
)
from data_pipelines_annuaire.workflows.data_pipelines.etl.task_functions.create_succession_table import (
    create_succession_table,
)
from data_pipelines_annuaire.workflows.data_pipelines.etl.task_functions.create_unite_legale_tables import (
    add_rne_siren_data_to_unite_legale_table,
    create_date_fermeture_unite_legale_table,
    create_flux_unite_legale_table,
    create_historique_unite_legale_table,
    create_unite_legale_table,
    enrich_unite_legale,
    insert_date_fermeture_unite_legale,
    replace_unite_legale_table,
)
from data_pipelines_annuaire.workflows.data_pipelines.etl.task_functions.determine_sirene_date import (
    determine_sirene_date,
)
from data_pipelines_annuaire.workflows.data_pipelines.etl.task_functions.upload_db import (
    upload_db_to_object_storage,
)
from data_pipelines_annuaire.workflows.data_pipelines.etl.task_functions.validation import (
    validate_table,
)
from data_pipelines_annuaire.workflows.data_pipelines.finess.geographique.config import (
    FINESS_GEOGRAPHIQUE_CONFIG,
)
from data_pipelines_annuaire.workflows.data_pipelines.finess.juridique.config import (
    FINESS_JURIDIQUE_CONFIG,
)
from data_pipelines_annuaire.workflows.data_pipelines.fondation.config import (
    FONDATION_CONFIG,
)
from data_pipelines_annuaire.workflows.data_pipelines.formation.config import (
    FORMATION_CONFIG,
)
from data_pipelines_annuaire.workflows.data_pipelines.marche_inclusion.config import (
    MARCHE_INCLUSION_CONFIG,
)
from data_pipelines_annuaire.workflows.data_pipelines.opco.config import OPCO_CONFIG
from data_pipelines_annuaire.workflows.data_pipelines.patrimoine_vivant.config import (
    PATRIMOINE_VIVANT_CONFIG,
)
from data_pipelines_annuaire.workflows.data_pipelines.rge.config import RGE_CONFIG
from data_pipelines_annuaire.workflows.data_pipelines.spectacle.config import (
    SPECTACLE_CONFIG,
)
from data_pipelines_annuaire.workflows.data_pipelines.tva.config import TVA_CONFIG
from data_pipelines_annuaire.workflows.data_pipelines.uai.config import UAI_CONFIG

default_args = {
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=10),
}


@dag(
    dag_id=AIRFLOW_ETL_DAG_NAME,
    tags=["database", "all-data"],
    default_args=default_args,
    schedule=None,  # triggered by sirene flux dag (everyday at 9 am at the latest)
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    dagrun_timeout=timedelta(minutes=60 * 5),
    params={},
    catchup=False,  # False to ignore past runs
    on_failure_callback=[Notification(), EmailNotification(to=EMAIL_LIST)],
    on_success_callback=Notification(),
    max_active_runs=1,
)
def database_constructor():
    @task.bash
    def clean_previous_tmp_folder() -> str:
        db_folder_path = os.path.dirname(SIRENE_DATABASE_LOCATION)
        return f"rm -rf {db_folder_path} && mkdir -p {db_folder_path}"

    @task(retries=0)
    def validate_unite_legale_stock_table() -> None:
        validate_table(
            table_name="unite_legale",
            datatabase_location=SIRENE_DATABASE_LOCATION,
            validations=["row_count"],
            file_alias="stock",
        )

    @task(retries=0)
    def validate_etablissement_stock_table() -> None:
        validate_table(
            table_name="etablissement",
            datatabase_location=SIRENE_DATABASE_LOCATION,
            validations=["row_count"],
            file_alias="stock",
        )

    @task(retries=0)
    def validate_unite_legale_stock_flux_table() -> None:
        validate_table(
            table_name="unite_legale",
            datatabase_location=SIRENE_DATABASE_LOCATION,
            validations=["row_count"],
            file_alias="stock+flux",
        )

    @task(retries=0)
    def validate_etablissement_stock_flux_table() -> None:
        validate_table(
            table_name="etablissement",
            datatabase_location=SIRENE_DATABASE_LOCATION,
            validations=["row_count"],
            file_alias="stock+flux",
        )

    @task(retries=0)
    def validate_unite_legale_with_rne_table() -> None:
        validate_table(
            table_name="unite_legale",
            datatabase_location=SIRENE_DATABASE_LOCATION,
            validations=["row_count"],
            file_alias="stock+flux+rne",
        )

    @task_group
    def additional_data_enrichement() -> None:
        config_list = [
            AGENCE_BIO_CONFIG,
            BILANS_FINANCIERS_CONFIG,
            COLTER_CONFIG,
            ELUS_CONFIG,
            ESS_CONFIG,
            RGE_CONFIG,
            FINESS_JURIDIQUE_CONFIG,
            FINESS_GEOGRAPHIQUE_CONFIG,
            EGAPRO_CONFIG,
            FORMATION_CONFIG,
            SPECTACLE_CONFIG,
            UAI_CONFIG,
            CONVENTION_COLLECTIVE_CONFIG,
            OPCO_CONFIG,
            MARCHE_INCLUSION_CONFIG,
            ACHATS_RESPONSABLES_CONFIG,
            PATRIMOINE_VIVANT_CONFIG,
            ALIM_CONFIANCE_CONFIG,
            BILAN_GES_CONFIG,
            AIDES_MINIMIS_CONFIG,
            # CREATIONS_CONFIG et ANNONCES_COUPLES_CONFIG doivent précéder RADIATIONS_CONFIG.
            # le post-traitement des radiations interroge leurs tables.
            CREATIONS_CONFIG,
            ANNONCES_COUPLES_CONFIG,
            RADIATIONS_CONFIG,
            PROCEDURES_COLLECTIVES_CONFIG,
            AIDES_ADEME_CONFIG,
            AVOCAT_CONFIG,
            TVA_CONFIG,
            FONDATION_CONFIG,
            ADMINISTRATION_CODES_JURIDIQUES_CONFIG,
            ADMINISTRATION_WHITELIST_CONFIG,
            ADMINISTRATION_BLACKLIST_CONFIG,
        ]
        tasks = []
        for config in config_list:

            @task(task_id=f"create_{config.name}_table")
            def create_table(config=config) -> None:
                DatabaseTableConstructor(config).etl_create_table(
                    SIRENE_DATABASE_LOCATION
                )

            task_instance = create_table()
            tasks.append(task_instance)

        for i in range(len(tasks) - 1):
            tasks[i] >> tasks[i + 1]

    @task.bash
    def clean_current_tmp_folder() -> str:
        db_folder_path = os.path.dirname(SIRENE_DATABASE_LOCATION)
        return f"rm -rf {db_folder_path} && mkdir -p {db_folder_path}"

    trigger_indexing_dag = TriggerDagRunOperator(
        task_id="trigger_indexing_dag",
        trigger_dag_id=AIRFLOW_ELK_DAG_NAME,
        logical_date=None,
        wait_for_completion=False,
        deferrable=False,
    )

    return (
        clean_previous_tmp_folder()
        >> determine_sirene_date()
        # Unité Légale
        >> create_unite_legale_table()
        >> validate_unite_legale_stock_table()
        >> create_flux_unite_legale_table()
        >> replace_unite_legale_table()
        >> validate_unite_legale_stock_flux_table()
        >> create_historique_unite_legale_table()
        >> create_date_fermeture_unite_legale_table()
        >> insert_date_fermeture_unite_legale()
        # Établissement
        >> create_etablissement_table()
        >> validate_etablissement_stock_table()
        >> create_flux_etablissement_table()
        >> replace_etablissement_table()
        >> validate_etablissement_stock_flux_table()
        >> create_historique_etablissement_table()
        >> create_date_fermeture_etablissement_table()
        >> insert_date_fermeture_etablissement()
        >> count_nombre_etablissement()
        >> count_nombre_etablissement_ouvert()
        # Établissement géocodage
        # Has to be after the stock and flux to overwrite coordinates when available
        >> create_geo_stats_table()
        >> apply_geo_stats_coordinates()
        # Siege
        >> update_siege_fields_in_etablissement_table()
        # Liens de succession
        >> create_succession_table()
        # Doublons SIRENE
        >> create_doublons_table()
        # RNE
        >> get_latest_rne_database()
        >> add_rne_siren_data_to_unite_legale_table()
        >> validate_unite_legale_with_rne_table()
        >> add_rne_data_to_siege_etablissement()
        >> create_dirig_pp_table()
        >> add_protege_flags()
        >> create_dirig_pm_table()
        >> copy_immatriculation_table()
        >> create_nom_domaine_table()
        >> create_code_aprm_table()
        # Runs after RNE since RNE tasks do update unité légale
        >> enrich_unite_legale()
        # Labels and others
        >> additional_data_enrichement()
        # The End
        >> upload_db_to_object_storage(SIRENE_DATABASE_LOCATION)
        >> create_data_source_last_modified_file()
        >> clean_current_tmp_folder()
        >> trigger_indexing_dag
    )


database_constructor()
