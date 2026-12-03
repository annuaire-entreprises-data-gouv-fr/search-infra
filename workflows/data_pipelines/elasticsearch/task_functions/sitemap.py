import os

from airflow.sdk import task

from data_pipelines_annuaire.config import (
    AIRFLOW_ELK_DATA_DIR,
    AIRFLOW_ENV,
)
from data_pipelines_annuaire.helpers.object_storage import ObjectStorageClient
from data_pipelines_annuaire.helpers.sqlite_client import SqliteClient
from data_pipelines_annuaire.helpers.utils import sqlite_str_to_bool
from data_pipelines_annuaire.workflows.data_pipelines.elasticsearch.data_enrichment import (
    format_nom_complet,
    format_slug,
    is_personne_morale_insee,
)
from data_pipelines_annuaire.workflows.data_pipelines.elasticsearch.sqlite.sitemap import (
    select_sitemap_fields_query,
    select_sitemap_fondations_query,
)

# dev-01 -> sitemap-dev.csv / prod -> sitemap-prod.csv
filename = "sitemap-" + AIRFLOW_ENV.split("-")[0] + ".csv"


@task
def create_sitemap():
    sqlite_client = SqliteClient(AIRFLOW_ELK_DATA_DIR + "sirene.db")
    sqlite_client.execute(select_sitemap_fields_query)
    filepath = AIRFLOW_ELK_DATA_DIR + filename

    if os.path.exists(filepath):
        os.remove(filepath)

    chunk_unites_legales_sqlite = 1
    while chunk_unites_legales_sqlite:
        chunk_unites_legales_sqlite = sqlite_client.db_cursor.fetchmany(1500)

        unite_legale_columns = tuple(
            [x[0] for x in sqlite_client.db_cursor.description]
        )
        liste_unites_legales_sqlite = []
        # Group all fetched unites_legales from sqlite in one list
        for unite_legale in chunk_unites_legales_sqlite:
            liste_unites_legales_sqlite.append(
                {
                    unite_legale_columns: value
                    for unite_legale_columns, value in zip(
                        unite_legale_columns, unite_legale
                    )
                }
            )
        slugs = ""
        for ul in liste_unites_legales_sqlite:
            if (
                ul["etat_administratif_unite_legale"] == "A"
                and ul["nature_juridique_unite_legale"] != "1000"
                and (
                    ul["statut_diffusion_unite_legale"] == "O"
                    or is_personne_morale_insee(ul["nature_juridique_unite_legale"])
                )
            ):
                if not ul["activite_principale_unite_legale"]:
                    ul["activite_principale_unite_legale"] = ""
                est_protege_legacy = sqlite_str_to_bool(ul["est_protege_legacy"])
                nom_complet = format_nom_complet(
                    nom_raison_sociale=ul["nom_raison_sociale"],
                )
                slug = format_slug(
                    nom_complet,
                    ul["siren"],
                    ul["sigle"],
                    ul["nom_commercial"],
                    ul["statut_diffusion_unite_legale"],
                    ul["nature_juridique_unite_legale"],
                    est_protege_legacy,
                )

                code_localisation = ul["code_postal"]
                if not code_localisation or code_localisation == "[ND]":
                    code_localisation = ul["code_commune"]
                if not code_localisation and ul["code_pays_etranger"]:
                    code_localisation = ul["code_pays_etranger"]
                if not code_localisation or (
                    est_protege_legacy
                    and not is_personne_morale_insee(
                        ul["nature_juridique_unite_legale"]
                    )
                ):
                    code_localisation = ""
                # Clean the field to avoid corrupted sitemap csv entries
                code_localisation = code_localisation.replace(",", "").replace("'", "")

                slugs = (
                    f"{slugs}{code_localisation},"
                    f"{ul['activite_principale_unite_legale']},{slug}\n"
                )

        with open(filepath, "a+") as f:
            f.write(slugs)

    sqlite_client.execute(select_sitemap_fondations_query)
    with open(filepath, "a+") as f:
        while fondations := sqlite_client.db_cursor.fetchmany(1500):
            slugs = ""
            #  Acitivité Principale is not available for fondationss
            for numero_rnf, denomination, code_postal in fondations:
                slug = format_slug(
                    format_nom_complet(nom_raison_sociale=denomination), numero_rnf
                )
                slugs = f"{slugs}{code_postal},,{slug}\n"
            f.write(slugs)


@task
def update_sitemap():
    ObjectStorageClient().send_files(
        list_files=[
            {
                "source_path": AIRFLOW_ELK_DATA_DIR,
                "source_name": filename,
                "dest_path": "",
                "dest_name": "sitemap.csv",
                "content_type": "text/csv",
            }
        ],
    )
