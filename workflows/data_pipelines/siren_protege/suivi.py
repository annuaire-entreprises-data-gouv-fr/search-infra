import logging
import tempfile
from datetime import UTC, datetime, timedelta

import pandas as pd
from airflow.sdk import get_current_context

from data_pipelines_annuaire.config import TCHAP_BOT_SUPPORT_ROOM_ID
from data_pipelines_annuaire.helpers import Notification, tchap
from data_pipelines_annuaire.helpers.object_storage import ObjectStorageFile
from data_pipelines_annuaire.workflows.data_pipelines.siren_protege.config import (
    GRIST_COLUMN_NAMES,
    SIREN_PROTEGE_CONFIG,
    UNMATCHED_FILE_NAME,
)
from data_pipelines_annuaire.workflows.data_pipelines.siren_protege.demarche_numerique import (
    DemarcheNumeriqueProcessor,
)

logger = logging.getLogger(__name__)

NAMES_CONFIRMATION_DELAY_DAYS = 4
UNMATCHED_MAX_AGE_DAYS = 60
# We receive around 40 accepted requests per month so a long pause
# suggests the Démarche Numérique form or its integration no longer works.
# Moreover with a 30 days notice period, 14 days with no dossier accepted
# may require specific actions.
MAX_DAYS_WITHOUT_NEW_DOSSIER = 14
NON_LEGACY_OPTIONAL_COLUMNS = {"motif", "prenoms", "date_de_naissance"}
NON_LEGACY_REQUIRED_COLUMNS = [
    column for column in GRIST_COLUMN_NAMES if column not in NON_LEGACY_OPTIONAL_COLUMNS
]
# Legacy rows come from the former Siren protégés list and had no dossier
LEGACY_REQUIRED_COLUMNS = ["siren", "date_ajout", "legacy"]


def notify_names_not_verified() -> None:
    """
    Send a notification on the support Tchap channel all the validated dossiers
    added to Grist at least N days ago whose nom and prénoms are still not
    verified by an instructeur.
    """
    processor = DemarcheNumeriqueProcessor()
    df = processor.grist_table.read()
    oldest_date_ajout = (
        datetime.now(tz=UTC).date() - timedelta(days=NAMES_CONFIRMATION_DELAY_DAYS)
    ).isoformat()
    # Legacy rows don't need to be verified
    not_verified = df[
        (df["siren"].str.strip() != "")
        & (df["legacy"].str.strip().str.lower() == "false")
        & (df["ortographe_verifiee"].str.strip().str.lower() == "false")
        & (df["date_ajout"].str.strip() <= oldest_date_ajout)
    ].sort_values("date_ajout")
    logger.info(
        f"{len(not_verified)} dossiers with names not verified for at least "
        f"{NAMES_CONFIRMATION_DELAY_DAYS} days."
    )
    header = f"airflow : {get_current_context()['dag'].dag_id}"
    if not_verified.empty:
        tchap.send_message(
            f"<p>{Notification.Status.SUCCESS.value} {header}</p>"
            f"<p>Tous les dossiers ajoutés dans Grist depuis au moins "
            f"{NAMES_CONFIRMATION_DELAY_DAYS} jours ont été vérifiés.</p>",
            "notice",
            room_id=TCHAP_BOT_SUPPORT_ROOM_ID,
        )
        return
    items = "".join(
        f"<li>{processor.dossier_link(int(number))} (ajouté le {date_ajout})</li>"
        for number, date_ajout in zip(
            not_verified["numero_dossier"].str.strip(),
            not_verified["date_ajout"].str.strip(),
        )
    )
    message = (
        f"<p>{Notification.Status.WARNING.value} {header}</p>"
        f"<p>{len(not_verified)} dossier(s) ajouté(s) dans Grist depuis au moins "
        f"{NAMES_CONFIRMATION_DELAY_DAYS} jours sans confirmation par "
        f"l'instructeur que les nom et prénoms correspondent à ceux de "
        f"l'Annuaire :</p>"
        f"<ul>{items}</ul>"
    )
    tchap.send_message(message, room_id=TCHAP_BOT_SUPPORT_ROOM_ID)


def notify_missing_fields() -> None:
    """
    Send a notification on the support Tchap channel listing the Grist rows
    with a siren but an empty required column.
    """
    processor = DemarcheNumeriqueProcessor()
    df = processor.grist_table.read()
    items = []
    # The CSV export has the same order of row than Grist
    for line, row in df.iterrows():
        if not row["siren"].strip():
            continue
        is_legacy = row["legacy"].strip().lower() == "true"
        required = LEGACY_REQUIRED_COLUMNS if is_legacy else NON_LEGACY_REQUIRED_COLUMNS
        missing = [column for column in required if not row[column].strip()]
        if not missing:
            continue
        labels = [f"ligne {int(str(line)) + 1}", f"siren {row['siren'].strip()}"]
        number = row["numero_dossier"].strip()
        if number.isdigit():
            labels.append(processor.dossier_link(int(number)))
        items.append(f"<li>{', '.join(labels)} : {', '.join(missing)}</li>")
    logger.info(f"{len(items)} Grist rows with missing required fields.")
    header = f"airflow : {get_current_context()['dag'].dag_id}"
    if not items:
        tchap.send_message(
            f"<p>{Notification.Status.SUCCESS.value} {header}</p>"
            f"<p>Toutes les lignes de Grist sont bien remplies.</p>",
            "notice",
            room_id=TCHAP_BOT_SUPPORT_ROOM_ID,
        )
        return
    message = (
        f"<p>{Notification.Status.WARNING.value} {header}</p>"
        f"<p>{len(items)} ligne(s) de Grist avec des champs obligatoires manquants :</p>"
        f"<ul>{''.join(items)}</ul>"
    )
    tchap.send_message(message, room_id=TCHAP_BOT_SUPPORT_ROOM_ID)


def notify_unmatched_dirigeants() -> None:
    """
    Send a notification on the support Tchap channel listing the protected
    dirigeants matching no dirigeant in the RNE even if an instructeur verified
    their names.
    Their data is still visible on the Annuaire so the Grist row has to be fixed.
    Only the requests accepted less than N days ago are reported.
    Legacy rows are ignored.
    """
    with tempfile.TemporaryDirectory() as tmp_folder:
        unmatched_file = ObjectStorageFile(
            f"{SIREN_PROTEGE_CONFIG.object_storage_path}/latest/{UNMATCHED_FILE_NAME}"
        ).download_to(tmp_folder)
        df = pd.read_csv(unmatched_file.path, dtype=str, keep_default_na=False)
    age_limit = (
        datetime.now(tz=UTC).date() - timedelta(days=UNMATCHED_MAX_AGE_DAYS)
    ).isoformat()
    unmatched = df[
        (df["legacy"].str.strip().str.lower() == "false")
        & (df["ortographe_verifiee"].str.strip().str.lower() == "true")
        & (df["date_validation_demande"].str.strip() > age_limit)
    ].sort_values("date_validation_demande")
    logger.info(
        f"{len(unmatched)} verified dirigeants accepted less than "
        f"{UNMATCHED_MAX_AGE_DAYS} days ago match no dirigeant in the RNE."
    )
    header = f"airflow : {get_current_context()['dag'].dag_id}"
    if unmatched.empty:
        tchap.send_message(
            f"<p>{Notification.Status.SUCCESS.value} {header}</p>"
            f"<p>Tous les dirigeants protégés vérifiés, dont la demande a été "
            f"validée il y a moins de {UNMATCHED_MAX_AGE_DAYS} jours, correspondent "
            f"à un dirigeant du RNE.</p>",
            "notice",
            room_id=TCHAP_BOT_SUPPORT_ROOM_ID,
        )
        return
    processor = DemarcheNumeriqueProcessor()
    items = []
    for _, row in unmatched.iterrows():
        labels = [f"siren {row['siren'].strip()}"]
        number = row["numero_dossier"].strip()
        if number.isdigit():
            labels.append(processor.dossier_link(int(number)))
        items.append(
            f"<li>{', '.join(labels)} "
            f"(validé le {row['date_validation_demande'].strip()})</li>"
        )
    message = (
        f"<p>{Notification.Status.WARNING.value} {header}</p>"
        f"<p>{len(unmatched)} dirigeant(s) protégé(s) dont la demande a été validée il y "
        f"a moins de {UNMATCHED_MAX_AGE_DAYS} jours et l'orthographe est vérifiée, "
        f"mais qui ne correspondent à aucun dirigeant connu du RNE. Leurs données ne sont "
        f"pas masquées, le nom, le premier prénom ou la date de naissance sont à "
        f"corriger dans Grist :</p>"
        f"<ul>{''.join(items)}</ul>"
    )
    tchap.send_message(message, room_id=TCHAP_BOT_SUPPORT_ROOM_ID)


def notify_no_recent_dossier() -> None:
    """
    Send a notification on the support Tchap channel if no new dossier has been
    added to Grist for more than N days.
    """
    df = DemarcheNumeriqueProcessor().grist_table.read()
    last_date_ajout = max(df["date_ajout"].str.strip(), default="")
    logger.info(f"Last dossier added to Grist on: {last_date_ajout or 'never'}.")
    oldest_accepted_date = (
        datetime.now(tz=UTC).date() - timedelta(days=MAX_DAYS_WITHOUT_NEW_DOSSIER)
    ).isoformat()
    header = f"airflow : {get_current_context()['dag'].dag_id}"
    if last_date_ajout >= oldest_accepted_date:
        tchap.send_message(
            f"<p>{Notification.Status.SUCCESS.value} {header}</p>"
            f"<p>Dernier dossier ajouté dans Grist le {last_date_ajout}.</p>",
            "notice",
            room_id=TCHAP_BOT_SUPPORT_ROOM_ID,
        )
        return
    message = (
        f"<p>{Notification.Status.WARNING.value} {header}</p>"
        f"<p>Aucun dossier ajouté dans Grist depuis plus de "
        f"{MAX_DAYS_WITHOUT_NEW_DOSSIER} jours (dernier ajout : "
        f"{last_date_ajout or 'aucun'}). Le formulaire Démarche Numérique ou son "
        f"intégration ne fonctionne peut-être plus.</p>"
    )
    tchap.send_message(message, room_id=TCHAP_BOT_SUPPORT_ROOM_ID)
