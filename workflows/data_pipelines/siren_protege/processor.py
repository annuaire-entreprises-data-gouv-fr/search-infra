import logging

from airflow.sdk import Variable

from data_pipelines_annuaire.helpers import DataProcessor, GristTable
from data_pipelines_annuaire.workflows.data_pipelines.siren_protege.config import (
    GRIST_COLUMN_NAMES,
    GRIST_DOCUMENT_ID_VARIABLE,
    GRIST_TABLE_ID_VARIABLE,
    KEY_COLUMNS,
    SIREN_PROTEGE_CONFIG,
)

logger = logging.getLogger(__name__)


class SirenProtegeProcessor(DataProcessor):
    def __init__(self) -> None:
        super().__init__(SIREN_PROTEGE_CONFIG)

    def preprocess_data(self) -> None:
        output_path = f"{self.config.tmp_folder}/{self.config.file_name}.csv"

        table = GristTable(
            Variable.get(GRIST_DOCUMENT_ID_VARIABLE),
            Variable.get(GRIST_TABLE_ID_VARIABLE),
        )
        df = table.read()

        missing = set(GRIST_COLUMN_NAMES) - set(df.columns)
        if missing:
            raise ValueError(
                f"Grist table {table.table_id} is missing the columns {missing}."
            )

        df = df[GRIST_COLUMN_NAMES]
        # Same format as in the RNE YYYY-MM
        df["date_de_naissance"] = df["date_de_naissance"].str.strip().str[:7]
        # One row per dirigeant instead of one per dossier
        # Grist keeps the rows in insertion order so the oldest dossier is kept
        df = (
            df[df["siren"] != ""]
            .drop_duplicates(subset=KEY_COLUMNS)
            .sort_values(KEY_COLUMNS)
            .reset_index(drop=True)
        )

        df.to_csv(output_path, index=False)

        logger.info(f"Saved {len(df)} protected dirigeants into {output_path}")
