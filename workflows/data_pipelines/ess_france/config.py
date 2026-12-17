from data_pipelines_annuaire.config import (
    DATA_GOUV_BASE_URL,
    OBJECT_STORAGE_BASE_URL,
    DataSourceConfig,
)

ESS_CONFIG = DataSourceConfig(
    name="ess_france",
    tmp_folder=f"{DataSourceConfig.base_tmp_folder}/ess",
    object_storage_path="ess",
    file_name="ess",
    files_to_download={
        "ess": {
            "url": f"{DATA_GOUV_BASE_URL}d8e60ca8-354c-4571-a8d9-15170b77cded",
            "resource_id": "d8e60ca8-354c-4571-a8d9-15170b77cded",
            "destination": f"{DataSourceConfig.base_tmp_folder}/ess/ess-download.csv",
        },
    },
    url_object_storage=f"{OBJECT_STORAGE_BASE_URL}ess/latest/ess.csv",
    url_object_storage_metadata=f"{OBJECT_STORAGE_BASE_URL}ess/latest/metadata.json",
    table_ddl="""
        BEGIN;
        CREATE TABLE IF NOT EXISTS ess_france
        (
            siren TEXT PRIMARY KEY,
            est_ess_france INTEGER
        );
        COMMIT;
    """,
)
