import pandas as pd

from data_pipelines_annuaire.helpers.utils import load_file, normalize_string

mapping_role_dirigeants = load_file("roles_dirigeants.json")

# Mapping the four qualités artisan to the RNE spellings
# Only a personne physique can have a qualité artisan
# so any value sets on a PM dirigeant is not conserved
QUALITES_ARTISAN = {
    "artisan": "Artisan",
    "artisan d'art": "Artisan en métier d'art",
    "maitre artisan": "Maître artisan",
    "artisan maitre": "Maître artisan",
    "titre maitre artisan": "Maître artisan",
    "titre artisan maitre": "Maître artisan",
    "maitre artisan d'art": "Maître artisan en métier d'art",
    "artisan maitre d'art": "Maître artisan en métier d'art",
    "maitre artisan metiers d'art": "Maître artisan en métier d'art",
    "artisan maitre metiers d'art": "Maître artisan en métier d'art",
    "titre maitre artisan metiers d'art": "Maître artisan en métier d'art",
}
# The person has no qualité so they are left out
SANS_QUALITE_ARTISAN = {"", "sans qualification", "sans titre"}


def clean_qualite_artisan(qualite_artisan: str | None) -> str | None:
    """
    Map the RNE spelling to the legal label of the qualité.
    Unknown spellings are not altered.
    """
    normalized = _normalize_dirigeant_name(qualite_artisan)
    if normalized in SANS_QUALITE_ARTISAN:
        return None
    return QUALITES_ARTISAN.get(normalized, qualite_artisan)


def map_roles(codes, autres_roles):
    """
    Label of each role code, or its autre_role when there is one.
    The code 99 only means "Autre" so the RNE gives the actual role in autre_role.
    """
    return [
        autre_role
        if isinstance(autre_role, str)
        else mapping_role_dirigeants.get(str(code))
        for code, autre_role in zip(codes, autres_roles, strict=True)
    ]


def preprocess_dirigeant_pp(query):
    cols = [column[0] for column in query.description]
    pp_chunk = pd.DataFrame.from_records(data=query.fetchall(), columns=cols)

    # We deliberately keep duplicates and one row per role, same as on data.inpi.fr
    # Duplicated roles can be a sign of fraud so we don't want to hide them.
    # And merging rows means guessing who is the same person and which information we should keep and remove.

    for column in ["nom", "prenoms", "nom_usage"]:
        pp_chunk[column] = pp_chunk[column].str.upper()

    pp_chunk["qualite_artisan"] = pp_chunk["qualite_artisan"].map(clean_qualite_artisan)
    pp_chunk["role_description"] = map_roles(
        pp_chunk["role"], pp_chunk.pop("autre_role")
    )
    return pp_chunk


def preprocess_dirigeant_pm(query):
    cols = [column[0] for column in query.description]
    dirig_chunk = pd.DataFrame.from_records(data=query.fetchall(), columns=cols)

    # We deliberately keep duplicates and one row per role, same as on data.inpi.fr
    # Duplicated roles can be a sign of fraud so we don't want to hide them.
    # Foreign companies often have no Siren so merging rows by Siren may turn distinct dirigeants into one.
    # # And merging rows means guessing who is the same person and which information we should keep and remove.

    dirig_chunk["denomination"] = dirig_chunk["denomination"].str.upper()

    dirig_chunk["role_description"] = map_roles(
        dirig_chunk["role"], dirig_chunk.pop("autre_role")
    )
    return dirig_chunk


def _normalize_dirigeant_name(value: str | None) -> str:
    return " ".join((normalize_string(value) or "").split())


def match_protected_dirigeants(
    dirigeants: pd.DataFrame, protected_list: pd.DataFrame
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """
    Find the dirigeants of the RNE present in the protected list.

    A dirigeant matches when all these values are the same, ignoring case, accents and extra spaces:
    * Siren
    * birth date YYYY-MM, or no birth date on both sides
    * full nom, which is mandatory
    * first prénom, or no prénom on both sides

    Args:
        dirigeants: rowid, siren, nom, prenoms, date_de_naissance
            from the dirigeant_pp table.
        protected_list: siren, nom, prenoms, date_de_naissance
            from the protected list.

    Returns:
        The matched dirigeants with rowid and siren.
        And the rows of the protected list with a nom matching no dirigeant.
        The rows without a nom are skipped since some legacy rows only have a Siren.
    """
    protected = pd.DataFrame(
        {
            "siren": protected_list["siren"],
            "date_de_naissance": protected_list["date_de_naissance"],
            "prenom": protected_list["prenoms"]
            .map(_normalize_dirigeant_name)
            .str.split(" ")
            .str[0],
            "nom": protected_list["nom"].map(_normalize_dirigeant_name),
            "protected_row": protected_list.index,
        }
    )
    protected = protected[protected["nom"] != ""]
    candidates = pd.DataFrame(
        {
            "rowid": dirigeants["rowid"],
            "siren": dirigeants["siren"],
            # date_de_naissance is always an empty string in protected_list
            "date_de_naissance": dirigeants["date_de_naissance"].fillna(""),
            "prenom": dirigeants["prenoms"]
            .map(_normalize_dirigeant_name)
            .str.split(" ")
            .str[0],
            "nom": dirigeants["nom"].map(_normalize_dirigeant_name),
        }
    )
    matched = candidates.merge(
        protected, on=["siren", "date_de_naissance", "prenom", "nom"]
    )
    unmatched = protected_list.loc[protected.index.difference(matched["protected_row"])]
    return matched[["rowid", "siren"]].drop_duplicates(), unmatched
