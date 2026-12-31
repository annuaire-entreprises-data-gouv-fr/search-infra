import json
import logging

from slugify import slugify

from data_pipelines_annuaire.helpers.utils import (
    get_empty_string_if_none,
    load_file,
    normalize_string,
    sqlite_str_to_bool,
    str_to_bool,
    str_to_list,
)
from data_pipelines_annuaire.workflows.data_pipelines.elasticsearch.es_fields import (
    get_elasticsearch_field_name,
)
from data_pipelines_annuaire.workflows.data_pipelines.etl.data_fetch_clean.etablissements import (
    combine_numero_voie,
)

logger = logging.getLogger(__name__)

sections_NAF = load_file("sections_codes_naf.json")
sections_NAF25 = load_file("sections_codes_naf25.json")
sections_NAF_1993_2003 = load_file("sections_codes_naf_1993_2003.json")
mapping_dep_to_reg = load_file("dep_to_reg.json")
mapping_commune_to_epci = load_file("epci.json")
administration_nature_juridique = set(
    load_file("administration_natures_juridiques.json")
)
administration_whitelist = set(load_file("administration_whitelist.json"))
administration_blacklist = set(load_file("administration_blacklist.json"))
spa_nature_juridique = set(load_file("spa_natures_juridiques.json"))
espace_agent_siren_whitelist = set(load_file("espace_agent_siren_whitelist.json"))
administration_etat_nature_juridique = set(
    load_file("administration_etat_natures_juridiques.json")
)
collectivite_nature_juridique = set(load_file("collectivite_natures_juridiques.json"))
# Projet de loi de finances pour 2026 (PLF 2026), jaune opérateurs de l'Etat
operateurs_lolf = set(load_file("operateurs_lolf.json"))


# Nom complet
def format_nom_complet(
    nom=None,
    nom_usage=None,
    prenom=None,
    nom_raison_sociale=None,
    est_personne_morale_insee: bool = False,
    is_non_diffusible: bool = False,
):
    """Build `nom_complet` from identity parts.

    Returns `nom_raison_sociale` for personne morale, or builds personne physique name
    in format: "PRENOM NOM_USAGE (NOM_NAISSANCE)".

    Returns None if no data provided.
    """
    # Personne morale and non diffusible: keep only raison sociale when available
    if est_personne_morale_insee and is_non_diffusible and nom_raison_sociale:
        return nom_raison_sociale.upper().strip()

    # Raison sociale takes precedence for legal entities
    if nom_raison_sociale:
        return nom_raison_sociale.upper().strip()

    # Build natural person name
    if not (prenom or nom or nom_usage):
        return None

    parts = []
    if prenom:
        parts.append(prenom)

    if nom_usage:
        if nom:
            parts.append(f"{nom_usage} ({nom})")
        else:
            parts.append(nom_usage)
    elif nom:
        parts.append(nom)

    return " ".join(parts).upper().strip()


def get_nom_commercial(unite_legale):
    siege = unite_legale.get("siege", None)
    if siege is not None:
        nom_commercial = siege.get("nom_commercial", None)
        return nom_commercial
    return None


# Slug
# Because we need to create sitemap and to ensure coherence
# between sitemap values and slug in API. We calculate this field
# with this function and we add it both in elasticsearch and in sitemap


def format_slug(
    nom_complet,
    siren,
    sigle=None,
    nom_commercial_siege=None,
    statut_diffusion=None,
    nature_juridique_unite_legale=None,
    est_protege_legacy=False,
):
    """Generate a slug based on company information."""
    # If a personne physique company is in diffusion partielle or protégée legacy, use only the SIREN as the slug
    if (statut_diffusion == "P" or est_protege_legacy) and not is_personne_morale_insee(
        nature_juridique_unite_legale
    ):
        return slugify(siren)

    # Initialize slug parts with the nom_complet
    slug_parts = [nom_complet]

    # Handle the case of nom_commercial_siege
    if nom_commercial_siege:
        slug_parts.append(nom_commercial_siege)

    # Sigle is not a diffusible field for non-diffusible personnes morales
    if sigle and statut_diffusion == "O":
        slug_parts.append(sigle)
    if siren:
        slug_parts.append(siren)

    # Join parts to form the full name, and slugify it
    full_name = " ".join(filter(None, slug_parts)).lower()
    return slugify(full_name) if full_name else ""


# Noms
def format_nom(
    nom=None,
    nom_usage=None,
):
    if nom_usage:
        formatted_name = f"{nom_usage} ({nom})" if nom else f"{nom_usage}"
    else:
        formatted_name = f"{nom}" if nom else None
    return formatted_name.upper().strip() if formatted_name else formatted_name


# Entrepreneur individuel
def is_entrepreneur_individuel(nature_juridique_unite_legale):
    return nature_juridique_unite_legale in ["1", "10", "1000"]


def is_personne_morale_insee(nature_juridique_unite_legale):
    """Return True if INSEE legal nature indicates personne morale.

    Rules (personne physique are codes 1000 and  les unités non dotées de la personnalité morale start with '2') https://www.insee.fr/fr/information/7456564:
    - Return False for personne physique and les unités non dotées de la personnalité morale
    - Return True otherwise
    """
    if nature_juridique_unite_legale is None:
        return True
    nature = str(nature_juridique_unite_legale)
    return not (nature == "1000" or nature.startswith("2"))


# ESS
def is_ess(est_ess_france, ess_insee):
    est_ess_insee = ess_insee == "O" if ess_insee is not None else False
    return est_ess_france or est_ess_insee


# Administration (liste définie par le juridique)
def is_administration(
    nature_juridique_unite_legale: str,
    siren: str,
    etat_administratif: str,
) -> bool:
    """
    Determine if a given entity is classified as an Administration.

    Args:
        nature_juridique_unite_legale: The legal nature code of the entity.
        siren: Identification number of the entity.
        etat_administratif: 'A' for active, 'C' for cessée.

    Returns:
        True if the entity is classified as an Administration, False otherwise.

    Notes:
        - Entities in blacklist_administration are never considered public services.
        - Closed entities (etat_administratif == 'C') are never considered public services.
        - Entities are considered public services if either:
            1. Their legal nature code is in administration_nature_juridique, or
            2. Their SIREN is in whitelist_administration.
            3. Their SIREN is in operateurs_lolf (PLF 2026, jaune opérateurs de l'Etat)
    """
    if nature_juridique_unite_legale is None:
        return False

    if siren in administration_blacklist:
        return False

    if etat_administratif == "C":
        return False

    if siren in administration_whitelist:
        return True

    if siren in operateurs_lolf:
        return True

    return nature_juridique_unite_legale in administration_nature_juridique


def has_mission_service_public_administratif(
    nature_juridique: str,
    is_administration: bool = False,
) -> bool:
    """
    Determine if a given entity has a mission de service public administratif.
    """
    if not is_administration:
        return False
    # SPA : service public administratif
    return nature_juridique in spa_nature_juridique


def is_administration_d_etat(
    nature_juridique: str,
    siren: str,
    is_administration: bool = False,
) -> bool:
    if not is_administration:
        return False
    if siren in operateurs_lolf:
        return True
    # Administration de l'Etat (services centraux, déconcentrés et critères de régie ou quasi-régie)
    return nature_juridique in administration_etat_nature_juridique


def is_collectivite(
    nature_juridique: str,
    is_administration: bool = False,
) -> bool:
    if not is_administration:
        return False
    # Collectivité territoriale
    return nature_juridique in collectivite_nature_juridique


def has_access_espace_agent(
    siren: str,
    nature_juridique: str,
    is_administration: bool = False,
) -> bool:
    """
    Determine if a given entity can access espace agent : SPA + whitelist siren
    """
    if not is_administration:
        return False

    if siren in espace_agent_siren_whitelist:
        return True

    return has_mission_service_public_administratif(nature_juridique, is_administration)


# Association
def is_association(nature_juridique_unite_legale, identifiant_association):
    if identifiant_association:
        return True
    return bool(
        nature_juridique_unite_legale
        and nature_juridique_unite_legale.startswith(("5195", "92"))
    )


# Section activité principale
def label_section_from_activite(
    activite_principale_unite_legale, nomenclature_activite_principale_unite_legale
):
    if activite_principale_unite_legale is None:
        return None
    # Closed entreprises kept the NAF code in force when they closed while only active ones were migrated to the NAF 2025.
    # Sections are not compatible between nomenclatures. That's why we need multiple mappings.
    # E.g. : real estate is in section K in the NAF 1993 and 2003, L in the NAF 2008 and M in the NAF 2025
    division = activite_principale_unite_legale[:2]
    if nomenclature_activite_principale_unite_legale == "NAFRev2":
        return sections_NAF.get(division)
    if nomenclature_activite_principale_unite_legale in ("NAF1993", "NAFRev1"):
        return sections_NAF_1993_2003.get(division)
    # NAP codes used before 1993 have no section so they are not found here
    return sections_NAF25.get(activite_principale_unite_legale)


# Région
def label_region_from_departement(departement):
    if departement is not None:
        region = mapping_dep_to_reg.get(departement, None)
        return region
    return None


# EPCI
def label_epci_from_commune(commune):
    if not commune:
        return None
    # Modify commune if it's an arrondissement
    commune_arrondissement_mapping = {
        "751": "75056",  # Paris
        "132": "13055",  # Marseille
        "693": "69123",  # Lyon
    }
    for prefix, corresponding_commune in commune_arrondissement_mapping.items():
        if commune.startswith(prefix):
            commune = corresponding_commune
            break

    return mapping_commune_to_epci.get(commune)


# Categorie entreprise
def map_categorie_to_number(categorie):
    if categorie == "GE":
        return 3
    elif categorie == "ETI":
        return 2
    elif categorie == "PMI":
        return 1
    else:
        return 0


# Adresse complète
def format_adresse_complete(
    complement_adresse,
    numero_voie,
    dernier_numero_voie,
    indice_repetition,
    type_voie,
    libelle_voie,
    libelle_commune,
    libelle_cedex,
    distribution_speciale,
    code_postal,
    cedex,
    commune,
    libelle_commune_etranger,
    libelle_pays_etranger,
    is_non_diffusible=False,
):
    col_list = [
        complement_adresse,
        combine_numero_voie(numero_voie, dernier_numero_voie),
        indice_repetition,
        type_voie,
        libelle_voie,
        distribution_speciale,
    ]

    if is_non_diffusible:
        adresse = (
            get_empty_string_if_none(commune)
            + " "
            + get_empty_string_if_none(libelle_commune)
        )
        return adresse.upper().strip()

    adresse = ""
    for column in col_list:
        if column:
            adresse = adresse + " " + column
    if cedex is None:
        if code_postal is not None:
            adresse = (
                adresse
                + " "
                + get_empty_string_if_none(code_postal)
                + " "
                + get_empty_string_if_none(libelle_commune)
            )
    else:
        adresse = (
            adresse
            + " "
            + get_empty_string_if_none(cedex)
            + " "
            + get_empty_string_if_none(libelle_cedex)
        )
    etranger_list = [libelle_commune_etranger, libelle_pays_etranger]
    for column in etranger_list:
        if column:
            adresse = adresse + " " + column if column != "" else ""
    return adresse.upper().strip()


# Département
def format_departement(commune):
    departement = (
        str(commune)[:3]
        if str(commune)[:2] in ["97", "98"]
        else (None if commune is None else str(commune)[:2])
    )
    return departement


# Coordonnées
def format_coordonnees(longitude, latitude):
    coordonnees = (
        None if (longitude is None) or (latitude is None) else f"{latitude},{longitude}"
    )
    return coordonnees


def dirigeant_sort_key(*values: str | None) -> list[tuple[bool, str]]:
    """
    Sort dirigeants regardless of accents and case so ÉMILE comes before ZOLA.
    Missing values come last.
    """
    return [(value is None, normalize_string(value) or "") for value in values]


# Perosnnes physiques (dirigeants pp)
def format_personnes_physiques(
    list_personnes_physiques_sqlite,
    list_all_personnes=None,
    est_diffusion_partielle=False,
):
    """
    Format the dirigeants PP of an unité légale and add their names to the flat list
    `liste_dirigeants` indexed and used by the text search.
    The name of protected dirigeants, and of all dirigeants PP of an unité légale
    in diffusion partielle, is not indexed at all so no search can match on it.
    Only dirigeants PP are concerned since the diffusion partielle protects personal
    data. Dirigeants PM are still searchable (see `format_dirigeants_pm`).
    """
    if list_all_personnes is None:
        list_all_personnes = []
    personnes_physiques = json.loads(list_personnes_physiques_sqlite)
    personnes_physiques_processed = []

    for personne_physique in personnes_physiques:
        personne_physique["nom"] = format_nom(
            personne_physique["nom"], personne_physique["nom_usage"]
        )

        est_protege = sqlite_str_to_bool(personne_physique["est_protege"])
        personne_physique_processed = {
            "nom": personne_physique["nom"],
            "prenoms": personne_physique["prenoms"],
            "date_de_naissance": personne_physique["date_de_naissance"],
            "nationalite": personne_physique["nationalite"],
            "role": personne_physique["role_description"],
            "date_mise_a_jour": personne_physique["date_mise_a_jour"],
        }
        # Only indexed when true so an absent field reads as false
        if est_protege:
            personne_physique_processed["est_protege"] = True
        if personne_physique["date_demission"]:
            personne_physique_processed["date_demission"] = personne_physique[
                "date_demission"
            ]
        if personne_physique["qualite_artisan"]:
            personne_physique_processed["qualite_artisan"] = personne_physique[
                "qualite_artisan"
            ]
        personnes_physiques_processed.append(personne_physique_processed)

        # The text search reads this flat list so a protected or non-diffusé
        # dirigeant left in it would still make the company match on their name
        if est_protege or est_diffusion_partielle:
            continue
        if personne_physique["prenoms"] and personne_physique["nom"]:
            list_all_personnes.append(
                personne_physique["prenoms"] + " " + personne_physique["nom"]
            )
        elif personne_physique["prenoms"] and not personne_physique["nom"]:
            list_all_personnes.append(personne_physique["prenoms"])
            logger.debug(
                f"Missing personne_physique nom for ****** {personne_physique['siren']}"
                f" ***** prenoms = {personne_physique['prenoms']}"
            )
        elif personne_physique["nom"] and not personne_physique["prenoms"]:
            list_all_personnes.append(personne_physique["nom"])
            logger.debug(
                f"Missing personne_physique prenoms for ****** "
                f"{personne_physique['siren']} ****** nom : {personne_physique['nom']}"
            )
        else:
            logger.debug(
                f"Missing personne_physique names for **** {personne_physique['siren']}"
            )

    for personne_physique_processed in personnes_physiques_processed:
        if est_diffusion_partielle or personne_physique_processed.get("est_protege"):
            for field in ("nom", "prenoms", "date_de_naissance", "nationalite"):
                personne_physique_processed[field] = None

    # Sorted after masking so the position of a masked dirigeant
    # does not reveal the first letters of their name
    personnes_physiques_processed.sort(
        key=lambda personne: dirigeant_sort_key(
            personne["nom"],
            personne["prenoms"],
            personne["date_de_naissance"],
            personne["role"],
        )
    )
    return personnes_physiques_processed, list(set(list_all_personnes))


# Dirigeants PM
def format_dirigeants_pm(list_dirigeants_pm_sqlite, list_all_dirigeants=None):
    """
    Format the PM dirigeants of an unité légale and add their denomination to the
    flat list `liste_dirigeants` indexed and used by the text search.
    Dirigeants PM are always added, even for an unité légale in diffusion partielle.
    The diffusion partielle only protects personal data, so only dirigeants PP
    are removed from the search (see `format_personnes_physiques`).
    """
    if list_all_dirigeants is None:
        list_all_dirigeants = []
    dirigeants_pm = json.loads(list_dirigeants_pm_sqlite)
    dirigeants_pm_processed = []
    for dirigeant_pm in dirigeants_pm:
        if dirigeant_pm["denomination"]:
            list_all_dirigeants.append(dirigeant_pm["denomination"])
        else:
            logger.debug(
                f"Missing denomination dirigeant for ***** {dirigeant_pm['siren']}"
            )
        dirigeant_pm_processed = {
            "siren": dirigeant_pm["siren_dirigeant"],
            "denomination": dirigeant_pm["denomination"],
            "role": dirigeant_pm["role_description"],
            "forme_juridique": dirigeant_pm["forme_juridique"],
            "date_mise_a_jour": dirigeant_pm["date_mise_a_jour"],
        }
        # Only indexed when set since less than 0.1% of dirigeants have a resignation date
        if dirigeant_pm["date_demission"]:
            dirigeant_pm_processed["date_demission"] = dirigeant_pm["date_demission"]
        dirigeants_pm_processed.append(dirigeant_pm_processed)

    dirigeants_pm_processed.sort(
        key=lambda dirigeant: dirigeant_sort_key(
            dirigeant["siren"], dirigeant["denomination"], dirigeant["role"]
        )
    )
    return dirigeants_pm_processed, list(set(list_all_dirigeants))


def format_bodacc(bodacc_sqlite):
    bodacc = json.loads(bodacc_sqlite) if bodacc_sqlite else {}
    if bodacc.get("radiation"):
        bodacc["radiation"]["est_radie"] = sqlite_str_to_bool(
            bodacc["radiation"].get("est_radie", None)
        )
    return bodacc


# Élus
def create_list_names_elus(list_elus):
    list_elus_names = []
    for elu in list_elus:
        name_elu = f"{elu['nom']} {elu['prenom']}"
        list_elus_names.append(name_elu)
    return list(set(list_elus_names))


# Etablissements
def format_etablissements_and_complements(
    list_etablissements_sqlite,
    nom_complet,
    sigle,
    is_non_diffusible=False,
    est_protege_legacy=False,
):
    etablissements = json.loads(list_etablissements_sqlite)
    etablissements_processed = []
    complements = {
        "est_uai": False,
        "est_rge": False,
        "est_organisme_formation": False,
        "est_bio": False,
        "convention_collective_renseignee": False,
    }
    for etablissement in etablissements:
        etablissement["nom_complet"] = nom_complet
        etablissement["sigle"] = sigle
        # The address search runs in nested queries on the etablissements
        # so the API needs the flag here to exclude them. Only indexed when true
        if est_protege_legacy:
            etablissement["est_protege_legacy"] = True
        etablissement["adresse"] = format_adresse_complete(
            etablissement["complement_adresse"],
            etablissement["numero_voie"],
            etablissement["dernier_numero_voie"],
            etablissement["indice_repetition"],
            etablissement["type_voie"],
            etablissement["libelle_voie"],
            etablissement["libelle_commune"],
            etablissement["libelle_cedex"],
            etablissement["distribution_speciale"],
            etablissement["code_postal"],
            etablissement["cedex"],
            etablissement["commune"],
            etablissement["libelle_commune_etranger"],
            etablissement["libelle_pays_etranger"],
            is_non_diffusible,
        )
        etablissement["concat_enseigne_adresse_siren_siret"] = (
            get_empty_string_if_none(etablissement["enseigne_1"])
            + " "
            + get_empty_string_if_none(etablissement["enseigne_2"])
            + " "
            + get_empty_string_if_none(etablissement["enseigne_3"])
            + " "
            + get_empty_string_if_none(etablissement["adresse"])
            + " "
            + get_empty_string_if_none(etablissement["siren"])
            + " "
            + get_empty_string_if_none(etablissement["siret"])
        ).strip()
        etablissement["departement"] = format_departement(etablissement["commune"])
        etablissement["region"] = label_region_from_departement(
            etablissement["departement"]
        )
        etablissement["ancien_siege"] = str_to_bool(etablissement["ancien_siege"])
        etablissement["coordonnees"] = format_coordonnees(
            etablissement["longitude"], etablissement["latitude"]
        )
        etablissement["epci"] = label_epci_from_commune(etablissement["commune"])
        etablissement["est_siege"] = str_to_bool(etablissement["est_siege"])
        etablissement["a_opco"] = sqlite_str_to_bool(etablissement["a_opco"])
        etablissement["liste_idcc"] = str_to_list(etablissement["liste_idcc"])
        etablissement["liste_rge"] = str_to_list(etablissement["liste_rge"])
        etablissement["liste_uai"] = str_to_list(etablissement["liste_uai"])
        etablissement["liste_finess_geographique"] = str_to_list(
            etablissement["liste_finess_geographique"]
        )
        etablissement["liste_id_bio"] = str_to_list(etablissement["liste_id_bio"])

        for entry in (etablissement["successions"]["predecesseurs"] or []) + (
            etablissement["successions"]["successeurs"] or []
        ):
            entry["transfert_siege"] = str_to_bool(entry.get("transfert_siege"))
            entry["continuite_economique"] = str_to_bool(
                entry.get("continuite_economique")
            )

        etablissements_processed.append(etablissement)

        # Get complements
        for field in [
            "liste_finess_geographique",
            "liste_id_bio",
            "liste_idcc",
            "liste_rge",
            "liste_uai",
        ]:
            if etablissement[field]:
                complements[get_elasticsearch_field_name(field)] = True

    return etablissements_processed, complements


# Siege
ETABLISSEMENT_ONLY_FIELDS = (
    "ancien_siege",
    "concat_enseigne_adresse_siren_siret",
    "est_protege_legacy",
    "nom_complet",
    "sigle",
)


def format_siege_unite_legale(etablissements, siret_siege):
    etablissement_siege = next(
        (e for e in etablissements if e["siret"] == siret_siege), None
    )
    if etablissement_siege is None:
        return None
    return {
        field: value
        for field, value in etablissement_siege.items()
        if field not in ETABLISSEMENT_ONLY_FIELDS
    }


def calculate_company_size_factor(unite_legale):
    """
    Calculate the size factor of an enterprise based on its category
    code and the number of open establishments.
    """
    code_categorie_entreprise = unite_legale["code_categorie_entreprise"]
    nombre_etablissements = unite_legale["nombre_etablissements_ouverts"]

    if code_categorie_entreprise is None or nombre_etablissements is None:
        return None

    size_factor = code_categorie_entreprise * nombre_etablissements

    return size_factor
