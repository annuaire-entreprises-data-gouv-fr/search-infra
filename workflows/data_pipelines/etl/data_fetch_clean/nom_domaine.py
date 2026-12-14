import re
from collections import defaultdict
from collections.abc import Iterable

from data_pipelines_annuaire.helpers.utils import normalize_nom_domaine

# Environ 8% des noms de domaine du RNE sont des domaines d'entreprises sans lien
# comme inpi.fr (23k Siren), gmail.com, amazon.fr, uber.fr ou iadfrance.fr.
# À partir de 5 Siren ce sont presque uniquement des plateformes ou des mots génériques
# comme martin.fr ou bijoux.fr donc on les écarte, même si cela implique quelques faux négatifs.
MAX_SIREN_PER_NOM_DOMAINE = 5

# Le formulaire du guichet unique avoir été pré-rempli avec inpi.fr à une époque
# donc ~1 500 entreprises déclarent un domaine collé à celui-ci comme soniainpi.fr.
# Contrairement à wixsite.com ou etsy.com, un sous-domaine de ces plateformes n'est
# jamais le site de l'entreprise (mail.google.com, fr-fr.facebook.com) donc on écarte
# tout domaine qui se termine par l'une d'elles, même collé comme jeangmail.com.
NOMS_DE_DOMAINE_PLATEFORMES = (
    "inpi.fr",
    "google.com",
    "facebook.com",
    "linkedin.com",
    "instagram.com",
    "doctolib.fr",
    "gmail.com",
)

# Certaines entreprises déclarent plusieurs domaines dans le champ,
# comme "ecomane.com ecomane.fr" ou "squareletter.fr / squareletter.com"
SEPARATEURS_NOMS_DE_DOMAINE = re.compile(r"\s+/\s+|[\s,;|]+")
MOTS_DE_LIAISON = {"et", "ou", "-", "&", "/"}


def extract_noms_de_domaine(value: str | None) -> list[str]:
    """
    Renvoie les noms de domaine d'une valeur du RNE.
    Une valeur contenant plusieurs domaines n'est validée que si chaque domaine est valide.
    Garder seulement les morceaux valides masquerait des erreurs comme par exemple : "jean dupond.fr".
    """
    nom_domaine = normalize_nom_domaine(value)
    if nom_domaine:
        return [nom_domaine]
    if not value:
        return []
    parts = [
        part
        for part in SEPARATEURS_NOMS_DE_DOMAINE.split(value.strip())
        if part and part.lower() not in MOTS_DE_LIAISON
    ]
    if len(parts) < 2:
        return []
    noms_de_domaine = [normalize_nom_domaine(part) for part in parts]
    if not all(noms_de_domaine):
        return []
    return list(dict.fromkeys(nom for nom in noms_de_domaine if nom))


def clean_noms_de_domaine(
    rows: Iterable[tuple[str, str | None]],
) -> list[tuple[str, str | None, str | None]]:
    """
    Ajoute le nom de domaine normalisé à chaque tuple (siren, nom_domaine_original).
    Il vaut None quand la valeur originale n'est pas un nom de domaine valide, est partagée par plus de cinq Siren
    ou appartient à l'une des plateformes listées.
    Une valeur qui contient plusieurs noms de domaine valides renvoie une ligne par nom de domaine.
    Le formulaire du guichet unique ne valide pas le champ.
    On garde toutes les lignes pour pouvoir comparer les deux valeurs dans la base.
    """
    rows_normalized = [
        (siren, nom_domaine_original, nom_domaine)
        for siren, nom_domaine_original in rows
        for nom_domaine in extract_noms_de_domaine(nom_domaine_original) or [None]
    ]

    sirens_by_nom_domaine: dict[str, set[str]] = defaultdict(set)
    for siren, _, nom_domaine in rows_normalized:
        if nom_domaine:
            sirens_by_nom_domaine[nom_domaine].add(siren)

    return [
        (
            siren,
            nom_domaine_original,
            nom_domaine
            if nom_domaine
            and len(sirens_by_nom_domaine[nom_domaine]) < MAX_SIREN_PER_NOM_DOMAINE
            and not nom_domaine.endswith(NOMS_DE_DOMAINE_PLATEFORMES)
            else None,
        )
        for siren, nom_domaine_original, nom_domaine in rows_normalized
    ]
