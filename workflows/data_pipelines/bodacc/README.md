# BODACC

> :warning: L'exploitation de ces données est encore en phase de test et de développement.

Ce module collecte et traite les annonces publiées au [BODACC](https://www.bodacc.fr/) (Bulletin Officiel des Annonces Civiles et Commerciales).
Seules les données suivantes sont intégrées :
- radiations au RCS
- procédures collectives en cours
- créations
- l'ensemble des annonces réduit aux couples (SIREN, greffe)

| Information | Valeur |
| -------- | -------- |
| Fichier source | `dag.py` |
| Fréquence | Quotidienne |
| Données sources | [Annonces Commerciales](https://www.bodacc.fr/explore/dataset/annonces-commerciales/) |
| Données de sorties | Object Storage |

## Pipeline

```
1. Collecte : télécharge les CSV radiations + procédures collectives + créations + annonces
2. Pré-traitement : filtre les annulations/rectificatifs
3. Applatissage des JSON : extrait les SIREN et données métiers (date de radiation, nature du jugement, etc.)
4. Classifie les annonces de procédures collectives avec `rule.yml` pour les procédures collectives
5. Masque les transferts de sièges et les radiations suivies d'une activité au même greffe
```

## 1. Téléchargement

Depuis : https://www.bodacc.fr/explore/dataset/annonces-commerciales/information/
En appliquant des filtres en amont pour ne télécharger que les annonces de la famille
souhaitée, et un `select` pour ne demander que les colonnes utilisées par le
preprocessing.

### Traitement incrémental des annonces

L'historique complet représente plus de 42 millions d'annonces donc le télécharger à chaque fois prenait entre 1h et 1h40.
Seules les annonces des derniers mois glissants sont téléchargées et fusionnées avec le fichier `annonces_couples.csv` récupéré depuis l'object storage.
L'historique complet n'est retéléchargé que si le DAG est lancé avec le paramètre `force_rebuild`,
ou si `annonces_couples.csv` est absent de l'object storage. Il y a un risque de timeout.

## 2. Pré-traitement

Le pipeline gère quatre types de corrections d'annonces :

- **Annulations** (`typeavis = "annulation"`) : l'annonce précédente (référencée par `parutionavisprecedent`) est exclue, ainsi que l'avis d'annulation lui-même
- **Rectificatifs** (`typeavis = "rectificatif"`) : l'annonce précédente est exclue, mais le rectificatif est conservé car il contient la valeur à jour
- **Rétractations sur tierce opposition** (procédures collectives uniquement) : l'annonce précédente est exclue ainsi que l'avis de rétractation. La plupart des rétractations ne référencent pas l'annonce visée dans `parutionavisprecedent`, donc le jugement rétracté reste pris en compte. Exemple : 841333032.
- **Rapports de radiation d'office** (radiations uniquement) : le rapport annule la radiation d'office, mais il est presque toujours publié comme une annonce de radiation simple (`typeavis = "annonce"`), sans `parutionavisprecedent`, et plus rarement comme un rectificatif. Le rapport et toutes les radiations du même Siren publiées jusqu'à sa date de publication sont exclus ; une radiation publiée après le rapport reste valable.

**Correction d'encodage** : réparation des chaînes UTF-8 mal décodées en Latin-1 (mojibake, ex : `clÃ´ture` → `clôture`).

## 3. Extraction

- Extraction et nettoyage des SIREN depuis le champ JSON `listepersonnes` (champ `numeroImmatriculation.numeroIdentification` ou `inscriptionRM.numeroIdentificationRM`).
- Déduplication par SIREN en conservant le jugement le plus récent
- **Radiations** :
  - Parsing de la date de cessation d'activité depuis le JSON `radiationaurcs` (disponible uniquement pour les personnes physiques)
  - Motif (`motif`) depuis le `commentaire` de `radiationaurcs`, renseigné depuis 2023 : `radiation_d_office`, `cloture_liquidation`, sinon vide (radiation sans motif précis ou annonce antérieure)
- **Procédures Collectives** :
  - Exclusion des familles non pertinentes : `Avis de dépôt` et `Loi de 1967`
  - Les annonces de la famille `Extrait de jugement` ne sont conservées que si une règle de `rule.yml` leur donne un statut. Les autres (plan, interdiction de gérer, etc.) sont ignorées pour ne pas remplacer le dernier jugement qui change la procédure
  - Détection des clôtures : les procédures dont la `famille` contient "jugement de clôture" ou dont la règle donne le statut `cloture` sont marquées `is_cloture`
  - Expiration : les procédures de plus de 10 ans sont marquées `is_expired`
- **Créations** :
  - On récupère la date de création depuis la colonne `acte` : `dateImmatriculation`, avec fallback sur `dateCommencementActivite`
  - Pas de déduplication par SIREN
- **Annonces** :
  - Toutes familles sauf `vente`, `collective`, `divers` et `inconnue`
  - Deux colonnes téléchargées seulement (`listepersonnes`, `dateparution`)
  - Le flux est lu en streaming et ne conserve que le dernier avis par couple (SIREN, greffe), ce qui suffit à la règle
  - Traitement incrémental (voir ci-dessus)

## 4. Classification des procédures collectives

Les règles sont évaluées dans l'ordre. La première correspondance détermine le statut. Chaque règle a :
- `nature` (obligatoire) : correspondance exacte avec la nature du jugement
- `complement_contains` (optionnel) : le complément doit contenir cette sous-chaîne (insensible à la casse)
- `complement_startswith` (optionnel) : le complément doit commencer par l'un de ces préfixes (insensible à la casse et au type d'apostrophe)
- `statut` : le statut assigné (`liquidation_judiciaire`, `redressement_judiciaire`, `sauvegarde`, `cloture` ou `null`). `cloture` sert uniquement à détecter la fin d'une procédure, il est vide dans le fichier de sortie

Certains tribunaux publient tous leurs jugements sous la nature `Autre jugement et ordonnance`. Seul le début du complément indique alors la décision, par exemple "Ouvre la procédure de redressement". Un texte qui ne commence par aucune des formules listées dans `rule.yml` est ignoré.

Si aucune règle ne correspond, un warning est loggé et le statut est `None`.

## 5. Transferts de Sièges

Environ 2 % des radiations n'amènent à aucune cessation d'activité. Lorsqu'une
entreprise transfère son siège hors du ressort de son greffe, deux annonces sont
publiées pour un seul événement :

- le nouveau greffe publie une `immatriculation` ou `modification`
- le greffe d'origine publie une `radiation`

Or rien dans l'annonce de radiation ne permet de la distinguer d'une vraie cessation.
Et ces deux annonces ne sont pas publiées dans un ordre précis et parfois avec plusieurs mois
voire rarement plusieurs années d'écarts.

### La règle

On part de la dernière radiation, on relève son greffe puis on regarde les annonces postérieures :

| annonces postérieures | conclusion |
| --- | --- |
| au moins une émanant d'un **autre greffe** | l'entreprise est immatriculée ailleurs → transfert = masquée |
| aucune, ou uniquement du **même greffe** | radiation réelle = conservée |

La condition sur le greffe est nécessaire car une entreprise cessée peut
tout à fait avoir des annonces postérieures : clôture de liquidation, dépôt de comptes
tardif, mais elles émanent logiquement du même greffe.

### Limite connue

Une radiation publiée par le nouveau greffe plutôt que celui d'origine échappe
à la règle : les annonces postérieures sont alors au même greffe.
Cas très rares plus compliqués à isoler. Malheureusement les annonces au BODACC ne sont pas toujours
cohérentes.
Exemple : 401226774.

## 6. Activité au même greffe après radiation

Certaines radiations restent publiées alors que l'entreprise continue d'exister : transfert de siège vers un greffe ensuite fusionné avec celui d'origine, annonce de transfert publiée avant la radiation, radiation erronée.

La radiation est masquée lorsque les deux conditions sont réunies :

- le **même greffe** a publié une annonce (dépôt des comptes, modification, etc.)
  **plus d'un an** après la radiation
- l'unité légale est **active dans SIRENE**

Le délai d'un an écarte les dépôts de comptes et les clôtures de liquidation publiés peu après la radiation. La condition sur SIRENE écarte les entreprises réellement cessées qui déposent leurs comptes avec beaucoup de retard.
Cela concerne ~3k radiations. Exemple : 409596244, radiée par Saintes en 2008 après une immatriculation à Marennes (tribunal rattaché à Saintes en 2009), et qui dépose depuis ses comptes à Saintes.

## 7. Exemples par règle

Un Siren réel par règle, pour vérifier son effet sur [bodacc.fr](https://www.bodacc.fr/) et dans les fichiers de sortie.
La date est celle de l'ajout de la règle au code.

Les exemples sont des sociétés. Les règles propres aux entrepreneurs individuels n'ont pas de Siren car il identifierait une personne physique.

### Corrections et extraction

| Règle | Siren | Ce qu'on observe | Ajoutée le |
| --- | --- | --- | --- |
| Annulation | 535308589 | Liquidation de 2024 annulée en 2026 : aucune procédure | 2026-04-20 |
| Rectificatif | 751609199 | Le rectificatif d'octobre 2026 remplace l'annonce de septembre | 2026-05-06 |
| Rétractation sur tierce opposition | 804641405 | Liquidation de 2015 rétractée : aucune procédure | 2026-04-20 |
| Rapport de radiation d'office | 878314210 | Radiation de janvier 2023 rapportée en février : non radiée | 2026-11-10 |
| Correction d'encodage | 453472664 | Clôture de 2018 reconnue malgré le texte mal encodé | 2026-05-11 |
| Plusieurs personnes dans une annonce | 492841655 | Redressement partagé avec une seconde société | 2026-05-13 |
| Siren lu dans `inscriptionRM` | 450730213 | Annonces sans `numeroImmatriculation` | 2026-05-13 |

### Procédures collectives

| Règle | Siren | Ce qu'on observe | Ajoutée le |
| --- | --- | --- | --- |
| Famille `Avis de dépôt` ignorée | 483518932 | L'avis de 2025 ne remplace pas la liquidation rouverte en 2018 | 2026-04-20 |
| Famille `Jugement de clôture` | 840570618 | Liquidation clôturée en 2026 : statut vide | 2026-04-20 |
| Expiration après 10 ans | 382617231 | Dernier jugement en 2014 : statut vide | 2026-05-11 |
| Règle avec `complement_contains` | 483518932 | "Autre jugement d'ouverture" classé en liquidation | 2026-05-11 |
| Arrêt de cour d'appel sans statut | 491168993 | Le dernier arrêt vide le statut | 2026-05-11 |
| Extrait de jugement sans statut ignoré | 489548305 | L'interdiction de gérer de 2021 ne remplace pas la liquidation de 2018 | 2026-12-29 |
| Résolution du plan de redressement et liquidation | 439790403 | Redressement de 2019, liquidation en 2023 | 2026-12-29 |
| Fin de la procédure de redressement | 840054753 | Procédure terminée en 2026 : statut vide | 2026-12-29 |
| Fin de la procédure de sauvegarde | 392029369 | Procédure terminée en 2017 : statut vide | 2026-12-29 |
| `Autre jugement et ordonnance` : liquidation | 391418431 | Liquidation en mars 2026 | 2026-12-29 |
| `Autre jugement et ordonnance` : redressement | 882206840 | Redressement en janvier 2026 | 2026-12-29 |
| `Autre jugement et ordonnance` : sauvegarde | 523035707 | Sauvegarde en juin 2026 | 2026-12-29 |
| `Autre jugement et ordonnance` : clôture | 917530735 | Procédure clôturée en avril 2026 : statut vide | 2026-12-29 |

### Radiations

| Règle | Siren | Ce qu'on observe | Ajoutée le |
| --- | --- | --- | --- |
| `Transfert du siège hors ressort` | 537475907 | Annonce de mars 2012 ignorée : non radiée | 2026-08-12 |
| Motif `radiation_d_office` | 380428748 | Radiation publiée en novembre 2024 | 2026-10-27 |
| Motif `cloture_liquidation` | 904110012 | Radiation publiée en novembre 2024 | 2026-10-27 |
| `transfert_de_siege` | 521932558 | Radiée à Strasbourg, immatriculée à Colmar : masquée | 2026-09-09 |
| `annonce_meme_greffe_apres_radiation` | 409596244 | Radiée à Saintes en 2008, y dépose ensuite ses comptes : masquée | 2026-11-10 |
| `ei_active_on_sirene` | Personne physique | Entrepreneur individuel actif dans SIRENE : masquée | 2026-05-20 |
| `ei_with_new_etab_since_radiation` | Personne physique | Établissement ou immatriculation postérieur à la radiation : masquée | 2026-05-20 |
| `ei_with_bodacc_creation_since_radiation` | Personne physique | Création publiée après la radiation : masquée | 2026-08-12 |
