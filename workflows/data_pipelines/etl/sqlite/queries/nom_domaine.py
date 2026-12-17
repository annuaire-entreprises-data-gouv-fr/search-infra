# The RNE field is free text so we index it as is
# but drop the e-mails since they are often nominative
create_table_nom_domaine_query = """
    CREATE TABLE main.nom_domaine AS
    SELECT siren, nom_domaine
    FROM db_rne.nom_domaine
    WHERE nom_domaine NOT LIKE '%@%' AND trim(nom_domaine) != ''
"""
