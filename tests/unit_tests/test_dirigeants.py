from data_pipelines_annuaire.workflows.data_pipelines.rne.database.map_rne import (
    map_rne_dirigeant_pp_to_ul,
)
from data_pipelines_annuaire.workflows.data_pipelines.rne.database.rne_model import (
    DescriptionPersonne,
    Entrepreneur,
)


def test_map_dirigeant_pp_stores_missing_names_as_null():
    stock = Entrepreneur(
        descriptionPersonne=DescriptionPersonne(nom="", nomUsage="", prenoms=[])
    )
    flux = Entrepreneur(descriptionPersonne=DescriptionPersonne())
    for entrepreneur in (stock, flux):
        dirigeant = map_rne_dirigeant_pp_to_ul(entrepreneur)
        assert (dirigeant.nom, dirigeant.nom_usage, dirigeant.prenoms) == (
            None,
            None,
            None,
        )


def test_map_dirigeant_pp_joins_prenoms():
    entrepreneur = Entrepreneur(
        descriptionPersonne=DescriptionPersonne(prenoms=["Henri", "", "René"])
    )
    assert map_rne_dirigeant_pp_to_ul(entrepreneur).prenoms == "Henri René"
