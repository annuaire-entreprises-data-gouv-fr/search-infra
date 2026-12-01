import pytest

from data_pipelines_annuaire.workflows.data_pipelines.elasticsearch.data_enrichment import (
    format_slug,
)


@pytest.mark.parametrize(
    "statut_diffusion, nature_juridique, est_protege_legacy, expected",
    [
        ("O", "5710", False, "societe-dupont-sd-123456789"),
        ("O", "5710", True, "societe-dupont-sd-123456789"),
        ("P", "5710", False, "societe-dupont-123456789"),
        ("O", "1000", False, "societe-dupont-sd-123456789"),
        ("P", "1000", False, "123456789"),
        ("O", "1000", True, "123456789"),
        ("O", "2110", True, "123456789"),
        ("O", None, True, "societe-dupont-sd-123456789"),
    ],
)
def test_format_slug(statut_diffusion, nature_juridique, est_protege_legacy, expected):
    slug = format_slug(
        "societe dupont",
        "123456789",
        sigle="SD",
        statut_diffusion=statut_diffusion,
        nature_juridique_unite_legale=nature_juridique,
        est_protege_legacy=est_protege_legacy,
    )
    assert slug == expected
