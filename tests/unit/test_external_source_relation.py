from types import SimpleNamespace

import pytest
from dbt_common.exceptions import CompilationError

from dbt.adapters.hardcharger.relation import HardchargerRelation


def make_relation(*, resource_type, meta):
    return HardchargerRelation.create_from(
        quoting=SimpleNamespace(quoting={}),
        relation_config=SimpleNamespace(
            resource_type=resource_type,
            name="orders",
            database="warehouse",
            schema="sales",
            identifier="full",
            meta=meta,
            quoting_dict={},
            config={},
        ),
    )


def test_ordinary_relations_keep_their_names():
    expected = '"warehouse"."sales"."full"'
    assert make_relation(resource_type="source", meta={}).render() == expected
    assert (
        make_relation(resource_type="model", meta={"external_location": "x"}).render() == expected
    )


@pytest.mark.parametrize(
    argnames=("template", "expected"),
    argvalues=[
        ("'s3://bucket/{name}.parquet'", "'s3://bucket/orders.parquet'"),
        ("folder/archive (2026)", "'folder/archive (2026)'"),
        ("main.read_parquet('orders.parquet')", "main.read_parquet('orders.parquet')"),
    ],
)
def test_location_rendering(template, expected):
    relation = make_relation(resource_type="source", meta={"external_location": template})
    assert relation.render() == expected


@pytest.mark.parametrize(argnames="template", argvalues=[None, "", "{typo}", "{name"])
def test_invalid_template_names_the_source(template):
    with pytest.raises(expected_exception=CompilationError, match="orders"):
        make_relation(resource_type="source", meta={"external_location": template})
