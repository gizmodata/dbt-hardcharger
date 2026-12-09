import re
from dataclasses import dataclass
from typing import Any, Self

from dbt.adapters.base.relation import BaseRelation, Policy
from dbt.adapters.contracts.relation import HasQuoting, RelationConfig
from dbt_common.exceptions import CompilationError

_SQL_IDENTIFIER = r'(?:[\w$]+|"(?:""|[^"])+")'
_TABLE_FUNCTION = re.compile(pattern=rf"{_SQL_IDENTIFIER}(?:\s*\.\s*{_SQL_IDENTIFIER})*\s*\(")


class HardchargerIncludePolicy(Policy):
    database: bool = True
    schema: bool = True
    identifier: bool = True


class HardchargerQuotePolicy(Policy):
    database: bool = True
    schema: bool = True
    identifier: bool = True


@dataclass(frozen=True, eq=False, repr=False)
class HardchargerRelation(BaseRelation):
    include_policy = HardchargerIncludePolicy()
    quote_policy = HardchargerQuotePolicy()
    external_location: str | None = None

    @classmethod
    def create_from(
        cls, quoting: HasQuoting, relation_config: RelationConfig, **kwargs: Any
    ) -> Self:
        # dbt merges source and table meta on the parsed source node, with the table winning.
        if (
            relation_config.resource_type == "source"
            and "external_location" in relation_config.meta
        ):
            template = relation_config.meta["external_location"]
            if not isinstance(template, str) or not template.strip():
                raise CompilationError(
                    msg=f"{relation_config.name}: external_location must be a nonempty string"
                )
            try:
                location = template.format(
                    name=relation_config.name,
                    identifier=relation_config.identifier,
                    schema=relation_config.schema,
                    database=relation_config.database,
                ).strip()
            except (KeyError, IndexError, ValueError, AttributeError) as exc:
                raise CompilationError(
                    msg=f"Invalid external_location for source {relation_config.name}: {exc}"
                ) from exc

            # DuckDB accepts a table function or a SQL string literal directly in FROM.
            is_expression = location.endswith(")") and (
                location.startswith("(") or _TABLE_FUNCTION.match(string=location)
            )
            if not location.startswith("'") and not is_expression:
                location = "'" + location.replace("'", "''") + "'"
            kwargs["external_location"] = location
        return super().create_from(quoting=quoting, relation_config=relation_config, **kwargs)

    def render(self) -> str:
        return self.external_location if self.external_location is not None else super().render()
