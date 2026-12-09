# Named arguments

Use named arguments at call sites whenever the API accepts them, including in tests and
examples. For example, write `project.run_sql(sql=query, fetch="all")`. Use positional
arguments for positional-only parameters and variadic positional APIs such as dbt's
`source('sales', 'orders')`. Apply this convention to new and edited code.
