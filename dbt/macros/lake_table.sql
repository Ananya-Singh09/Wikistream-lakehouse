{#
  Read a table from the lake.
    LAKE_ROOT   empty -> ../lake (local), or an absolute path, or abfss://container@account.dfs.core.windows.net
    LAKE_FORMAT delta (default) or parquet (CI fixtures, no Delta extension needed)
#}
{% macro lake_table(path) -%}
  {%- set root = env_var('LAKE_ROOT', '') | trim -%}
  {%- if root == '' -%}{%- set root = '../lake' -%}{%- endif -%}
  {%- set root = root.rstrip('/') -%}
  {%- if env_var('LAKE_FORMAT', 'delta') == 'parquet' -%}
    read_parquet('{{ root }}/{{ path }}/**/*.parquet', hive_partitioning = true)
  {%- else -%}
    delta_scan('{{ root }}/{{ path }}')
  {%- endif -%}
{%- endmacro %}
