{#
  Standard dbt `incremental` materialization, backed by Delta Lake.

  First run (or --full-refresh, or table missing) overwrites. Later runs apply
  config('incremental_strategy'):
    - merge  (default when unique_key set): upsert on unique_key. The source must be unique on the
      key; a duplicate-key source FAILS LOUD (the cardinality rule Spark/Snowflake/BigQuery raise on)
      rather than silently duplicating rows. Deduplicate the model SQL if needed.
    - insert : insert only keys not already present (idempotent across runs), requires unique_key;
      like merge, a duplicate-key source fails loud.
    - delete+insert: delete target rows whose unique_key is in the batch, then insert the WHOLE
      batch (duplicates preserved), as one commit fenced to vB that rewrites only the files holding a
      deleted row; requires unique_key.
      Differs from merge: merge updates matched rows and rejects a duplicate-key source, whereas
      delete+insert replaces whole rows and TOLERATES duplicate keys.
    - append (default when no unique_key): appends the batch. A model that reads {{ this }} (a
      read-modify-append on itself, e.g. a `max(ts) from {{ this }}` watermark) is fenced to the
      version it read automatically — a concurrent commit during the build fails it loudly instead of
      appending a duplicate; a plain append of new data is unfenced. (No dedup; that's the model SQL's
      job.)
    - microbatch: delete+insert the model's event_time window per dbt-driven batch
#}
{% materialization incremental, adapter='duckrun', supported_languages=['sql', 'python'] %}
  {%- set delta_state = none -%}
  {%- if model['language'] == 'python' -%}
    {#-- Stage the python model here (not in a helper) so dbt's submit_python_job
         depth-2 macro guard (materialization -> statement) is satisfied. --#}
    {%- set p = duckrun__delta_paths() -%}
    {#-- The model runs here, so the version its write is fenced to is captured before it. --#}
    {%- set delta_state = adapter.delta_state(p['location']) -%}
    {%- do adapter.create_schema(p['tmp']) -%}
    {% call statement('stage_model', language='python') -%}
      {{- create_table_as(False, p['tmp'], compiled_code, 'python') }}
    {%- endcall %}
  {%- endif -%}
  {% set result = duckrun__build_delta(sql, pre_hooks, post_hooks, true, delta_state) %}
  {{ return(result) }}
{% endmaterialization %}
