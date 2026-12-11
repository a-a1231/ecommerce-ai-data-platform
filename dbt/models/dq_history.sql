-- Grain: one row per rule per run, over the three layers' _dq_results.
-- The Gold rows of this run appear only from the next run: the on-run-end hook that writes them
-- runs after all models and tests.
{% for layer in ['bronze', 'silver', 'gold'] %}
select run_ts, stage, layer, source, "table", batch_id, rule, level, outcome, detail
from {{ source(layer, '_dq_results') }}
{% if not loop.last %}union all{% endif %}
{% endfor %}
