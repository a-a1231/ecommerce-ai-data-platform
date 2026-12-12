{#- Used only to prove blue-green: --vars '{gold_fail_probe: true}' enables a test that always
    returns a row, so the build fails and the views must stay on the old colour. -#}
{{ config(enabled=var('gold_fail_probe', false)) }}
select 1 as probe from {{ ref('dim_date') }} limit 1
