{# Les codes se recouvrent entre perims (SIREN d'EPCI AOM = code aom, SIREN de région =
   code aom et aomreg, INSEE dep '11' = reg '11') : les vues mb_* se filtrent toujours
   sur perim. Famille séparée de aom/aomreg pour garder mb_aom_* tel que lu par les
   dashboards AOM. #}
{% macro mb_territory_perims() %}
  {% do return(['epci', 'dep', 'reg', 'country']) %}
{% endmacro %}
