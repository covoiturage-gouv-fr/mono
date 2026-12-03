{#
  user_od_month projeté sur un périmètre : une ligne par (code, user_id, role, incremental_date),
  trajets cumulés et masque des jours actifs fusionné.
  Règles de filtered_carpools(strict=true) : aom exclut les AOM régionales, aomreg exclut les
  trajets internes à une AOM, millésime de perimeters et versions custom à la date.
  both : UNION des codes départ et arrivée, une paire interne au territoire n'est comptée
  qu'une fois. where : filtre sur u.incremental_date (fenêtre incrémentale de l'appelant),
  injecté tel quel : chaîne fixe du modèle, jamais une var() ou une valeur externe.
#}
{% macro user_presence(perim, direction='both', where='TRUE') %}

  {% if direction not in ['from', 'to', 'both'] %}
    {{ exceptions.raise_compiler_error("user_presence : direction invalide " ~ direction) }}
  {% endif %}

  {% set aom_region = ref('aom_region') %}
  {% set perim_join %}
    LEFT JOIN {{ ref('perimeters') }} AS ps
      ON ps.arr = u.start_arr AND u.incremental_date >= ps.valid_from AND u.incremental_date < ps.valid_until
    LEFT JOIN {{ ref('perimeters') }} AS pe
      ON pe.arr = u.end_arr AND u.incremental_date >= pe.valid_from AND u.incremental_date < pe.valid_until
  {% endset %}

  {% if perim == 'arr' %}
    {% set cfg = {'start': 'u.start_arr', 'end': 'u.end_arr', 'start_join': '', 'end_join': '', 'where': 'TRUE'} %}
  {% elif perim == 'plm' %}
    {% set cfg = {
      'start': 'plm.com', 'end': 'plm.com',
      'start_join': 'INNER JOIN (' ~ plm_perim() ~ ') AS plm ON plm.arr = u.start_arr',
      'end_join': 'INNER JOIN (' ~ plm_perim() ~ ') AS plm ON plm.arr = u.end_arr',
      'where': 'TRUE'
    } %}
  {% elif perim in ['epci', 'dep', 'reg', 'country'] %}
    {% set cfg = {'start': 'ps.' ~ perim, 'end': 'pe.' ~ perim, 'start_join': perim_join, 'end_join': perim_join, 'where': 'TRUE'} %}
  {% elif perim == 'aom' %}
    {% set aom_join = perim_join ~ ' LEFT JOIN ' ~ aom_region ~ ' AS excl_s ON excl_s.aom = ps.aom LEFT JOIN ' ~ aom_region ~ ' AS excl_e ON excl_e.aom = pe.aom' %}
    {% set cfg = {
      'start': 'CASE WHEN excl_s.aom IS NULL THEN ps.aom END',
      'end': 'CASE WHEN excl_e.aom IS NULL THEN pe.aom END',
      'start_join': aom_join, 'end_join': aom_join, 'where': 'TRUE'
    } %}
  {% elif perim == 'aomreg' %}
    {% set aomreg_join = perim_join ~ ' LEFT JOIN ' ~ aom_region ~ ' AS aomr_s ON aomr_s.reg = ps.reg LEFT JOIN ' ~ aom_region ~ ' AS aomr_e ON aomr_e.reg = pe.reg' %}
    {% set cfg = {
      'start': 'aomr_s.aom', 'end': 'aomr_e.aom',
      'start_join': aomreg_join, 'end_join': aomreg_join,
      'where': 'NOT (ps.aom IS NOT NULL AND pe.aom IS NOT NULL AND ps.aom = pe.aom)'
    } %}
  {% elif perim == 'custom' %}
    {% set cfg = {
      'start': 'cp.code', 'end': 'cp.code',
      'start_join': 'INNER JOIN ' ~ ref('custom_perimeters') ~ ' AS cp ON cp.arr = u.start_arr AND u.incremental_date >= cp.valid_from AND u.incremental_date < cp.valid_until',
      'end_join': 'INNER JOIN ' ~ ref('custom_perimeters') ~ ' AS cp ON cp.arr = u.end_arr AND u.incremental_date >= cp.valid_from AND u.incremental_date < cp.valid_until',
      'where': 'TRUE'
    } %}
  {% else %}
    {{ exceptions.raise_compiler_error("user_presence : périmètre non géré " ~ perim) }}
  {% endif %}

  {% set sides = {'from': ['start'], 'to': ['end'], 'both': ['start', 'end']}[direction] %}

  SELECT
    code,
    user_id,
    role,  -- noqa: RF04
    incremental_date,
    SUM(carpools)::bigint AS carpools,
    BIT_OR(active_days)   AS active_days
  FROM (
    {% for side in sides %}
      SELECT
        u.user_id, u.role, u.start_arr, u.end_arr, u.incremental_date, u.carpools, u.active_days,
        {{ cfg[side] }} AS code
      FROM {{ ref('user_od_month') }} AS u
      {{ cfg[side ~ '_join'] }}
      WHERE {{ cfg.where }} AND ({{ where }})
      {% if not loop.last %}UNION{% endif %}
    {% endfor %}
  ) AS projected
  WHERE code IS NOT NULL
  GROUP BY 1, 2, 3, 4

{% endmacro %}
