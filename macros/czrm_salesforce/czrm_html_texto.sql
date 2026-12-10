{% macro czrm_html_texto(col) -%}
nullif(
    trim(
        regexp_replace(
            replace(replace(replace(replace(replace(
                regexp_replace({{ col }}, r'<[^>]*>', ' '),
                '&nbsp;', ' '), '&amp;', '&'), '&quot;', '"'), '&lt;', '<'), '&gt;', '>'),
            r'\s+', ' '
        )
    ),
'')
{%- endmacro %}
