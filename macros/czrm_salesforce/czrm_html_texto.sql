{% macro czrm_html_texto(col) -%}
nullif(
    trim(
        regexp_replace(
            regexp_replace(
                replace(replace(replace(replace(replace(
                    regexp_replace(
                        regexp_replace({{ col }}, r'(?i)<br\s*/?>|</(p|li|div|tr|h[1-6])>', '\n'),
                        r'<[^>]*>', ' '),
                    '&nbsp;', ' '), '&amp;', '&'), '&quot;', '"'), '&lt;', '<'), '&gt;', '>'),
                r'[ \t\r\f\v]+', ' '
            ),
            r'\s*\n\s*', '\n'
        )
    ),
'')
{%- endmacro %}
