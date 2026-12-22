{# Tira as tags de um HTML e devolve texto puro, com quebra de linha no fim de
   bloco. Decodifica as entidades &nbsp;, &quot;, &lt;, &gt;, &#39; e &#x27;, e
   &amp; por último, para que &amp;lt; vire &lt; e não <. O espaço não separável
   (U+00A0) conta como espaço. Texto vazio vira nulo. #}
{% macro czrm_html_texto(col) -%}
nullif(
    trim(
        regexp_replace(
            regexp_replace(
                replace(
                    regexp_replace(
                        replace(replace(replace(replace(
                            regexp_replace(
                                regexp_replace({{ col }}, r'(?i)<br\s*/?>|</(p|li|div|tr|h[1-6])>', '\n'),
                                r'<[^>]*>', ' '),
                            '&nbsp;', ' '), '&quot;', '"'), '&lt;', '<'), '&gt;', '>'),
                        r'(?i)&#(39|x27);', "'"),
                    '&amp;', '&'),
                r'[ \t\r\f\v\x{00A0}]+', ' '
            ),
            r'\s*\n\s*', '\n'
        )
    ),
'')
{%- endmacro %}
