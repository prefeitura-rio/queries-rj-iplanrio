{# Converte coordenadas UTM fuso 23S (x = leste, y = norte, em metros) para
   latitude e longitude em graus (SIRGAS 2000 ≈ WGS84), em SQL puro. Usa a
   série de Krüger de 3ª ordem, com erro sub-milimétrico dentro do fuso.
   datum='sad69' aplica antes a translação SAD69 → SIRGAS 2000 no plano UTM,
   que é constante no município do Rio (variação < 0,1 m), mas não vale fora
   da região. #}
{% macro _utm_inverse(x, y, datum='sirgas2000') -%}
    {%- if datum == 'sad69' -%}
        {%- set x = "(" ~ x ~ ") - 44.64" -%}
        {%- set y = "(" ~ y ~ ") - 45.63" -%}
    {%- elif datum != 'sirgas2000' -%}
        {{ exceptions.raise_compiler_error("datum inválido: " ~ datum) }}
    {%- endif -%}
    {%- set a = 6378137.0 -%}
    {%- set f = 1 / 298.257222101 -%}
    {%- set k0 = 0.9996 -%}
    {%- set n = f / (2 - f) -%}
    {%- set big_a = a / (1 + n) * (1 + n ** 2 / 4 + n ** 4 / 64) -%}
    {%- set beta = [
        n / 2 - 2 / 3 * n ** 2 + 37 / 96 * n ** 3,
        n ** 2 / 48 + n ** 3 / 15,
        17 / 480 * n ** 3,
    ] -%}
    {%- set delta = [
        2 * n - 2 / 3 * n ** 2 - 2 * n ** 3,
        7 / 3 * n ** 2 - 8 / 5 * n ** 3,
        56 / 15 * n ** 3,
    ] -%}
    {%- set xi = "(((" ~ y ~ ") - 10000000.0) / " ~ (k0 * big_a) ~ ")" -%}
    {%- set eta = "(((" ~ x ~ ") - 500000.0) / " ~ (k0 * big_a) ~ ")" -%}
    {%- set xi_p -%}
        ({{ xi }}{% for b in beta %} - {{ b }} * sin({{ 2 * loop.index }} * {{ xi }}) * cosh({{ 2 * loop.index }} * {{ eta }}){% endfor %})
    {%- endset -%}
    {%- set eta_p -%}
        ({{ eta }}{% for b in beta %} - {{ b }} * cos({{ 2 * loop.index }} * {{ xi }}) * sinh({{ 2 * loop.index }} * {{ eta }}){% endfor %})
    {%- endset -%}
    {%- set chi = "asin(sin(" ~ xi_p ~ ") / cosh(" ~ eta_p ~ "))" -%}
    {%- set lat -%}
        ({{ chi }}{% for d in delta %} + {{ d }} * sin({{ 2 * loop.index }} * {{ chi }}){% endfor %}) * 180 / acos(-1)
    {%- endset -%}
    {%- set lon -%}
        (-45 + atan2(sinh({{ eta_p }}), cos({{ xi_p }})) * 180 / acos(-1))
    {%- endset -%}
    {{ return({"latitude": lat, "longitude": lon}) }}
{%- endmacro %}

{% macro utm_to_latitude(x, y, datum='sirgas2000') -%}
    {{ _utm_inverse(x, y, datum)["latitude"] }}
{%- endmacro %}

{% macro utm_to_longitude(x, y, datum='sirgas2000') -%}
    {{ _utm_inverse(x, y, datum)["longitude"] }}
{%- endmacro %}
