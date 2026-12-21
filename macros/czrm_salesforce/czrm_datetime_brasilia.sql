{# Converte para o horário de Brasília um DATETIME que a raw grava em UTC. #}
{% macro czrm_datetime_brasilia(col) -%}
datetime(timestamp({{ col }}), 'America/Sao_Paulo')
{%- endmacro %}


{# Para data informada por órgão, em campo DateTime que aceita valor sem hora.
   O valor sem hora chega como 00:00:00 e já é o dia de Brasília: converter de
   UTC o levaria para as 21:00 do dia anterior. Ele fica como está, e o valor
   com hora é convertido de UTC para Brasília. #}
{% macro czrm_datetime_brasilia_data_informada(col) -%}
if(
    {{ col }} = datetime_trunc({{ col }}, day),
    {{ col }},
    {{ czrm_datetime_brasilia(col) }}
)
{%- endmacro %}
