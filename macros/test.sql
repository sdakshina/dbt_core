{%macro test()%}


{% set source_relation = api.Relation.create('source_name', 'dbo','table_name') %}
{% do log(source_relation, info=True) %}
{%endmacro %}