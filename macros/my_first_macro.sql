{% macro my_first_macro(target_schema,source_schema) %}
    
    -- {# 1. Ensure this only runs during execution, not parsing #}
    {% if not execute %}
        {{ return('') }}
    {% endif %}

    {{ log("Starting CDC Pipeline Deployment...", info=True) }}

    -- {# STEP 1: FETCH THE TABLE LIST (From your diagram's top box) --- #}
    {% set get_tables_sql %}
        select table_name 
        from information_schema.tables
        where 
           table_name like 'ENT_DIM_CUSTOMER%' and table_name not like '%GOLD%'
    {% endset %}
    
    {% set tables = run_query(get_tables_sql).columns[0].values() %}
    {{ log("Found " ~ tables , info=True) }}
    {{ log("Found " ~ tables |length ~ " tables to process.", info=True) }}

    {# --- LOOP THROUGH EACH TABLE --- #}
    {% for table_name in tables %}
        {{ log("Deploying infrastructure for: " ~ table_name, info=True) }}
        
        {% set stream_name = table_name ~ '_STREAM' %}
        {{log("Stream Name: " ~stream_name, info=True)}}
        {% set task_name = table_name ~ '_TASK' %}
        {{log("Task Name: " ~task_name, info=True)}}
        
        -- {# STEP 2: DYNAMIC COLUMN SELECTION }
        {# We need the exact columns from the source table to build the MERGE statement #}
        {% set src_relation = api.Relation.create(database='dev', schema='dbo', identifier=table_name) %}
        {{log("src_relation: " ~src_relation, info=True)}}
        {% set columns = adapter.get_columns_in_relation(src_relation) %}
        {{log("columns: " ~columns, info=True)}}
        
        -- {# Create a list of just the column names #}
        {% set col_names = [] %}
        {% for col in columns %}
            {% do col_names.append(col.name) %}
            {{log("col_names: " ~col_names, info=True)}}
        {% endfor %}
        -- {# --- STEP 3: CREATE THE STREAM --- #}
        {% set create_stream_sql %}
            CREATE STREAM IF NOT EXISTS {{ target.database }}.{{ target_schema }}.{{ stream_name }}
            ON TABLE {{ target.database }}.{{ source_schema }}.{{ table_name }};
        {% endset %}
        {{log("create_stream_sql:" ~ create_stream_sql,info=true)}}
        -- {% do run_query(create_stream_sql) %}--


        -- {# --- STEP 4 & 5: CREATE TASK WITH DYNAMIC MERGE --- #}
        {# We loop through the columns we fetched in Step 2 to build the UPDATE and INSERT logic #}
        {% set create_task_sql %}
            CREATE OR REPLACE TASK {{ target.database }}.{{ target_schema }}.{{ task_name }}
            WAREHOUSE = {{ warehouse_name }}
            SCHEDULE = '{{ schedule_minutes }} MINUTE'
            WHEN SYSTEM$STREAM_HAS_DATA('{{ target.database }}.{{ target_schema }}.{{ stream_name }}')
            AS
            MERGE INTO {{ target.database }}.{{ target_schema }}.{{ table_name }} target
            USING {{ target.database }}.{{ target_schema }}.{{ stream_name }} source
            ON target.{{ pk_column }} = source.{{ pk_column }}
            
            -- Handle Updates (where row existed before and was updated)
            WHEN MATCHED AND source.METADATA$ACTION = 'INSERT' AND source.METADATA$ISUPDATE = TRUE THEN
                UPDATE SET
                {% for col in col_names if col != pk_column %}
                    target.{{ col }} = source.{{ col }}{% if not loop.last %}, {% endif %}
                {% endfor %}
            
            -- Handle Inserts (brand new rows)
            WHEN NOT MATCHED AND source.METADATA$ACTION = 'INSERT' THEN
                INSERT ({{ col_names | join(', ') }})
                VALUES (source.{{ col_names | join(', source.') }});
        {% endset %}
                {{log("create_task_sql:" ~create_task_sql,info=true)}}
                {#% do run_query(create_task_sql) %#}

    {%endfor%}
{% endmacro %}