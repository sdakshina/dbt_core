{{ config(
    materialized='incremental',
    unique_key='id'
) }}


WITH source_data AS (
    SELECT * FROM {{ source('DEV', 'ENT_FACT_SALES') }}
),

final AS (
    SELECT
        sales_id,
        date_key,
        customer_key,
        product_key,
        store_key,
        employee_key,
        promo_key,
        ship_key,
        quantity,
        total_amount
    FROM source_data
)

SELECT * FROM final


