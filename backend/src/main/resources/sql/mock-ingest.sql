WITH series_ids AS (
    SELECT nextval(pg_get_serial_sequence('pdm_core.model_series', 'model_series_id')) AS id
    FROM generate_series(1, :count)
),
new_series AS (
    INSERT INTO pdm_core.model_series (model_series_id, series_code, series_name, valid_from)
    SELECT id, 'MOCK-SER-' || id, 'Mock model series ' || id, CURRENT_DATE
    FROM series_ids
    RETURNING model_series_id
),
new_modules AS (
    INSERT INTO pdm_core.module (module_number, module_name, module_level, valid_from)
    SELECT 'MOCK-MOD-' || model_series_id, 'Mock module ' || model_series_id, 'MODULE', CURRENT_DATE
    FROM new_series
    RETURNING module_id, module_number
),
new_boms AS (
    INSERT INTO pdm_core.bill_of_material (bom_number, bom_name, module_id, valid_from)
    SELECT 'MOCK-BOM-' || module_id, 'Mock BOM ' || module_id, module_id, CURRENT_DATE
    FROM new_modules
    RETURNING bom_id, module_id
),
new_parts AS (
    INSERT INTO pdm_core.part (part_number, part_name, part_type, valid_from)
    SELECT 'MOCK-PART-' || module_id, 'Mock part ' || module_id, 'COMPONENT', CURRENT_DATE
    FROM new_modules
    RETURNING part_id, part_number, revision
),
new_bom_items AS (
    INSERT INTO pdm_core.bom_item (bom_id, part_id, position_number, quantity, valid_from)
    SELECT b.bom_id, p.part_id, '1', 1.000, CURRENT_DATE
    FROM new_boms b
    JOIN new_parts p ON p.part_number = 'MOCK-PART-' || b.module_id
    RETURNING bom_item_id
),
new_equipment AS (
    INSERT INTO pdm_core.equipment_code (code, code_name, valid_from)
    SELECT 'MOCK-EQ-' || model_series_id, 'Mock equipment ' || model_series_id, CURRENT_DATE
    FROM new_series
    RETURNING equipment_code_id, code
),
new_products AS (
    INSERT INTO pdm_core.product_overview (product_code, product_name, model_series_id, valid_from)
    SELECT 'MOCK-PROD-' || model_series_id, 'Mock product ' || model_series_id,
           model_series_id, CURRENT_DATE
    FROM new_series
    RETURNING product_overview_id, model_series_id
),
new_product_modules AS (
    INSERT INTO pdm_core.product_module (product_overview_id, module_id, mandatory, valid_from)
    SELECT p.product_overview_id, m.module_id, true, CURRENT_DATE
    FROM new_products p
    JOIN new_modules m ON m.module_number = 'MOCK-MOD-' || p.model_series_id
    RETURNING product_overview_id, module_id
),
new_rules AS (
    INSERT INTO pdm_core.product_code_rule
        (product_overview_id, module_id, equipment_code_id, valid_from)
    SELECT p.product_overview_id, m.module_id, e.equipment_code_id, CURRENT_DATE
    FROM new_products p
    JOIN new_modules m ON m.module_number = 'MOCK-MOD-' || p.model_series_id
    JOIN new_equipment e ON e.code = 'MOCK-EQ-' || p.model_series_id
    RETURNING product_code_rule_id
),
new_variant_tables AS (
    INSERT INTO pdm_core.variant_table (variant_table_code, variant_table_name)
    SELECT 'MOCK-VAR-' || module_id, 'Mock variants ' || module_id
    FROM new_modules
    RETURNING variant_table_id, variant_table_code
),
new_part_variants AS (
    INSERT INTO pdm_core.part_variant
        (variant_table_id, part_id, variant_code, variant_value, valid_from)
    SELECT v.variant_table_id, p.part_id, 'STANDARD', 'Standard mock variant', CURRENT_DATE
    FROM new_variant_tables v
    JOIN new_modules m ON v.variant_table_code = 'MOCK-VAR-' || m.module_id
    JOIN new_parts p ON p.part_number = 'MOCK-PART-' || m.module_id
    RETURNING part_variant_id
),
new_kems AS (
    INSERT INTO pdm_core.kem (kem_number, title, effective_date)
    SELECT 'MOCK-KEM-' || part_id, 'Mock change ' || part_id, CURRENT_DATE
    FROM new_parts
    RETURNING kem_id, kem_number
),
new_kem_changes AS (
    INSERT INTO pdm_core.kem_part_change (kem_id, part_id, change_type, new_revision)
    SELECT k.kem_id, p.part_id, 'ADD', p.revision
    FROM new_kems k
    JOIN new_parts p ON k.kem_number = 'MOCK-KEM-' || p.part_id
    RETURNING kem_part_change_id
),
new_pems AS (
    INSERT INTO pdm_core.pem (pem_number, kem_id, plant_code, deployment_date)
    SELECT 'MOCK-PEM-' || kem_id, kem_id, 'MOCK-PLANT', CURRENT_DATE
    FROM new_kems
    RETURNING pem_id
)
SELECT 'model_series' AS table_name, count(*) AS inserted_count FROM new_series
UNION ALL SELECT 'module', count(*) FROM new_modules
UNION ALL SELECT 'bill_of_material', count(*) FROM new_boms
UNION ALL SELECT 'part', count(*) FROM new_parts
UNION ALL SELECT 'bom_item', count(*) FROM new_bom_items
UNION ALL SELECT 'equipment_code', count(*) FROM new_equipment
UNION ALL SELECT 'product_overview', count(*) FROM new_products
UNION ALL SELECT 'product_module', count(*) FROM new_product_modules
UNION ALL SELECT 'product_code_rule', count(*) FROM new_rules
UNION ALL SELECT 'variant_table', count(*) FROM new_variant_tables
UNION ALL SELECT 'part_variant', count(*) FROM new_part_variants
UNION ALL SELECT 'kem', count(*) FROM new_kems
UNION ALL SELECT 'kem_part_change', count(*) FROM new_kem_changes
UNION ALL SELECT 'pem', count(*) FROM new_pems;
