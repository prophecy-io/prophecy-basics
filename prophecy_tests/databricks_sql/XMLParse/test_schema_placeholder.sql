-- Test: XMLParse macro with Parse from schema, using the schema placeholder shown in the gem (Databricks SQL)
-- The placeholder describes the children of the root element; the outermost element is the row.
-- Parsing the placeholder sample record with it must give values, not NULLs.

WITH test_data AS (
    SELECT 1 AS id, '<root><person><id>1</id><name><first>John</first><last>Doe</last></name><address><street>Main St</street><city>Springfield</city><zip>12345</zip></address></person></root>' AS xml_col
),

actual_result AS (
    {{ prophecy_basics.XMLParse(
        relation_name=['test_data'],
        columnName='xml_col',
        parsingMethod='parseFromSchema',
        sampleRecord='',
        sampleSchema='STRUCT<
  person: STRUCT<
    id: INT,
    name: STRUCT<first: STRING, last: STRING>,
    address: STRUCT<street: STRING, city: STRING, zip: INT>
  >
>'
    ) }}
)

-- Test passes if the placeholder schema parses the sample record (returns 0 rows)
-- Test fails if any parsed value is NULL or different (returns rows)
SELECT id, xml_col_parsed
FROM actual_result
WHERE xml_col_parsed.person.name.first IS NULL
   OR xml_col_parsed.person.name.first != 'John'
   OR xml_col_parsed.person.address.city IS NULL
   OR xml_col_parsed.person.address.city != 'Springfield'
