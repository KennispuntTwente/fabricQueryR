# Fabric integration coverage: exact Arrow writes in a schema-disabled Lakehouse
test_that("schema-disabled Lakehouse writes preserve decimals and nested Arrow values", {
  fabric_test_exact_lakehouse_writes("TestLakehouseNoSchemas")
})
