# Fabric integration coverage: exact Arrow writes in a schema-enabled Lakehouse
test_that("schema-enabled Lakehouse writes preserve decimals and nested Arrow values", {
  fabric_test_exact_lakehouse_writes("TestLakehouse")
})
