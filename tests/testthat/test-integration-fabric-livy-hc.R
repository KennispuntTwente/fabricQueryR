# Fabric integration coverage: high-concurrency Livy lifecycles

test_that("high-concurrency Livy handles have independent lifecycles", {
  fabric_test_hc_lifecycle(
    require_packed = fabric_test_feature_required("packed-livy")
  )
})
