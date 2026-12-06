# Fabric integration coverage: high-concurrency Livy lifecycles

test_that("high-concurrency Livy handles have independent lifecycles", {
  fabric_test_hc_lifecycle()
})

test_that("packed high-concurrency Livy sessions isolate their REPLs", {
  if (!fabric_test_feature_required("packed-livy")) {
    skip(
      "Packed-session evidence belongs to the required packed-livy feature lane"
    )
  }
  fabric_test_hc_lifecycle(require_packed = TRUE)
})
