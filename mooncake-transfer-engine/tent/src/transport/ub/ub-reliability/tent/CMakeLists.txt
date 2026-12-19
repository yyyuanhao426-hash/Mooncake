add_library(ub_reliability_tent STATIC adapter.cpp node_target_quota.cpp)
target_compile_features(ub_reliability_tent PUBLIC cxx_std_20)
target_include_directories(ub_reliability_tent
                           PUBLIC ${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(ub_reliability_tent PUBLIC ub_reliability_device
                                                 tent_common Urma::urma)
if(BUILD_UNIT_TESTS)
  add_executable(
    ub_reliability_tent_test adapter_test.cpp install_test.cpp
                             ../tests/fake_urma.cpp ../tests/fake_discovery.cpp)
  if(NOT URMA_LIBRARY)
    # Exercise native discovery with SDK headers and the test provider.
    target_sources(ub_reliability_tent_test PRIVATE ../../urma_adapter.cpp
                                                    install.cpp)
    target_compile_definitions(ub_reliability_tent_test
                               PRIVATE TENT_HAS_REAL_URMA=1)
  endif()
  target_link_libraries(
    ub_reliability_tent_test PRIVATE ub_reliability_tent gtest gtest_main
                                     tent_link_group)
  add_test(NAME ub_reliability_tent_test COMMAND ub_reliability_tent_test)
  set_tests_properties(ub_reliability_tent_test PROPERTIES TIMEOUT 30)
endif()
