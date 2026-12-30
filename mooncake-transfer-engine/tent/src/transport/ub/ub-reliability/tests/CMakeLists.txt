add_executable(ub_reliability_host_api_test pooled_host_api_test.cpp)
target_link_libraries(ub_reliability_host_api_test
                      PRIVATE ub_reliability_portable)
add_test(NAME ub_reliability_host_api_test COMMAND ub_reliability_host_api_test)

if(TARGET ub_reliability_device)
  add_executable(ub_reliability_device_test device_test.cpp fake_urma.cpp)
  target_link_libraries(ub_reliability_device_test
                        PRIVATE ub_reliability_device)
  add_test(NAME ub_reliability_device_test COMMAND ub_reliability_device_test)
endif()

if(TARGET ub_reliability_tent)
  add_executable(
    ub_reliability_tent_test
    adapter_test.cpp install_test.cpp node_target_quota_test.cpp fake_urma.cpp
    fake_discovery.cpp)
  add_executable(ub_reliability_blackbox_st blackbox_test.cpp fake_urma.cpp
                                            fake_discovery.cpp)
  foreach(target IN ITEMS ub_reliability_tent_test ub_reliability_blackbox_st)
    if(NOT URMA_LIBRARY)
      # Exercise native discovery with SDK headers and the test provider.
      target_sources(${target} PRIVATE ../../urma_adapter.cpp
                                       ../tent/install.cpp)
      target_compile_definitions(${target} PRIVATE TENT_HAS_REAL_URMA=1)
    endif()
    target_link_libraries(${target} PRIVATE ub_reliability_tent gtest
                                            gtest_main tent_link_group)
    add_test(NAME ${target} COMMAND ${target})
    set_tests_properties(${target} PROPERTIES TIMEOUT 30)
  endforeach()

  # Intercept allocation only inside the dedicated fault-injection executable.
  if(CMAKE_SYSTEM_NAME STREQUAL "Linux"
     AND CMAKE_CXX_COMPILER_ID STREQUAL "GNU"
     AND CMAKE_SIZEOF_VOID_P EQUAL 8)
    add_executable(ub_reliability_allocation_test allocation_test.cpp
                                                  fake_urma.cpp)
    target_link_libraries(
      ub_reliability_allocation_test PRIVATE ub_reliability_tent gtest_main
                                             tent_link_group)
    target_link_options(ub_reliability_allocation_test PRIVATE
                        "LINKER:--wrap=_Znwm" "LINKER:--wrap=_Znam")
    add_test(NAME ub_reliability_allocation_test
             COMMAND ub_reliability_allocation_test)
  endif()
endif()
