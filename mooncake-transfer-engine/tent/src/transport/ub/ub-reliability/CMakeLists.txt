cmake_minimum_required(VERSION 3.16)
if(CMAKE_SOURCE_DIR STREQUAL CMAKE_CURRENT_SOURCE_DIR)
  project(ub_reliability LANGUAGES CXX)
  include(CTest)
  option(BUILD_UNIT_TESTS "Build reliability tests" ${BUILD_TESTING})
endif()

# A source bundle contains ub-reliability-core alongside the URMA adapter. Neither
# directory uses the enclosing transport's headers or build targets.
set(UB_RELIABILITY_CORE_TARGET ub_reliability_portable)
include("${CMAKE_CURRENT_SOURCE_DIR}/../ub-reliability-core/portable.cmake")
target_include_directories(ub_reliability_portable PUBLIC include)

if(TARGET tent_xport_ub)
  set(UB_RELIABILITY_DEVICE ON)
else()
  option(UB_RELIABILITY_DEVICE "Build the URMA work request interface" ON)
endif()
if(UB_RELIABILITY_DEVICE)
  find_path(
    UB_RELIABILITY_URMA_INCLUDE urma_api.h
    HINTS ${URMA_API_INCLUDE_DIR} ${URMA_INCLUDE_DIR} ${urma_INCLUDE_DIR}
          ${URMA_ROOT}
    PATH_SUFFIXES include include/urma urma)
  if(NOT UB_RELIABILITY_URMA_INCLUDE)
    message(
      FATAL_ERROR
        "Set URMA_ROOT to the UMDK headers or disable UB_RELIABILITY_DEVICE")
  endif()
  add_library(ub_reliability_device STATIC src/device.cpp src/resources.cpp
                                           src/probe.cpp)
  target_link_libraries(ub_reliability_device PUBLIC ub_reliability_portable)
  target_include_directories(ub_reliability_device SYSTEM
                             PUBLIC ${UB_RELIABILITY_URMA_INCLUDE})
  find_library(
    UB_RELIABILITY_URMA_LIBRARY urma
    HINTS ${URMA_ROOT}
    PATH_SUFFIXES lib lib64)
  if(UB_RELIABILITY_URMA_LIBRARY)
    target_link_libraries(ub_reliability_device
                          PUBLIC ${UB_RELIABILITY_URMA_LIBRARY})
  else()
    message(
      STATUS "liburma not found. Supply URMA symbols when linking the device.")
  endif()
endif()

if(BUILD_UNIT_TESTS)
  add_executable(ub_reliability_host_api_test tests/pooled_host_api_test.cpp)
  target_link_libraries(ub_reliability_host_api_test
                        PRIVATE ub_reliability_portable)
  add_test(NAME ub_reliability_host_api_test
           COMMAND ub_reliability_host_api_test)
  if(UB_RELIABILITY_DEVICE)
    add_executable(ub_reliability_device_test tests/device_test.cpp
                                              tests/fake_urma.cpp)
    target_link_libraries(ub_reliability_device_test
                          PRIVATE ub_reliability_device)
    add_test(NAME ub_reliability_device_test COMMAND ub_reliability_device_test)
  endif()
endif()

# A standalone installation is self-contained apart from Threads and the
# native SDK. Avoid adding standalone artifacts to Mooncake's install rules.
if(CMAKE_SOURCE_DIR STREQUAL CMAKE_CURRENT_SOURCE_DIR)
  include(GNUInstallDirs)
  install(TARGETS ub_reliability_portable
          ARCHIVE DESTINATION ${CMAKE_INSTALL_LIBDIR})
  install(DIRECTORY ../ub-reliability-core/include/
          DESTINATION ${CMAKE_INSTALL_INCLUDEDIR})
  install(FILES include/ub_reliability/pooled_host_api.h
                include/ub_reliability/post_acceptance.h
          DESTINATION ${CMAKE_INSTALL_INCLUDEDIR}/ub_reliability)
  if(UB_RELIABILITY_DEVICE)
    install(TARGETS ub_reliability_device
            ARCHIVE DESTINATION ${CMAKE_INSTALL_LIBDIR})
    install(FILES include/ub_reliability/device.h
            DESTINATION ${CMAKE_INSTALL_INCLUDEDIR}/ub_reliability)
  endif()
endif()

if(TARGET tent_xport_ub AND TARGET ub_reliability_device)
  add_subdirectory(tent)
endif()
