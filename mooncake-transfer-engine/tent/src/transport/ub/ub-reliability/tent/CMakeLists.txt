add_library(ub_reliability_tent STATIC adapter.cpp node_target_quota.cpp)
target_compile_features(ub_reliability_tent PUBLIC cxx_std_20)
target_include_directories(ub_reliability_tent
                           PUBLIC ${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(ub_reliability_tent PUBLIC ub_reliability_device
                                                 tent_common Urma::urma)
