function(expect_rejected executable expected_error)
  execute_process(
    COMMAND "${executable}" ${ARGN}
    RESULT_VARIABLE result
    ERROR_VARIABLE error_output
    TIMEOUT 3)
  if(NOT "${result}" STREQUAL "1" OR NOT error_output MATCHES "${expected_error}")
    message(FATAL_ERROR "Expected exit 1 and '${expected_error}', got '${result}': ${error_output}")
  endif()
endfunction()

if(DEFINED DAEMON)
  expect_rejected("${DAEMON}" "Usage:")
  expect_rejected(
    "${DAEMON}" "Invalid NoF Store argument" nqn.2026-12.test:disk invalid
    127.0.0.1 4420 tcp 127.0.0.1:5001 127.0.0.1:2379 cli-test)
  expect_rejected(
    "${DAEMON}" "Invalid NoF Store argument" nqn.2026-12.test:disk 1
    127.0.0.1 4420 tcp 127.0.0.1:5001 127.0.0.1:2379 cli-test invalid)
endif()

if(DEFINED MASTER)
  expect_rejected(
    "${MASTER}" "ha_mode must be single_master or submaster"
    --ha_mode=unknown)
  expect_rejected(
    "${MASTER}" "ha_mode=submaster requires etcd HA"
    --ha_mode=submaster --enable_ha=false)
  expect_rejected(
    "${MASTER}" "ha_mode=submaster requires etcd HA"
    --ha_mode=submaster --enable_ha=true --ha_backend_type=etcd --enable_oplog=true
    --cluster_id=cli-test --rpc_address=127.0.0.1 --submaster_standby_copies=3)
endif()
