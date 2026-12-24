# Event-contract-specific shared vocabulary (Price/Quantity/OrderId types,
# order/event structs, GTD scheduler interface). The generic pipeline types
# live in Core. Headers here #include "Alias.hpp" etc., so this links Core
# rather than just exposing its own directory.
add_library(ExchangeCommon INTERFACE)

# Expose this directory's headers to anything that links against it
target_include_directories(ExchangeCommon INTERFACE ${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(ExchangeCommon INTERFACE Core)

# Ids are minted in [1, EVENTCONTRACT_ORDER_ID_LIMIT) and never reused, so this bounds how many
# enters and replaces one run can take. Each replica keeps one 8-byte lookup slot per id, so the
# default (10,000,000) costs 80 MB per replica. Raise it in a separate build directory for long
# load tests; the gateway and the replicas are built together, so they always agree on it.
set(EVENTCONTRACT_ORDER_ID_LIMIT "10000000" CACHE STRING "Order ids per run (one lookup slot each in every replica)")
if(NOT EVENTCONTRACT_ORDER_ID_LIMIT MATCHES "^[1-9][0-9]*$")
  message(FATAL_ERROR "EVENTCONTRACT_ORDER_ID_LIMIT must be a positive integer, got '${EVENTCONTRACT_ORDER_ID_LIMIT}'")
endif()
target_compile_definitions(ExchangeCommon INTERFACE EVENTCONTRACT_ORDER_ID_LIMIT=${EVENTCONTRACT_ORDER_ID_LIMIT})
