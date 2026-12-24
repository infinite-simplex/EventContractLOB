#pragma once
#include <cstddef>
#include <cstdint>
#include "Alias.hpp"
#include "EventContractTypes.hpp"
#include "OrderEvent.hpp"
#include "OrderTypes.hpp"

enum class CommandType : uint8_t {
    ENTER_ORDER,
    CANCEL_ORDER,
    REPLACE_ORDER,
    INVALID // wire frame was syntactically well-formed but semantically
            // invalid (unknown symbol, unrecognized order-type byte) — see
            // OuchProtocolHandler.cpp. Carries just enough (invalidReason)
            // for OrderBook::submit_order to reject it through the normal
            // pipeline, same as any other REJECTED order.
};


// This is the templated type for: SPSCQueue<InboundOrderCommand>
//
// The two tokens come first, each at the start of a 16-byte half. The book hashes a token right after the
// command was copied (out of the input queue, or a stream), and that copy is done with 16- or 32-byte
// stores; an 8-byte load that crosses a 16-byte boundary of such a store cannot be forwarded from it and
// stalls until the store commits. At offsets 0 and 16 every load of a token stays inside one half.
struct OuchOrderCommand {
    char        orderToken[14];     // ENTER_ORDER/REPLACE_ORDER: token identifying the RESULTING order
                                     // (for REPLACE_ORDER, this is the new token, not the one being
                                     // replaced). CANCEL_ORDER: token of the order being canceled.
    char        buySellIndicator;   // 'B' or 'S'
    CommandType type;               // wire message kind: Enter/Cancel/Replace/Invalid
    char        existingOrderToken[14]; // REPLACE_ORDER only: token of the order being replaced.
    ORDER_TYPE  orderType{ ORDER_TYPE::LIMIT }; // matching behavior, meaningful only when type == ENTER_ORDER
    RejectReason invalidReason{ RejectReason::NONE }; // meaningful only when type == CommandType::INVALID
    TraceId     trace_id;           // Token to track this specific execution
    SessionId   sessionId;          // Owning connection, stamped by NetworkGateway at parse time — see Alias.hpp
    FirmId      firmId;             // ENTER_ORDER only: client-supplied, drives self-trade prevention.
                                     // CANCEL/REPLACE leave this at 0 (unused; the target order's own
                                     // firm_id, stored on the resting Order, is what matters for those).
    uint32_t    stockLocate;        // CRITICAL: String "AAPL    " is mapped to an integer (e.g., 42)
    OrderId     orderId;            // ENTER_ORDER: freshly assigned by OuchProtocolHandler.
                                     // CANCEL_ORDER/REPLACE_ORDER: INVALID_ORDER_ID. The gateway does not
                                     // know which orders are live; the book finds the target by token.
    OrderId     replacementOrderId; // REPLACE_ORDER only: freshly assigned by OuchProtocolHandler for
                                     // the order that results if the replace succeeds — the same,
                                     // single id-minting counter ENTER_ORDER uses. Unused otherwise.
    Quantity    shares;             // Flat integer
    Price       price;              // Pre-scaled integer (no decimals, fast comparison)
};

static_assert(offsetof(OuchOrderCommand, orderToken) == 0 && offsetof(OuchOrderCommand, existingOrderToken) == 16,
    "each token must start a 16-byte half (see above)");
