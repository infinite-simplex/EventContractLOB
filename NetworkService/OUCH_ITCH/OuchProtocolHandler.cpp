#include "OuchProtocolHandler.hpp"
#include "OUCH.hpp"
#include <cstddef>



// ---- Wire-format helpers -------------------------------------------------
// ASSUMPTION: all multi-byte integers on the wire are big-endian.

namespace {

    uint16_t readBE16(const char* p) {
        return (static_cast<uint8_t>(p[0]) << 8) | static_cast<uint8_t>(p[1]);
    }

    uint32_t readBE32(const char* p) {
        return (static_cast<uint32_t>(static_cast<uint8_t>(p[0])) << 24)
            | (static_cast<uint32_t>(static_cast<uint8_t>(p[1])) << 16)
            | (static_cast<uint32_t>(static_cast<uint8_t>(p[2])) << 8)
            | static_cast<uint32_t>(static_cast<uint8_t>(p[3]));
    }

    // wirePrice is OUCH's real fixed-point value (dollars * 10000, e.g.
    // $0.42 -> 4200). This exchange's Price is whole cents, 0-100
    // (WORST_BID..WORST_ASK). Since cents = dollars * 100, and the wire
    // value already is dollars * 10000, dividing by 100 recovers cents
    // exactly — an unmodified real OUCH client needs no special-casing to
    // trade here. A sub-cent remainder (wirePrice % 100 != 0) is truncated,
    // not rejected: this exchange's domain cannot represent it at all, and
    // rejecting a client for using OUCH's full fixed-point precision would
    // defeat the point of accepting real, unmodified OUCH frames.
    bool decodePrice(uint32_t wirePrice, Price& outPrice) {
        uint32_t cents = wirePrice / 100;
        if (cents > WORST_ASK) return false;
        outPrice = static_cast<Price>(cents); // narrows only after the bounds check
        return true;
    }

    // Real OUCH's ENTER_ORDER has no order-type byte — this exchange's own
    // ORDER_TYPE distinctions (LIMIT/IOC/GTD/...) are instead recovered from
    // timeInForce, per the real OUCH 4.2 sentinel table: 0 = Immediate or
    // Cancel, 99998 = "Market Hours" (auto-cancel at that day's market
    // close — functionally this exchange's own GOOD_TILL_DAY). 99999
    // ("System Hours") and 99996 ("Extended Trading Close") have no clean
    // equivalent in this exchange's ORDER_TYPE model and are deliberately
    // left unmapped rather than guessed at; every other value, including
    // those two, falls through to a plain LIMIT order — a safe, harmless
    // default, not a rejection.
    ORDER_TYPE mapTimeInForce(uint32_t timeInForce) {
        switch (timeInForce) {
        case 0:     return ORDER_TYPE::IMMEDIATE_OR_CANCEL;
        case 99998: return ORDER_TYPE::GOOD_TILL_DAY;
        default:    return ORDER_TYPE::LIMIT;
        }
    }

} // namespace

// ---------------------------------------------------------------------------
// Real NASDAQ OUCH 4.2 wire structs, from OUCH.hpp. Frame on the wire:
//   [2B BE payloadLen][1B msgType]<rest of that OUCH.hpp struct>
// payloadLen == sizeof() the matching struct (messageType byte included).
// The [2B len] envelope is this project's own transport framing (real OUCH
// runs over SoupBinTCP, not implemented here) — only what follows msgType
// is byte-accurate to the real spec. Each case reads its fields straight
// from the buffer, at their offsetof in the matching #pragma pack(1) struct:
// multi-byte fields through readBE16/readBE32 for the wire's big-endianness
// (this project's own machines are little-endian); char/char[N] fields need
// no swap. Casting the buffer to a struct pointer instead would read an
// object that was never created there, which the standard leaves undefined.
// Copying the whole frame into a local struct is defined too, but costs a
// stack copy whose fields then cannot be forwarded from the copy's stores.
//
// Error policy, split by whether a command can even be built from the bytes:
//   - Structurally uninterpretable (wrong length, unrecognized msgType):
//     nothing downstream could parse it either. Returns PARSE_FATAL_ERROR;
//     NetworkGateway closes the connection rather than stalling on bytes
//     that will never parse.
//   - Well-formed frame, invalid content (unknown symbol, price outside
//     [WORST_BID, WORST_ASK], shares outside (0, MAX_ORDER_QUANTITY] on an
//     enter/replace): a real OuchOrderCommand can still be built.
//     Returns totalFrameLen with type = CommandType::INVALID and flows
//     through the normal OrderBook reject pipeline — same as CANCEL_ORDER's
//     unknown-token case below, which is accepted, not rejected, at this
//     layer.
// ---------------------------------------------------------------------------

size_t OuchProtocolHandler::validateAndParse(const char* buf, size_t availableLen, OuchOrderCommand& outCmd) {
    constexpr size_t LENGTH_FIELD_SIZE = 2;

    if (availableLen < LENGTH_FIELD_SIZE) {
        return 0; // not even enough to read the length field yet
    }

    uint16_t payloadLen = readBE16(buf);
    size_t totalFrameLen = LENGTH_FIELD_SIZE + payloadLen;

    if (availableLen < totalFrameLen) {
        return 0; // full frame hasn't arrived yet
    }
    if (payloadLen < 1) {
        return PARSE_FATAL_ERROR; // no type byte at all — can't tell what this even is
    }

    char msgType = buf[LENGTH_FIELD_SIZE];

    switch (msgType) {
    case 'O': { // ENTER_ORDER
        if (payloadLen != sizeof(OUCHEnterOrder)) {
            return PARSE_FATAL_ERROR;
        }
        using Wire = OUCHEnterOrder;
        const char* frame = buf + LENGTH_FIELD_SIZE;

        std::memcpy(outCmd.orderToken, frame + offsetof(Wire, orderToken), 14);
        outCmd.buySellIndicator = frame[offsetof(Wire, buySellIndicator)];
        outCmd.shares = readBE32(frame + offsetof(Wire, shares));

        uint16_t stockLocate = m_symbolRegistry.lookup(frame + offsetof(Wire, stock));
        if (stockLocate == SymbolRegistry::INVALID_SLOT) {
            // Well-formed frame, invalid content — reject downstream rather
            // than disconnect (see error-policy note above). Bail out here
            // rather than parsing further: orderId is never minted and the
            // token is never registered, same as replace_order's own
            // UNKNOWN_ORDER reject when no real order exists.
            outCmd.type = CommandType::INVALID;
            outCmd.invalidReason = RejectReason::UNKNOWN_SYMBOL;
            return totalFrameLen;
        }
        outCmd.stockLocate = stockLocate; // widens uint16_t -> uint32_t, fine

        uint32_t wirePrice = readBE32(frame + offsetof(Wire, price));
        Price decodedPrice{};
        if (!decodePrice(wirePrice, decodedPrice)) {
            outCmd.type = CommandType::INVALID;
            outCmd.invalidReason = RejectReason::PRICE_OUT_OF_RANGE;
            return totalFrameLen;
        }
        outCmd.price = decodedPrice;

        if (!is_valid_order_quantity(outCmd.shares)) { // real OUCH: shares > 0 and < 1,000,000
            outCmd.type = CommandType::INVALID;
            outCmd.invalidReason = RejectReason::INVALID_QUANTITY;
            return totalFrameLen;
        }

        uint32_t timeInForce = readBE32(frame + offsetof(Wire, timeInForce));
        outCmd.orderType = mapTimeInForce(timeInForce);

        // mpid is a 4-char ASCII firm code, not a numeric id — pack it into
        // a stable integer key the same way SymbolRegistry already packs an
        // 8-byte ticker, rather than standing up a separate firm registry.
        outCmd.firmId = readBE32(frame + offsetof(Wire, mpid));

        // display, capacity, intermarketSweep, minimumQuantity, crossType,
        // customerType are real OUCH fields with no engine feature to
        // consume them yet — intentionally not read. Every field is found by
        // offsetof, so there's no manual offset to "skip past" them either.

        outCmd.orderId = m_nextOrderId++;

        outCmd.type = CommandType::ENTER_ORDER;
        return totalFrameLen;
    }

    case 'X': { // CANCEL_ORDER
        if (payloadLen != sizeof(OUCHCancelOrder)) {
            return PARSE_FATAL_ERROR;
        }
        using Wire = OUCHCancelOrder;
        const char* frame = buf + LENGTH_FIELD_SIZE;

        std::memcpy(outCmd.orderToken, frame + offsetof(Wire, orderToken), 14);
        outCmd.shares = readBE32(frame + offsetof(Wire, shares)); // 0 = cancel all remaining

        // The book finds the order by token, and a token with no resting
        // order is a no-op there: a cancel racing a fill or an earlier cancel
        // is routine, not a protocol error.
        outCmd.orderId = INVALID_ORDER_ID;

        outCmd.price = 0;
        outCmd.stockLocate = 0;
        outCmd.buySellIndicator = '\0';
        outCmd.firmId = 0;
        outCmd.type = CommandType::CANCEL_ORDER;
        return totalFrameLen;
    }

    case 'U': { // REPLACE_ORDER
        if (payloadLen != sizeof(OUCHReplaceOrder)) {
            return PARSE_FATAL_ERROR;
        }
        using Wire = OUCHReplaceOrder;
        const char* frame = buf + LENGTH_FIELD_SIZE;

        // The book finds the existing order by token and rejects a replace
        // whose token has no resting order, same as CANCEL_ORDER.
        outCmd.orderId = INVALID_ORDER_ID;
        std::memcpy(outCmd.existingOrderToken, frame + offsetof(Wire, existingOrderToken), 14);
        std::memcpy(outCmd.orderToken, frame + offsetof(Wire, replacementOrderToken), 14); // the NEW token

        outCmd.shares = readBE32(frame + offsetof(Wire, shares));

        uint32_t wirePrice = readBE32(frame + offsetof(Wire, price));
        Price decodedPrice{};
        if (!decodePrice(wirePrice, decodedPrice)) {
            outCmd.type = CommandType::INVALID;
            outCmd.invalidReason = RejectReason::PRICE_OUT_OF_RANGE;
            return totalFrameLen;
        }
        outCmd.price = decodedPrice;

        // A replace can't resize an order to nothing (that's a cancel), and
        // is bound by the same upper limit as an enter.
        if (!is_valid_order_quantity(outCmd.shares)) {
            outCmd.type = CommandType::INVALID;
            outCmd.invalidReason = RejectReason::INVALID_QUANTITY;
            return totalFrameLen;
        }

        // timeInForce/display/intermarketSweep/minimumQuantity are present
        // in the real struct but not read: OrderBook::replace_order never
        // consults cmd.orderType (it keeps the existing order's own type),
        // so there is nothing to map them to here.

        // Eagerly minted, same as ENTER_ORDER, even though the replace might
        // still be rejected by OrderBook (e.g. the existing order wasn't
        // found): an id that never rests is simply never used again.
        outCmd.replacementOrderId = m_nextOrderId++;

        outCmd.stockLocate = 0;
        outCmd.buySellIndicator = '\0';
        outCmd.firmId = 0;
        outCmd.type = CommandType::REPLACE_ORDER;
        return totalFrameLen;
    }

    default:
        return PARSE_FATAL_ERROR;
    }
}
