#pragma once
#include <cstdint>

// Shared domain vocabulary between NetworkService (wire commands) and
// MatchingService (the book) — lives here, not in MatchingService/Order.hpp,
// so ExchangeCommon (which NetworkService and MatchingService both depend on)
// never has to depend back on MatchingService.

// One byte each: they sit on every resting Order, which must fit one cache line.
enum class ORDER_TYPE : std::uint8_t {
	LIMIT,
	CANCEL,
	IMMEDIATE_OR_CANCEL,
	MODIFY,
	FILL_OR_KILL,
	GOOD_TILL_CANCEL,
	GOOD_TILL_DAY,
	MARKET,
	NONE
};

enum class SIDE : std::uint8_t {
	BID,
	ASK,
	NO_SIDE
};

// Slot indices into Core's opaque OrderTrace::ext_counters for this product.
enum class LobExtSlot {
	PriceLevelsTouched = 0,
	RestingOrdersTouched = 1
};
