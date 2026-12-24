#pragma once
#include <cstring>
#include "Alias.hpp"
#include "EventContractTypes.hpp"
#include "OrderTypes.hpp"
#include "LiveOrderIndex.hpp"

#define INVALID_PRICE UINT8_MAX
#define INVALID_IDX UINT32_MAX

// The token an order gets when nothing supplies one: a leading zero byte (a real OUCH token is printable
// ASCII, so it never starts with one) followed by the id. Orders built directly from an id, as the tests
// and the benchmarks do, can then be found and canceled by id the same way OUCH orders are by token.
inline void token_from_id(OrderId id, char out[14]) noexcept {
	std::memset(out, 0, 14);
	std::memcpy(out + 1, &id, sizeof id);
}

// One cache line: an order in the pool never straddles two.
class alignas(64) Order {
public:
	Order() : m_id(0) { std::memset(m_token, 0, sizeof m_token); }

	Order(OrderId id, FirmId firm_id, SIDE side, ORDER_TYPE type, Price price, Quantity quantity)
		: m_id(id),
		m_firm_id(firm_id),
		m_initial_quantity(quantity),
		m_remaining_quantity(quantity),
		m_type(type),
		m_side(side),
		m_price(price) {
		token_from_id(id, m_token);
		m_token_tag = LiveOrderIndex::tag_of(m_token);
	}

	// An order named by a client's token (OUCH), so the token is hashed once.
	Order(OrderId id, FirmId firm_id, SIDE side, ORDER_TYPE type, Price price, Quantity quantity, const char token[14])
		: m_id(id),
		m_firm_id(firm_id),
		m_initial_quantity(quantity),
		m_remaining_quantity(quantity),
		m_type(type),
		m_side(side),
		m_price(price) {
		// Hash the caller's token, not the copy: the copy is written as two overlapping 8-byte stores, and
		// a load straddling both cannot be forwarded from them, so hashing it would stall.
		m_token_tag = LiveOrderIndex::tag_of(token);
		std::memcpy(m_token, token, sizeof m_token);
	}

	[[nodiscard]] OrderId get_id() const noexcept { return m_id; }
	[[nodiscard]] FirmId get_firm_id() const noexcept { return m_firm_id; }
	[[nodiscard]] SIDE get_side() const noexcept { return m_side; }
	[[nodiscard]] ORDER_TYPE get_type() const noexcept { return m_type; }
	[[nodiscard]] Price get_price() const noexcept { return m_price; }
	[[nodiscard]] Quantity get_initial_quantity() const noexcept { return m_initial_quantity; }
	[[nodiscard]] Quantity get_remaining_quantity() const noexcept { return m_remaining_quantity; }

	// The 14-byte order token a cancel or replace names this order by (see token_from_id for the default),
	// and its LiveOrderIndex tag, computed once here so the book never hashes the token again.
	[[nodiscard]] const char* get_token() const noexcept { return m_token; }
	[[nodiscard]] std::uint32_t get_token_tag() const noexcept { return m_token_tag; }
	void set_token(const char token[14]) noexcept {
		m_token_tag = LiveOrderIndex::tag_of(token); // the caller's token, as in the constructor above
		std::memcpy(m_token, token, sizeof m_token);
	}
	[[nodiscard]] bool has_token(const char token[14]) const noexcept { return std::memcmp(m_token, token, sizeof m_token) == 0; }

	[[nodiscard]] Quantity fill(Order& order) noexcept {
		Quantity filledAmount = (((m_remaining_quantity) < (order.m_remaining_quantity)) ? (m_remaining_quantity) : (order.m_remaining_quantity));
		m_remaining_quantity -= filledAmount;
		order.m_remaining_quantity -= filledAmount;
		return filledAmount;
	}

	[[nodiscard]] bool is_filled() const noexcept { return m_remaining_quantity == 0; }
	void set_price(Price newPrice) noexcept { m_price = newPrice; }
	void cancel() noexcept { m_remaining_quantity = 0; }

	// Fields are ordered largest first so they pack into 64 bytes.
private:
	//Exchange given Id
	OrderId m_id{ 0 };
public:
	// 4-byte aligned
	PoolIdx m_pool_idx{ INVALID_IDX };
	PoolIdx m_prev_idx{ INVALID_IDX };
	PoolIdx m_next_idx{ INVALID_IDX };
	TraceId m_telemetry_idx{ 0 };
	SessionId m_session_id{ INVALID_SESSION_ID }; // owning connection, carried through to OrderEvent for egress routing
private:
	FirmId m_firm_id{ 0 };
	Quantity m_initial_quantity{ 0 };
	Quantity m_remaining_quantity{ 0 };
	std::uint32_t m_token_tag{ 0 };
	ORDER_TYPE m_type{ ORDER_TYPE::NONE };
	SIDE m_side{ SIDE::NO_SIDE };
	Price m_price{ 0u };
	char m_token[14];
};

static_assert(sizeof(Order) == 64, "Order must stay exactly one cache line");
