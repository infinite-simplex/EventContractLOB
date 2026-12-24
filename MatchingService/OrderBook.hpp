#pragma once
#include "OuchOrderCommand.hpp"
#include "SPSCQueue.hpp"
#include "Order.hpp"
#include "LiveOrderIndex.hpp"
#include "OrderEvent.hpp"
#include <array>
#include <vector>
#include <memory>
#include <chrono>
#include <stdexcept>
#include <utility>
#include <cstring>
#include "SPSCProducerPolicy.hpp"
#include "IGoodTillDayScheduler.hpp"
#include "MarketHours.hpp"
#include "Telemetry.hpp" // every OrderEvent's .timestamp needs get_synced_time_ns()
// WORST_ASK / WORST_BID live in ExchangeCommon/EventContractTypes.hpp (pulled in
// transitively via OuchOrderCommand.hpp above) — shared with NetworkService's
// ingress price validation, which must not link MatchingService.

static constexpr std::size_t MAX_LEVELS = 101u; // [0, 100] inclusive
static constexpr std::size_t BOOK_POOL_SIZE = 262'144u;

// A LiveOrderIndex::Ref names a resting order: its pool slot, with this bit set for the ask side.
inline constexpr LiveOrderIndex::Ref ASK_REF_BIT = LiveOrderIndex::Ref{ 1 } << 31;
static_assert(BOOK_POOL_SIZE < ASK_REF_BIT, "a pool slot must fit below the side bit");
static_assert(2 * BOOK_POOL_SIZE <= LiveOrderIndex::DEFAULT_MAX_BUCKETS / 2,
    "the index must hold every order both pools can rest without passing half full");

class PriceLevel {
public:
    OrderId m_head{ INVALID_IDX };
    OrderId m_tail{ INVALID_IDX };
    Quantity m_resting_quantity{ 0u };

    [[nodiscard]] Quantity get_resting_quantity() const noexcept { return m_resting_quantity; }
};

struct OrderBookBits {
    // 2 chunks of 64 bits = 128 bits total (perfectly fits 101 price levels)
    std::array<uint64_t, 2> m_chunks{ 0, 0 };

    void set(Price level) {
        m_chunks[level / 64] |= (1ULL << (level % 64));
    }

    void reset(Price level) {
        m_chunks[level / 64] &= ~(1ULL << (level % 64));
    }

    Price find_first_level() const {
        if (m_chunks[0] != 0) {
            // __builtin_ctzll finds the lowest set bit index (0 to 63)
            return static_cast<Price>(__builtin_ctzll(m_chunks[0]));
        }

        if (m_chunks[1] != 0) {
            auto index = __builtin_ctzll(m_chunks[1]);
            auto global_index = 64 + index;
            return static_cast<Price>((global_index < 101) ? global_index : INVALID_PRICE);
        }

        return INVALID_PRICE;
    }

    Price find_last_level() const {
        if (m_chunks[1] != 0) {
            // __builtin_clzll counts leading zeros from the MOST significant bit down;
            // 63 minus that gives the highest set bit index.
            auto index = 63 - __builtin_clzll(m_chunks[1]);
            auto global_index = 64 + index;

            if (global_index < 101) {
                return static_cast<Price>(global_index);
            }
        }

        if (m_chunks[0] != 0) {
            auto index = 63 - __builtin_clzll(m_chunks[0]);
            return static_cast<Price>(index);
        }

        return INVALID_PRICE;
    }
};

template <SIDE BookSideType, typename TelemetryPolicy>
class BookSide {
public:
    explicit BookSide(LiveOrderIndex& liveOrders, TelemetryPolicy& policy,
                       uint64_t& nextSequenceNumber, ExecutionId& nextMatchId) :
        m_order_pool(std::make_unique<Order[]>(BOOK_POOL_SIZE)),
        m_free_pool(std::make_unique<OrderId[]>(BOOK_POOL_SIZE)),
        m_policy(policy),
        m_live_orders(&liveOrders),
        m_next_sequence_number(nextSequenceNumber),
        m_next_match_id(nextMatchId)
    {
        for (size_t i = 0; i < BOOK_POOL_SIZE; ++i) {
            m_free_pool[i] = static_cast<OrderId>(i);
        }
    }

    [[nodiscard]] Quantity get_resting_quantity() const noexcept { return m_quantity; }

    // Folds every resting order into a running FNV-1a hash, in price then time priority.
    [[nodiscard]] std::uint64_t digest(std::uint64_t hash) const noexcept {
        auto mix = [&hash](std::uint64_t value) { hash = (hash ^ value) * 1099511628211ull; };
        for (std::size_t p = 0; p < MAX_LEVELS; ++p) {
            for (PoolIdx curr = m_price_levels[p].m_head; curr != INVALID_IDX; curr = m_order_pool[curr].m_next_idx) {
                const Order& order = m_order_pool[curr];
                mix(order.get_id());
                mix(p);
                mix(order.get_remaining_quantity());
                mix(order.get_firm_id());
            }
        }
        return hash;
    }

    [[nodiscard]] Quantity get_quantity_at_or_better(Price price) {
        Quantity cumulativeQuantity{ 0 };
        if constexpr (BookSideType == SIDE::ASK) {
            for (Price p{ price }; p > WORST_BID; --p) {
                cumulativeQuantity += m_price_levels[p].get_resting_quantity();
            }
        }
        else {
            for (Price p{ price }; p < WORST_ASK; ++p) {
                cumulativeQuantity += m_price_levels[p].get_resting_quantity();
            }
        }
        return cumulativeQuantity;
    }

    [[nodiscard]] Price get_best_price() const noexcept {

        if constexpr (BookSideType == SIDE::ASK) {
            return m_active_prices_mask.find_first_level();
        }
        else {
            return m_active_prices_mask.find_last_level();
        }
    }

    [[nodiscard]] Price get_worst_possible_price() const noexcept {
        if constexpr (BookSideType == SIDE::ASK) {
            return WORST_ASK;
        }
        else {
            return WORST_BID;
        }
    }

    
    void match_order(Order& order) {
        Price p = get_best_price();

        while (p <= 100 && order.get_remaining_quantity() > 0u && is_crossed(p, order.get_price())) {
            if (m_price_levels[p].get_resting_quantity() > 0) {
                walk_price_level(p, m_price_levels[p], order);
            }

            if (order.get_remaining_quantity() == 0u) break;

            // Advance to next candidate price without invoking bitwise instructions
            if constexpr (BookSideType == SIDE::ASK) {
                ++p;
            }
            else {
                if (p == 0) break;
                --p;
            }
        }
    }

    
    [[nodiscard]] bool has_free_slot() const noexcept { return m_free_top != 0; }

    // Orders resting on this side: every pool slot not on the free list.
    [[nodiscard]] std::size_t resting_count() const noexcept { return BOOK_POOL_SIZE - m_free_top; }

    // The index entry for this side's pool slot.
    [[nodiscard]] static LiveOrderIndex::Ref ref_of(PoolIdx slot) noexcept {
        if constexpr (BookSideType == SIDE::ASK) return slot | ASK_REF_BIT;
        else return slot;
    }

    [[nodiscard]] Order& order_at(PoolIdx slot) noexcept { return m_order_pool[slot]; }

    // The caller checks has_free_slot() first and rejects what cannot rest, and adds the order to the
    // index. Returns the pool slot the order now rests in.
    PoolIdx insert_order(Order& order, OrderEventType eventType = OrderEventType::ACCEPTED) {
        Price p = order.get_price();
        auto& priceLevel = m_price_levels[p];

        if (m_free_top == 0) {
            throw std::logic_error("insert_order without a free pool slot");
        }

        OrderId free_slot = m_free_pool[--m_free_top];
        m_order_pool[free_slot] = order;
        Order& pooled_order = m_order_pool[free_slot];
        pooled_order.m_pool_idx = free_slot;

        if (priceLevel.m_head == INVALID_IDX) {
            priceLevel.m_head = free_slot;
            priceLevel.m_tail = free_slot;
            pooled_order.m_prev_idx = INVALID_IDX;
            pooled_order.m_next_idx = INVALID_IDX;
            m_active_prices_mask.set(p);
        }
        else {
            pooled_order.m_prev_idx = priceLevel.m_tail;
            pooled_order.m_next_idx = INVALID_IDX;
            m_order_pool[priceLevel.m_tail].m_next_idx = free_slot;
            priceLevel.m_tail = free_slot;
        }

        priceLevel.m_resting_quantity += order.get_remaining_quantity();
        m_quantity += order.get_remaining_quantity();

        m_policy.on_order_event(OrderEvent{
            .type{eventType},
            .timestamp{get_synced_time_ns()},
            .sequence_number{m_next_sequence_number++},
            .order_id{order.get_id()},
            .firm_id{order.get_firm_id()},
            .session_id{order.m_session_id},
            .side{order.get_side()},
            .price{order.get_price()},
            .quantity{order.get_remaining_quantity()},
            .leaves_quantity{order.get_remaining_quantity()},
            .match_id{0},
            .reject_reason{RejectReason::NONE}
            });
        return static_cast<PoolIdx>(free_slot);
    }


    // Removes the resting order in pool slot idx. The caller found it through the index and erases it there.
    void cancel_order(PoolIdx idx) {
        Order* order_ptr = &m_order_pool[idx];

        Price p = order_ptr->get_price();
        auto& priceLevel = m_price_levels[p];

        if (order_ptr->m_prev_idx != INVALID_IDX) {
            m_order_pool[order_ptr->m_prev_idx].m_next_idx = order_ptr->m_next_idx;
        }
        else {
            priceLevel.m_head = order_ptr->m_next_idx;
        }

        if (order_ptr->m_next_idx != INVALID_IDX) {
            m_order_pool[order_ptr->m_next_idx].m_prev_idx = order_ptr->m_prev_idx;
        }
        else {
            priceLevel.m_tail = order_ptr->m_prev_idx;
        }

        priceLevel.m_resting_quantity -= order_ptr->get_remaining_quantity();
        m_quantity -= order_ptr->get_remaining_quantity();

        if (priceLevel.get_resting_quantity() == 0) {
            m_active_prices_mask.reset(p);
        }
        complete_trace(m_policy, order_ptr->m_telemetry_idx);
        m_free_pool[m_free_top++] = idx;
        m_policy.on_order_event(OrderEvent{
            .type{OrderEventType::CANCELED},
            .timestamp{get_synced_time_ns()},
            .sequence_number{m_next_sequence_number++},
            .order_id{order_ptr->get_id()},
            .firm_id{order_ptr->get_firm_id()},
            .session_id{order_ptr->m_session_id},
            .side{order_ptr->get_side()},
            .price{order_ptr->get_price()},
            .quantity{order_ptr->get_remaining_quantity()},
            .leaves_quantity{0}, // the whole resting order was removed
            .match_id{0},
            .reject_reason{RejectReason::NONE}
            });
    }

    [[nodiscard]] Quantity dry_run_available_quantity(const Order& order, Quantity needed) const noexcept {
        Quantity accumulated{ 0 };
        Price p = get_best_price();
        while (p <= 100 && accumulated < needed && is_crossed(p, order.get_price())) {
            OrderId curr = m_price_levels[p].m_head;
            while (curr != INVALID_IDX) {
                const Order& resting = m_order_pool[curr];
                if (resting.get_firm_id() == order.get_firm_id()) {
                    return accumulated; // mirrors walk_price_level's hard stop
                }
                accumulated += resting.get_remaining_quantity();
                if (accumulated >= needed) return accumulated; // early exit
                curr = resting.m_next_idx;
            }
            if constexpr (BookSideType == SIDE::ASK) {
                ++p;
            }
            else {
                if (p == 0) break;
                --p;
            }
        }
        return accumulated;
    }

private:
    [[nodiscard]] static constexpr bool is_crossed(Price bookPrice, Price incomingPrice) noexcept {
        if constexpr (BookSideType == SIDE::ASK) {
            return incomingPrice >= bookPrice;
        }
        else {
            return incomingPrice <= bookPrice;
        }
    }

    
    Quantity walk_price_level(Price p, PriceLevel& priceLevel, Order& order) {
        Quantity takenFromBook{ 0u };
        OrderId curr = priceLevel.m_head;
        OrderTrace& trace = g_telemetry_arena[trace_index(order.m_telemetry_idx)];
        ++trace.ext_counters[static_cast<size_t>(LobExtSlot::PriceLevelsTouched)];
        while (curr != INVALID_IDX && order.get_remaining_quantity() > 0u) {
            auto& topOrder = m_order_pool[curr];
            ++trace.ext_counters[static_cast<size_t>(LobExtSlot::RestingOrdersTouched)];
            if (topOrder.get_firm_id() == order.get_firm_id()) {
                // STP: reject the aggressive (incoming) order, not the resting one
                m_policy.on_order_event(OrderEvent{
                    .type{OrderEventType::REJECTED},
                    .timestamp{get_synced_time_ns()},
                    .sequence_number{m_next_sequence_number++},
                    .order_id{order.get_id()},
                    .firm_id{order.get_firm_id()},
                    .session_id{order.m_session_id},
                    .side{order.get_side()},
                    .price{order.get_price()},
                    .quantity{order.get_remaining_quantity()},
                    .leaves_quantity{0},
                    .match_id{0},
                    .reject_reason{RejectReason::SELF_TRADING_PREVENTION}
                    });
                order.cancel();
                return takenFromBook;
            }
            auto matchedQuantity = topOrder.fill(order);

            if (matchedQuantity > 0u) {
                takenFromBook += matchedQuantity;
                m_quantity -= matchedQuantity;
                priceLevel.m_resting_quantity -= matchedQuantity;
                // Two trade execution events, one per participant, sharing one match_id
                ExecutionId matchId = m_next_match_id++;
                m_policy.on_order_event(create_trade_execution_event(topOrder, matchedQuantity, p, matchId));
                m_policy.on_order_event(create_trade_execution_event(order, matchedQuantity, p, matchId));
            }

            if (topOrder.get_remaining_quantity() == 0u) {

                priceLevel.m_head = topOrder.m_next_idx;
                if (priceLevel.m_head != INVALID_IDX) {
                    m_order_pool[priceLevel.m_head].m_prev_idx = INVALID_IDX;
                }
                else {
                    priceLevel.m_tail = INVALID_IDX;
                }
                complete_trace(m_policy, topOrder.m_telemetry_idx);
                m_live_orders->erase(topOrder.get_token_tag(), ref_of(static_cast<PoolIdx>(curr)));
                m_free_pool[m_free_top++] = curr;

                curr = priceLevel.m_head;
            }
        }

        if (priceLevel.get_resting_quantity() == 0u) {
            m_active_prices_mask.reset(p);
        }
        return takenFromBook;
    }

    inline OrderEvent create_trade_execution_event(Order& topOrder, Quantity matchedQuantity, Price p, ExecutionId matchId) {
        return OrderEvent{
            .type {OrderEventType::EXECUTED},
            .timestamp {get_synced_time_ns()},
            .sequence_number{m_next_sequence_number++},
            .order_id{topOrder.get_id()},
            .firm_id{topOrder.get_firm_id()},
            .session_id{topOrder.m_session_id},
            .side{topOrder.get_side()},
            .price{p},
            .quantity{matchedQuantity},
            .leaves_quantity{topOrder.get_remaining_quantity()},
            .match_id{matchId},
            .reject_reason{RejectReason::NONE}
        };
    }

    Quantity m_quantity{ 0u };
    std::array<PriceLevel, MAX_LEVELS> m_price_levels{};
    OrderBookBits m_active_prices_mask;

    // Heap-allocated via unique_ptr — BOOK_POOL_SIZE (262,144) Order/OrderId
    // entries would be too large a stack frame here.
    std::unique_ptr<Order[]> m_order_pool;
    std::unique_ptr<OrderId[]> m_free_pool;
    OrderId m_free_top{ BOOK_POOL_SIZE };
    TelemetryPolicy& m_policy; // Reference to parent policy
    LiveOrderIndex* m_live_orders{ nullptr }; // shared with the sibling BookSide; see LiveOrderIndex.hpp
    uint64_t& m_next_sequence_number;   // Shared with the sibling BookSide and OrderBook
    ExecutionId& m_next_match_id;       // Shared with the sibling BookSide
};

template <typename TelemetryPolicy>
class OrderBook {
    using AskBook = BookSide<SIDE::ASK, TelemetryPolicy>;
    using BidBook = BookSide<SIDE::BID, TelemetryPolicy>;
public:
    OrderBook(TelemetryPolicy& policy, IGoodTillDayScheduler* gtdScheduler = nullptr)
        : m_telemetry_policy(policy)
        , m_gtd_scheduler(gtdScheduler)
        , m_bid_book(m_live_orders, policy, m_next_sequence_number, m_next_match_id)
        , m_ask_book(m_live_orders, policy, m_next_sequence_number, m_next_match_id)
    {
    }

    // Lets the scheduler be wired in after construction — needed when the
    // real scheduler (GtdCancelService) itself depends on objects (a
    // LeaderHeartbeatClient) that can only be built after this OrderBook,
    // creating a construction-order cycle if the constructor were the only
    // injection point. Must be called before any command reaches this book.
    void set_gtd_scheduler(IGoodTillDayScheduler* scheduler) { m_gtd_scheduler = scheduler; }

    // Called by Core's MatchingService while its input queue is empty: does a little of a live-order
    // index resize, if one is under way, so commands rarely have to. A command that arrives meanwhile waits
    // for at most these units (a few cache misses); outside a resize this is one branch.
    static constexpr std::size_t IDLE_INDEX_UNITS = 4;
    void on_idle() noexcept { m_live_orders.step(IDLE_INDEX_UNITS); }

    // The live-order index, for stats and tests.
    [[nodiscard]] const LiveOrderIndex& live_orders() const noexcept { return m_live_orders; }


    void submit_order(OuchOrderCommand& cmd) {
        // A well-formed wire frame with semantically invalid content (unknown
        // symbol, unrecognized order-type byte) — OuchProtocolHandler already
        // decided this can't become a real order; just reject it through the
        // normal pipeline, same shape as any other REJECTED command, and
        // never touch the book. See OuchProtocolHandler.cpp's error-policy note.
        if (cmd.type == CommandType::INVALID) {
            m_telemetry_policy.on_order_event(OrderEvent{
                .type{OrderEventType::REJECTED},
                .timestamp{get_synced_time_ns()},
                .sequence_number{m_next_sequence_number++},
                .order_id{cmd.orderId},
                .firm_id{0},
                .session_id{cmd.sessionId},
                .side{cmd.buySellIndicator == 'B' ? SIDE::BID : SIDE::ASK},
                .price{cmd.price},
                .quantity{cmd.shares},
                .leaves_quantity{0},
                .match_id{0},
                .reject_reason{cmd.invalidReason}
                });
            complete_trace(m_telemetry_policy, cmd.trace_id);
            return;
        }

        // REPLACE_ORDER needs fundamentally different handling than "build
        // an Order and dispatch on its type" — it must look up the existing
        // order to inherit side/firm/type, so it gets its own path entirely.
        if (cmd.type == CommandType::REPLACE_ORDER) {
            replace_order(cmd);
            return;
        }

        // CANCEL_ORDER carries no meaningful price (OuchProtocolHandler zeroes
        // it); only ENTER prices need to be within the book's range (REPLACE's
        // own price check happens inside replace_order), since m_price_levels
        // is indexed directly by Price with no further bounds check.
        if (cmd.type != CommandType::CANCEL_ORDER && cmd.price > WORST_ASK) {
            m_telemetry_policy.on_order_event(OrderEvent{
                .type{OrderEventType::REJECTED},
                .timestamp{get_synced_time_ns()},
                .sequence_number{m_next_sequence_number++},
                .order_id{cmd.orderId},
                .firm_id{0},
                .session_id{cmd.sessionId},
                .side{cmd.buySellIndicator == 'B' ? SIDE::BID : SIDE::ASK},
                .price{cmd.price},
                .quantity{cmd.shares},
                .leaves_quantity{0},
                .match_id{0},
                .reject_reason{RejectReason::PRICE_OUT_OF_RANGE}
                });
            // No Order was ever constructed for this reject, so nothing else
            // will ever complete this trace_id — do it here directly.
            complete_trace(m_telemetry_policy, cmd.trace_id);
            return;
        }

        // CANCEL_ORDER's shares is "cancel all remaining" when 0, so it's the
        // one command type where a zero quantity is meaningful.
        if (cmd.type != CommandType::CANCEL_ORDER && !is_valid_order_quantity(cmd.shares)) {
            reject_order(RejectReason::INVALID_QUANTITY, cmd.orderId, 0, cmd.sessionId,
                cmd.buySellIndicator == 'B' ? SIDE::BID : SIDE::ASK, cmd.price, cmd.shares);
            complete_trace(m_telemetry_policy, cmd.trace_id);
            return;
        }

        Order local_order = create_order_from_command(cmd);
        // If this order rests, its index slot is written after matching: start loading it now.
        if (cmd.type == CommandType::ENTER_ORDER) m_live_orders.prefetch(local_order.get_token_tag());
        m_rested = false;
        match_order(local_order);

        // If the order didn't end up resting — filled completely, rejected
        // by self-trade prevention, or an IOC/MARKET/FOK order that never
        // rests by design — its fate is fully decided now and nothing else
        // will ever complete its trace (unlike a resting order, whose trace
        // correctly stays open until a later cancel_order/eviction call).
        // CANCEL_ORDER is excluded: it already fully self-completes via
        // cancel_order's eviction of the target plus the cancel command's
        // own synthetic completion just below match_order() internally.
        if (cmd.type != CommandType::CANCEL_ORDER && !m_rested) {
            complete_trace(m_telemetry_policy, cmd.trace_id);
        }

        if (m_gtd_scheduler && cmd.type == CommandType::ENTER_ORDER && cmd.orderType == ORDER_TYPE::GOOD_TILL_DAY && m_rested) {
            m_gtd_scheduler->schedule_cancel(cmd.orderToken, today_4pm_est_utc());
        }
    }


    void submit_order(Order& order) {
        if (order.get_type() != ORDER_TYPE::CANCEL && !is_valid_order_quantity(order.get_initial_quantity())) {
            reject_order(RejectReason::INVALID_QUANTITY, order.get_id(), order.get_firm_id(), order.m_session_id,
                order.get_side(), order.get_price(), order.get_initial_quantity());
            complete_trace(m_telemetry_policy, order.m_telemetry_idx);
            return;
        }

        m_rested = false;
        match_order(order);

        // Same reasoning as the OuchOrderCommand overload above — keep the
        // two submit_order entry points consistent rather than letting this
        // one silently diverge.
        if (order.get_type() != ORDER_TYPE::CANCEL && !m_rested) {
            complete_trace(m_telemetry_policy, order.m_telemetry_idx);
        }
    }

    // A hash of everything that makes two replicas' books the same: every resting order in priority
    // order on both sides, and the counters that number the events and trades they have emitted.
    // Not safe to call while another thread is submitting orders.
    [[nodiscard]] std::uint64_t state_digest() const noexcept {
        std::uint64_t hash = 14695981039346656037ull;
        hash = m_bid_book.digest(hash);
        hash = (hash ^ 0xFFull) * 1099511628211ull;
        hash = m_ask_book.digest(hash);
        hash = (hash ^ m_next_sequence_number) * 1099511628211ull;
        return (hash ^ m_next_match_id) * 1099511628211ull;
    }

    Price get_best_bid() const { return m_bid_book.get_best_price(); }
    Price get_best_ask() const { return m_ask_book.get_best_price(); }
    std::size_t get_resting_bids() const { return m_bid_book.resting_count(); }
    std::size_t get_resting_asks() const { return m_ask_book.resting_count(); }
    Price get_bid_ask_spread() const {
        Price ask = get_best_ask();
        Price bid = get_best_bid();
        if (ask == INVALID_PRICE || bid == INVALID_PRICE || ask < bid) {
            return INVALID_PRICE;
        }
        return ask - bid;
    }
    Quantity get_bid_quantity() const { return m_bid_book.get_resting_quantity(); }
    Quantity get_ask_quantity() const { return m_ask_book.get_resting_quantity(); }

private:
    TelemetryPolicy& m_telemetry_policy;
    IGoodTillDayScheduler* m_gtd_scheduler{ nullptr };
    // Every resting order by token. Declared before the book sides, which keep a pointer to it.
    LiveOrderIndex m_live_orders;
    // Set when the order being processed comes to rest; read right after to decide whether its trace is done.
    bool m_rested{ false };
    uint64_t m_next_sequence_number{ 1 };  // Shared across both book sides — one global event stream
    ExecutionId m_next_match_id{ 1 };      // Shared across both book sides — one id per trade, both legs
    BidBook m_bid_book;
    AskBook m_ask_book;
    Clock m_matching_clock;

    // Rejects an order that never entered the book, echoing the offending
    // quantity. The caller completes the trace: no Order ever rested, so
    // nothing later will.
    void reject_order(RejectReason reason, OrderId orderId, FirmId firmId, SessionId sessionId, SIDE side,
        Price price, Quantity quantity) {
        m_telemetry_policy.on_order_event(OrderEvent{
            .type{OrderEventType::REJECTED},
            .timestamp{get_synced_time_ns()},
            .sequence_number{m_next_sequence_number++},
            .order_id{orderId},
            .firm_id{firmId},
            .session_id{sessionId},
            .side{side},
            .price{price},
            .quantity{quantity},
            .leaves_quantity{0},
            .match_id{0},
            .reject_reason{reason}
            });
    }

    [[nodiscard]] Order create_order_from_command(const OuchOrderCommand& cmd) noexcept {
        // Wire message kind (Enter/Cancel/Replace) decides CANCEL; only an
        // ENTER_ORDER's own orderType field decides the matching behavior.
        ORDER_TYPE type = (cmd.type == CommandType::CANCEL_ORDER) ? ORDER_TYPE::CANCEL : cmd.orderType;
        Order order(cmd.orderId,
            cmd.firmId,
            cmd.buySellIndicator == 'B' ? SIDE::BID : SIDE::ASK,
            type,
            cmd.price,
            cmd.shares,
            cmd.orderToken); // ENTER: the new order's token; CANCEL: the token to cancel
        order.m_telemetry_idx = cmd.trace_id;
        order.m_session_id = cmd.sessionId;
        return order;
    }

    // A replace can change price/quantity but not the economic identity of
    // an order — side/firm/type are inherited from whatever's being
    // replaced, same as real OUCH. cmd.existingOrderToken names the EXISTING
    // order (see OuchOrderCommand's comment); cmd.replacementOrderId/cmd.orderToken
    // are the new order that results if this succeeds.
    void replace_order(OuchOrderCommand& cmd) {
        const std::uint32_t existingTag = LiveOrderIndex::tag_of(cmd.existingOrderToken);
        const std::size_t existingAt = find_live(existingTag, cmd.existingOrderToken);

        if (existingAt == LiveOrderIndex::NOT_FOUND) {
            m_telemetry_policy.on_order_event(OrderEvent{
                .type{OrderEventType::REJECTED},
                .timestamp{get_synced_time_ns()},
                .sequence_number{m_next_sequence_number++},
                .order_id{cmd.orderId},
                .firm_id{0},
                .session_id{cmd.sessionId},
                .side{SIDE::NO_SIDE},
                .price{cmd.price},
                .quantity{cmd.shares},
                .leaves_quantity{0},
                .match_id{0},
                .reject_reason{RejectReason::UNKNOWN_ORDER}
                });
            complete_trace(m_telemetry_policy, cmd.trace_id);
            return;
        }

        const LiveOrderIndex::Ref existingRef = m_live_orders.ref_at(existingAt);
        Order* existing = &order_at(existingRef);

        // Same bound ENTER_ORDER's own price check uses — m_price_levels is
        // indexed directly by Price with no further bounds check.
        if (cmd.price > WORST_ASK) {
            m_telemetry_policy.on_order_event(OrderEvent{
                .type{OrderEventType::REJECTED},
                .timestamp{get_synced_time_ns()},
                .sequence_number{m_next_sequence_number++},
                .order_id{existing->get_id()},
                .firm_id{existing->get_firm_id()},
                .session_id{cmd.sessionId},
                .side{existing->get_side()},
                .price{cmd.price},
                .quantity{cmd.shares},
                .leaves_quantity{0},
                .match_id{0},
                .reject_reason{RejectReason::PRICE_OUT_OF_RANGE}
                });
            complete_trace(m_telemetry_policy, cmd.trace_id);
            return;
        }

        // A replace can't shrink an order to nothing (that's a cancel) or
        // exceed the enter limit; the existing order is left untouched, same
        // as the price reject above.
        if (!is_valid_order_quantity(cmd.shares)) {
            reject_order(RejectReason::INVALID_QUANTITY, existing->get_id(), existing->get_firm_id(), cmd.sessionId,
                existing->get_side(), cmd.price, cmd.shares);
            complete_trace(m_telemetry_policy, cmd.trace_id);
            return;
        }


        // Capture before cancel() — it frees the pool slot existing points
        // to, so the pointer would dangle afterward.
        SIDE side = existing->get_side();
        FirmId firm = existing->get_firm_id();
        ORDER_TYPE type = existing->get_type();

        m_live_orders.erase_at(existingAt);
        cancel_ref(existingRef); // evicts + completes the existing order's own trace via cancel_order

        Order replacement(cmd.replacementOrderId, firm, side, type, cmd.price, cmd.shares, cmd.orderToken);
        replacement.m_telemetry_idx = cmd.trace_id;
        replacement.m_session_id = cmd.sessionId;
        m_live_orders.prefetch(replacement.get_token_tag());

        m_rested = false;
        limit(replacement, OrderEventType::REPLACED);

        // Only LIMIT/GTC/GTD/MODIFY orders can ever be found via
        // m_live_orders in the first place (IOC/MARKET/FOK never rest),
        // so limit() — not the full match_order() type dispatch — is always
        // the right path for whatever type was inherited above.
        if (!m_rested) {
            complete_trace(m_telemetry_policy, cmd.trace_id);
        }

        // Same as ENTER_ORDER's own GTD scheduling below in submit_order — a
        // replacement that's still GOOD_TILL_DAY and ended up resting needs
        // its own fresh 4pm auto-cancel; the original order's now-stale
        // schedule (under the old token) no-ops when it fires, since the old
        // token left the index with the old order, but it doesn't cover the
        // replacement at all.
        if (m_gtd_scheduler && type == ORDER_TYPE::GOOD_TILL_DAY && m_rested) {
            m_gtd_scheduler->schedule_cancel(cmd.orderToken, today_4pm_est_utc());
        }
    }

    void match_order(Order& order) {
        if (order.get_type() == ORDER_TYPE::CANCEL) {
            cancel(order.get_token_tag(), order.get_token());
            // The cancel command's own trace (ingress -> engine_pop -> match_done
            // for this cancel operation itself), distinct from the target order's
            // trace (already closed out inside cancel_order, if it was found).
            // Emitted unconditionally, whether or not a target was found, so
            // cancel latency is always observable.
            complete_trace(m_telemetry_policy, order.m_telemetry_idx);
        }
        else if (order.get_type() == ORDER_TYPE::LIMIT) {
            limit(order);
        }
        else if (order.get_type() == ORDER_TYPE::FILL_OR_KILL) {
            fill_or_kill(order);
        }
        else if (order.get_type() == ORDER_TYPE::IMMEDIATE_OR_CANCEL) {
            immediate_or_cancel(order);
        }
        else if (order.get_type() == ORDER_TYPE::GOOD_TILL_CANCEL || order.get_type() == ORDER_TYPE::GOOD_TILL_DAY) {
            // GTD's scheduled auto-cancel is registered by submit_order() after
            // this returns; both rest exactly like a plain LIMIT order here.
            limit(order);
        }
        else if (order.get_type() == ORDER_TYPE::MODIFY) {
            cancel(order.get_token_tag(), order.get_token());
            limit(order);
        }
        else if (order.get_type() == ORDER_TYPE::MARKET) {
            market(order);
        }
        else {

            throw std::logic_error("Hit Unimplemented Code: Unknown order");
        }
    }
        
    void fill_or_kill(Order& order) {
        // dry_run_available_quantity stops at the first resting order from the
        // same firm (mirroring walk_price_level's STP hard stop), so a FOK that
        // would have to trade through its own firm's order is killed up front
        // rather than partially filled.
        if (order.get_side() == SIDE::BID && m_ask_book.dry_run_available_quantity(order, order.get_initial_quantity()) < order.get_initial_quantity()) {
            m_telemetry_policy.on_order_event(OrderEvent{
                .type{OrderEventType::REJECTED},
                .timestamp{get_synced_time_ns()},
                .sequence_number{m_next_sequence_number++},
                .order_id{order.get_id()},
                .firm_id{order.get_firm_id()},
                .session_id{order.m_session_id},
                .side{order.get_side()},
                .price{order.get_price()},
                .quantity{order.get_remaining_quantity()},
                .leaves_quantity{0},
                .match_id{0},
                .reject_reason{RejectReason::INSUFFICIENT_LIQUIDITY}
                });
            return;
        }
        else if (order.get_side() == SIDE::ASK && m_bid_book.dry_run_available_quantity(order, order.get_initial_quantity()) < order.get_initial_quantity()) {
            m_telemetry_policy.on_order_event(OrderEvent{
                .type{OrderEventType::REJECTED},
                .timestamp{get_synced_time_ns()},
                .sequence_number{m_next_sequence_number++},
                .order_id{order.get_id()},
                .firm_id{order.get_firm_id()},
                .session_id{order.m_session_id},
                .side{order.get_side()},
                .price{order.get_price()},
                .quantity{order.get_remaining_quantity()},
                .leaves_quantity{0},
                .match_id{0},
                .reject_reason{RejectReason::INSUFFICIENT_LIQUIDITY}
                });
            return;
        }

        if (order.get_side() == SIDE::BID) {
            m_ask_book.match_order(order);
        }
        else if (order.get_side() == SIDE::ASK) {
            m_bid_book.match_order(order);
        }
        else {
            throw std::logic_error("Hit Unimplemented Code, unknown side in FOK");
        }
    }
        
    // eventType is what gets emitted if the order ends up resting — ACCEPTED
    // for a normal new order, REPLACED for a replacement (see replace_order)
    // so it doesn't also get a redundant ACCEPTED from insert_order.
    void limit(Order& order, OrderEventType eventType = OrderEventType::ACCEPTED) {
        if (order.get_side() == SIDE::BID && m_ask_book.get_best_price() == INVALID_PRICE) {
            rest_or_reject(order, eventType);
            return;
        }

        if (order.get_side() == SIDE::ASK && m_bid_book.get_best_price() == INVALID_PRICE) {
            rest_or_reject(order, eventType);
            return;
        }

        if (order.get_side() == SIDE::BID) {
            m_ask_book.match_order(order);
        }
        else if (order.get_side() == SIDE::ASK) {
            m_bid_book.match_order(order);
        }
        else {
            throw std::logic_error("Hit Unimplemented Code: Unknown side in limit");
        }

        if (!order.is_filled()) {
            rest_or_reject(order, eventType);
        }
    }

    // Rests what is left of an order, or rejects that remainder when its side of the book has no free pool
    // slot. Fills already made stand. A replace never gets here with a full side: its own cancel freed a slot.
    void rest_or_reject(Order& order, OrderEventType eventType) {
        const bool bid = order.get_side() == SIDE::BID;
        if (bid ? m_bid_book.has_free_slot() : m_ask_book.has_free_slot()) {
            const LiveOrderIndex::Ref ref = bid ? BidBook::ref_of(m_bid_book.insert_order(order, eventType))
                                                : AskBook::ref_of(m_ask_book.insert_order(order, eventType));
            m_live_orders.insert_or_repoint(order.get_token_tag(), ref,
                [&](LiveOrderIndex::Ref other) { return order_at(other).has_token(order.get_token()); });
            m_rested = true;
            return;
        }
        reject_order(RejectReason::BOOK_FULL, order.get_id(), order.get_firm_id(), order.m_session_id,
            order.get_side(), order.get_price(), order.get_remaining_quantity());
    }
        
    // Where the index holds the resting order with this token (and tag), or NOT_FOUND.
    [[nodiscard]] std::size_t find_live(std::uint32_t tag, const char token[14]) noexcept {
        return m_live_orders.find(tag, [&](LiveOrderIndex::Ref ref) { return order_at(ref).has_token(token); });
    }

    [[nodiscard]] Order& order_at(LiveOrderIndex::Ref ref) noexcept {
        return (ref & ASK_REF_BIT) ? m_ask_book.order_at(ref & ~ASK_REF_BIT) : m_bid_book.order_at(ref);
    }

    void cancel_ref(LiveOrderIndex::Ref ref) {
        if (ref & ASK_REF_BIT) {
            m_ask_book.cancel_order(ref & ~ASK_REF_BIT);
        }
        else {
            m_bid_book.cancel_order(ref);
        }
    }

    // Cancels the resting order with this token (whose tag is given). A token with no resting order is a
    // no-op: a cancel racing a fill or an earlier cancel is routine.
    void cancel(std::uint32_t tag, const char token[14]) {
        const std::size_t at = find_live(tag, token);
        if (at == LiveOrderIndex::NOT_FOUND) return;
        const LiveOrderIndex::Ref ref = m_live_orders.ref_at(at);
        m_live_orders.erase_at(at);
        cancel_ref(ref);
    }
        
    void emit_canceled_remainder(Order& order) {
        if (order.get_remaining_quantity() == 0u) return;
        m_telemetry_policy.on_order_event(OrderEvent{
            .type{OrderEventType::CANCELED},
            .timestamp{get_synced_time_ns()},
            .sequence_number{m_next_sequence_number++},
            .order_id{order.get_id()},
            .firm_id{order.get_firm_id()},
            .session_id{order.m_session_id},
            .side{order.get_side()},
            .price{order.get_price()},
            .quantity{order.get_remaining_quantity()},
            .leaves_quantity{0},
            .match_id{0},
            .reject_reason{RejectReason::NONE}
            });
    }

    void immediate_or_cancel(Order& order) {
        if (order.get_side() == SIDE::BID) {
            m_ask_book.match_order(order);
        }
        else if (order.get_side() == SIDE::ASK) {
            m_bid_book.match_order(order);
        }
        else {
            throw std::logic_error("Hit Unimplemented Code, unknown sdie in IOC");
        }
        emit_canceled_remainder(order);
    }
        
    void market(Order& order) {
        if (order.get_side() == SIDE::BID) {
            order.set_price(m_ask_book.get_worst_possible_price());
            m_ask_book.match_order(order);
        }
        else if (order.get_side() == SIDE::ASK) {
            order.set_price(m_bid_book.get_worst_possible_price());
            m_bid_book.match_order(order);
        }
        else {
            throw std::logic_error("Hit Unimplemented market Code: Side::NONE");
        }
        emit_canceled_remainder(order);
    }
};