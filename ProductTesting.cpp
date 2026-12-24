#include <gtest/gtest.h>
#include "MatchingService.hpp"
#include "OrderBook.hpp"
#include "SPSCProducerPolicy.hpp"
#include "NetworkGateway.hpp"
#include "MulticastIngressReceiver.hpp"
#include "RetransmitServer.hpp"
#include "OuchProtocolHandler.hpp"
#include "OrderEventFrame.hpp"
#include "OUCH.hpp"
#include "SymbolRegistry.hpp"
#include "GtdCancelService.hpp"
#include "NetworkConfig.hpp"
#include "OuchOrderCommand.hpp"
#include "IGoodTillDayScheduler.hpp"
#include <algorithm>
#include <array>
#include <cstdio>
#include <random>
#include <string>
#include <unordered_map>
#include <vector>
#include <limits>
#include <cstring>
#include <chrono>
#include <thread>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <unistd.h>

// Type-safe constants instead of macro defines
constexpr uint64_t FIRM_A = 100;
constexpr uint64_t FIRM_B = 99;
constexpr uint64_t FIRM_C = 77;

class MatchingEngineTest : public ::testing::Test {
protected:
    std::vector<OrderEvent> events;
    std::vector<OrderTrace> traces;
    TestingPolicy<OrderEvent> policy{ events, traces };
    OrderBook<TestingPolicy<OrderEvent>> LOB{ policy };

    void SetUp() override {
        events.clear();
        traces.clear();
    }
};

// =====================================================================
// LIMIT orders — empty / partial / full book behavior
// =====================================================================

TEST_F(MatchingEngineTest, EmptyBookRestingEmitsSingleAcceptedEvent) {
    Order bid(1, FIRM_A, SIDE::BID, ORDER_TYPE::LIMIT, 50, 100);
    LOB.submit_order(bid);

    ASSERT_EQ(size_t(1), events.size());
    EXPECT_EQ(OrderEventType::ACCEPTED, events[0].type);
    EXPECT_EQ(bid.get_id(), events[0].order_id);
    EXPECT_EQ(FIRM_A, events[0].firm_id);
    EXPECT_EQ(SIDE::BID, events[0].side);
    EXPECT_EQ(Price(50), events[0].price);
    EXPECT_EQ(Quantity(100), events[0].quantity);
    EXPECT_EQ(Quantity(100), events[0].leaves_quantity);

    EXPECT_EQ(Price(50), LOB.get_best_bid());
    EXPECT_EQ(Quantity(100), LOB.get_bid_quantity());
    EXPECT_EQ(Quantity(0), LOB.get_ask_quantity());
}

TEST_F(MatchingEngineTest, FIFOTimePriorityOnBidSideAtSamePriceProducesTwoFillPairs) {
    Order bid1(1, FIRM_A, SIDE::BID, ORDER_TYPE::LIMIT, 50, 100);
    Order bid2(2, FIRM_B, SIDE::BID, ORDER_TYPE::LIMIT, 50, 200);
    LOB.submit_order(bid1);
    LOB.submit_order(bid2);

    Order ask(3, FIRM_C, SIDE::ASK, ORDER_TYPE::LIMIT, 50, 250);
    LOB.submit_order(ask);

    // Two resting orders touched (bid1 then bid2) -> 2 fill pairs -> 4 EXECUTED events
    // Filter out initial ACCEPTED events if present in the event trace
    std::vector<OrderEvent> fills;
    for (const auto& ev : events) {
        if (ev.type == OrderEventType::EXECUTED) {
            fills.push_back(ev);
        }
    }

    ASSERT_EQ(size_t(4), fills.size());

    // Fill 1: ask vs bid1 (fully consumes bid1)
    EXPECT_EQ(bid1.get_id(), fills[0].order_id);
    EXPECT_EQ(FIRM_A, fills[0].firm_id);
    EXPECT_EQ(Quantity(100), fills[0].quantity);
    EXPECT_EQ(Quantity(0), fills[0].leaves_quantity);

    EXPECT_EQ(ask.get_id(), fills[1].order_id);
    EXPECT_EQ(FIRM_C, fills[1].firm_id);
    EXPECT_EQ(Quantity(100), fills[1].quantity);
    EXPECT_EQ(Quantity(150), fills[1].leaves_quantity);

    // Fill 2: ask vs bid2 (leaves bid2 with 50 resting)
    EXPECT_EQ(bid2.get_id(), fills[2].order_id);
    EXPECT_EQ(Quantity(150), fills[2].quantity);
    EXPECT_EQ(Quantity(50), fills[2].leaves_quantity);

    EXPECT_EQ(ask.get_id(), fills[3].order_id);
    EXPECT_EQ(Quantity(150), fills[3].quantity);
    EXPECT_EQ(Quantity(0), fills[3].leaves_quantity);

    EXPECT_EQ(Quantity(50), LOB.get_bid_quantity());
    EXPECT_EQ(Price(50), LOB.get_best_bid());
}

TEST_F(MatchingEngineTest, SweepAcrossThreeLevelsWithFinalPartialFillProducesThreeFillPairs) {
    Order ask1(1, FIRM_A, SIDE::ASK, ORDER_TYPE::LIMIT, 50, 100);
    Order ask2(2, FIRM_A, SIDE::ASK, ORDER_TYPE::LIMIT, 51, 100);
    Order ask3(3, FIRM_A, SIDE::ASK, ORDER_TYPE::LIMIT, 52, 100);
    LOB.submit_order(ask1);
    LOB.submit_order(ask2);
    LOB.submit_order(ask3);

    Order bid(4, FIRM_B, SIDE::BID, ORDER_TYPE::LIMIT, 52, 250);
    LOB.submit_order(bid);

    std::vector<OrderEvent> fills;
    for (const auto& ev : events) {
        if (ev.type == OrderEventType::EXECUTED) {
            fills.push_back(ev);
        }
    }

    ASSERT_EQ(size_t(6), fills.size()); // 3 resting orders touched -> 3 pairs

    EXPECT_EQ(ask1.get_id(), fills[0].order_id);
    EXPECT_EQ(Price(50), fills[0].price);
    EXPECT_EQ(Quantity(100), fills[0].quantity);

    EXPECT_EQ(ask2.get_id(), fills[2].order_id);
    EXPECT_EQ(Price(51), fills[2].price);
    EXPECT_EQ(Quantity(100), fills[2].quantity);

    EXPECT_EQ(ask3.get_id(), fills[4].order_id);
    EXPECT_EQ(Price(52), fills[4].price);
    EXPECT_EQ(Quantity(50), fills[4].quantity);
    EXPECT_EQ(Quantity(50), fills[4].leaves_quantity); // ask3 has 50 left resting

    // Taker (bid) leg on final trade fully fills remaining bid qty
    EXPECT_EQ(Quantity(0), fills[5].leaves_quantity);

    EXPECT_EQ(Price(52), LOB.get_best_ask());
    EXPECT_EQ(Quantity(50), LOB.get_ask_quantity());
    EXPECT_EQ(Quantity(0), LOB.get_bid_quantity());
}

TEST_F(MatchingEngineTest, TakerLegPriceReflectsActualTradePriceNotOwnLimit) {
    Order ask(1, FIRM_A, SIDE::ASK, ORDER_TYPE::LIMIT, 50, 100);
    LOB.submit_order(ask);

    Order bid(2, FIRM_B, SIDE::BID, ORDER_TYPE::LIMIT, 60, 100);
    LOB.submit_order(bid);

    std::vector<OrderEvent> fills;
    for (const auto& ev : events) {
        if (ev.type == OrderEventType::EXECUTED) {
            fills.push_back(ev);
        }
    }

    ASSERT_EQ(size_t(2), fills.size());
    EXPECT_EQ(Price(50), fills[0].price);
    EXPECT_EQ(Price(50), fills[1].price);
}

TEST_F(MatchingEngineTest, NonCrossingOrderJustRestsOnBothSides) {
    Order ask(1, FIRM_A, SIDE::ASK, ORDER_TYPE::LIMIT, 55, 100);
    Order bid(2, FIRM_B, SIDE::BID, ORDER_TYPE::LIMIT, 50, 100);
    LOB.submit_order(ask);
    LOB.submit_order(bid);

    EXPECT_EQ(Price(55), LOB.get_best_ask());
    EXPECT_EQ(Price(50), LOB.get_best_bid());
    EXPECT_EQ(Price(5), LOB.get_bid_ask_spread());
}

// =====================================================================
// CANCEL
// =====================================================================

TEST_F(MatchingEngineTest, CancelRestingAskEmitsCanceledEventAndRemovesItFromBook) {
    Order ask(1, FIRM_A, SIDE::ASK, ORDER_TYPE::LIMIT, 50, 100);
    LOB.submit_order(ask);
    ASSERT_EQ(Price(50), LOB.get_best_ask());

    events.clear(); // isolate cancel assertions

    Order cancelAsk(1, FIRM_A, SIDE::ASK, ORDER_TYPE::CANCEL, 0, 0);
    LOB.submit_order(cancelAsk);

    ASSERT_EQ(size_t(1), events.size());
    EXPECT_EQ(OrderEventType::CANCELED, events[0].type);
    EXPECT_EQ(ask.get_id(), events[0].order_id);
    EXPECT_EQ(FIRM_A, events[0].firm_id);
    EXPECT_EQ(Price(50), events[0].price);
    EXPECT_EQ(Quantity(100), events[0].quantity) << "quantity is the amount canceled";
    EXPECT_EQ(Quantity(0), events[0].leaves_quantity) << "nothing is left resting after a full cancel";

    EXPECT_EQ(Price(INVALID_PRICE), LOB.get_best_ask());
    EXPECT_EQ(Quantity(0), LOB.get_ask_quantity());
}

TEST_F(MatchingEngineTest, CancelRestingBidEmitsCanceledEventAndRemovesItFromBook) {
    Order bid(1, FIRM_A, SIDE::BID, ORDER_TYPE::LIMIT, 50, 100);
    LOB.submit_order(bid);
    ASSERT_EQ(Price(50), LOB.get_best_bid());

    events.clear();

    Order cancelBid(1, FIRM_A, SIDE::BID, ORDER_TYPE::CANCEL, 0, 0);
    LOB.submit_order(cancelBid);

    ASSERT_EQ(size_t(1), events.size());
    EXPECT_EQ(OrderEventType::CANCELED, events[0].type);
    EXPECT_EQ(bid.get_id(), events[0].order_id);
    EXPECT_EQ(Quantity(100), events[0].quantity);
    EXPECT_EQ(Quantity(0), events[0].leaves_quantity);

    EXPECT_EQ(Price(INVALID_PRICE), LOB.get_best_bid());
    EXPECT_EQ(Quantity(0), LOB.get_bid_quantity());
}

TEST_F(MatchingEngineTest, CancelOneOfTwoOrdersAtSamePriceLeavesTheOtherMatchable) {
    Order ask1(1, FIRM_A, SIDE::ASK, ORDER_TYPE::LIMIT, 50, 100);
    Order ask2(2, FIRM_B, SIDE::ASK, ORDER_TYPE::LIMIT, 50, 150);
    LOB.submit_order(ask1);
    LOB.submit_order(ask2);
    ASSERT_EQ(Quantity(250), LOB.get_ask_quantity());

    Order cancelAsk1(1, FIRM_A, SIDE::ASK, ORDER_TYPE::CANCEL, 0, 0);
    LOB.submit_order(cancelAsk1);

    EXPECT_EQ(Price(50), LOB.get_best_ask());
    EXPECT_EQ(Quantity(150), LOB.get_ask_quantity());

    events.clear();

    Order bid(3, FIRM_C, SIDE::BID, ORDER_TYPE::LIMIT, 50, 150);
    LOB.submit_order(bid);

    std::vector<OrderEvent> fills;
    for (const auto& ev : events) {
        if (ev.type == OrderEventType::EXECUTED) {
            fills.push_back(ev);
        }
    }

    ASSERT_EQ(size_t(2), fills.size());
    EXPECT_EQ(ask2.get_id(), fills[0].order_id);
    EXPECT_EQ(FIRM_B, fills[0].firm_id);
    EXPECT_EQ(Quantity(150), fills[0].quantity);
    EXPECT_EQ(Quantity(0), fills[0].leaves_quantity);
}

TEST_F(MatchingEngineTest, CancelingAnUnknownOrderIdIsNowASafeNoOp) {
    Order cancelUnknown(12345, FIRM_A, SIDE::ASK, ORDER_TYPE::CANCEL, 0, 0);
    EXPECT_NO_THROW(LOB.submit_order(cancelUnknown));
    EXPECT_TRUE(events.empty());
}

TEST_F(MatchingEngineTest, CancelingAnAlreadyFullyFilledOrderIsASafeNoOp) {
    Order ask(1, FIRM_A, SIDE::ASK, ORDER_TYPE::LIMIT, 50, 100);
    Order bid(2, FIRM_B, SIDE::BID, ORDER_TYPE::LIMIT, 50, 100);
    LOB.submit_order(ask);
    LOB.submit_order(bid);

    events.clear();

    Order cancelAsk(1, FIRM_A, SIDE::ASK, ORDER_TYPE::CANCEL, 0, 0);
    EXPECT_NO_THROW(LOB.submit_order(cancelAsk));
    EXPECT_TRUE(events.empty());
}

// =====================================================================
// FILL_OR_KILL — all-or-nothing, AT THE ORDER'S OWN LIMIT PRICE OR BETTER
// =====================================================================

TEST_F(MatchingEngineTest, EmptyBookNeverFillsAndDoesNotRest) {
    Order fok(1, FIRM_A, SIDE::BID, ORDER_TYPE::FILL_OR_KILL, 50, 100);
    LOB.submit_order(fok);

    ASSERT_FALSE(events.empty());
    EXPECT_EQ(events.back().reject_reason, RejectReason::INSUFFICIENT_LIQUIDITY);
    EXPECT_EQ(Quantity(0), LOB.get_bid_quantity());
    EXPECT_EQ(Price(INVALID_PRICE), LOB.get_best_bid());
}

TEST_F(MatchingEngineTest, InsufficientTotalLiquidityKillsWithNoPartialFill) {
    Order ask(1, FIRM_A, SIDE::ASK, ORDER_TYPE::LIMIT, 50, 100);
    LOB.submit_order(ask);

    events.clear();

    Order fokBid(2, FIRM_B, SIDE::BID, ORDER_TYPE::FILL_OR_KILL, 60, 150);
    LOB.submit_order(fokBid);

    ASSERT_FALSE(events.empty());
    EXPECT_EQ(events.back().reject_reason, RejectReason::INSUFFICIENT_LIQUIDITY);
    EXPECT_EQ(Price(50), LOB.get_best_ask());
    EXPECT_EQ(Quantity(100), LOB.get_ask_quantity());
    EXPECT_EQ(Quantity(0), LOB.get_bid_quantity());
}

TEST_F(MatchingEngineTest, EnoughTotalQuantityButNotEnoughWithinLimitPriceStillKills) {
    Order ask1(1, FIRM_A, SIDE::ASK, ORDER_TYPE::LIMIT, 50, 50);   // qualifies (<= 52)
    Order ask2(2, FIRM_A, SIDE::ASK, ORDER_TYPE::LIMIT, 60, 200);  // does NOT qualify (> 52)
    LOB.submit_order(ask1);
    LOB.submit_order(ask2);

    events.clear();

    Order fokBid(3, FIRM_B, SIDE::BID, ORDER_TYPE::FILL_OR_KILL, 52, 100);
    LOB.submit_order(fokBid);

    ASSERT_FALSE(events.empty());
    EXPECT_EQ(events.back().reject_reason, RejectReason::INSUFFICIENT_LIQUIDITY);
    EXPECT_EQ(Quantity(250), LOB.get_ask_quantity());
    EXPECT_EQ(Quantity(0), LOB.get_bid_quantity());
}

TEST_F(MatchingEngineTest, SufficientQualifyingLiquiditySweepsMultipleLevelsCompletely) {
    Order ask1(1, FIRM_A, SIDE::ASK, ORDER_TYPE::LIMIT, 50, 60);
    Order ask2(2, FIRM_A, SIDE::ASK, ORDER_TYPE::LIMIT, 52, 60);
    Order ask3(3, FIRM_A, SIDE::ASK, ORDER_TYPE::LIMIT, 58, 60);
    LOB.submit_order(ask1);
    LOB.submit_order(ask2);
    LOB.submit_order(ask3);

    events.clear();

    Order fokBid(4, FIRM_B, SIDE::BID, ORDER_TYPE::FILL_OR_KILL, 55, 100);
    LOB.submit_order(fokBid);

    std::vector<OrderEvent> fills;
    for (const auto& ev : events) {
        if (ev.type == OrderEventType::EXECUTED) {
            fills.push_back(ev);
        }
    }

    ASSERT_EQ(size_t(4), fills.size());

    EXPECT_EQ(ask1.get_id(), fills[0].order_id);
    EXPECT_EQ(Price(50), fills[0].price);
    EXPECT_EQ(Quantity(60), fills[0].quantity);
    EXPECT_EQ(Quantity(0), fills[0].leaves_quantity);

    EXPECT_EQ(ask2.get_id(), fills[2].order_id);
    EXPECT_EQ(Price(52), fills[2].price);
    EXPECT_EQ(Quantity(40), fills[2].quantity);
    EXPECT_EQ(Quantity(20), fills[2].leaves_quantity);

    EXPECT_EQ(Quantity(0), fills[3].leaves_quantity);

    EXPECT_EQ(Price(52), LOB.get_best_ask());
    EXPECT_EQ(Quantity(80), LOB.get_ask_quantity());
    EXPECT_EQ(Quantity(0), LOB.get_bid_quantity());
}

TEST_F(MatchingEngineTest, ExactQuantityMatchAtExactlyTheLimitPriceConsumesLevel) {
    Order bid(1, FIRM_A, SIDE::BID, ORDER_TYPE::LIMIT, 50, 200);
    LOB.submit_order(bid);

    events.clear();

    Order fokAsk(2, FIRM_B, SIDE::ASK, ORDER_TYPE::FILL_OR_KILL, 50, 200);
    LOB.submit_order(fokAsk);

    std::vector<OrderEvent> fills;
    for (const auto& ev : events) {
        if (ev.type == OrderEventType::EXECUTED) {
            fills.push_back(ev);
        }
    }

    ASSERT_EQ(size_t(2), fills.size());
    EXPECT_EQ(Quantity(200), fills[0].quantity);
    EXPECT_EQ(Quantity(0), fills[0].leaves_quantity);
    EXPECT_EQ(Quantity(0), fills[1].leaves_quantity);

    EXPECT_EQ(Quantity(0), LOB.get_bid_quantity());
    EXPECT_EQ(Price(INVALID_PRICE), LOB.get_best_bid());
}

TEST_F(MatchingEngineTest, DoesNotRestOnAKilledAttempt) {
    Order fok(1, FIRM_A, SIDE::ASK, ORDER_TYPE::FILL_OR_KILL, 50, 100);
    LOB.submit_order(fok);

    ASSERT_FALSE(events.empty());
    EXPECT_EQ(events.back().reject_reason, RejectReason::INSUFFICIENT_LIQUIDITY);
    EXPECT_EQ(Quantity(0), LOB.get_ask_quantity());
}

// =====================================================================
// IMMEDIATE_OR_CANCEL — take what qualifies at limit-or-better, drop rest
// =====================================================================

TEST_F(MatchingEngineTest, EmptyBookProducesCanceledEventAndDoesNotRestIOCOrder) {
    Order ioc(1, FIRM_A, SIDE::BID, ORDER_TYPE::IMMEDIATE_OR_CANCEL, 50, 100);
    LOB.submit_order(ioc);

    ASSERT_FALSE(events.empty());
    EXPECT_EQ(events.back().reject_reason, RejectReason::NONE);
    EXPECT_EQ(events.back().type, OrderEventType::CANCELED);
    EXPECT_EQ(Quantity(0), LOB.get_bid_quantity());
}

TEST_F(MatchingEngineTest, PartialQualifyingLiquidityFillsAvailableAndDropsRest) {
    Order ask(1, FIRM_A, SIDE::ASK, ORDER_TYPE::LIMIT, 50, 60);
    LOB.submit_order(ask);

    events.clear();

    Order iocBid(2, FIRM_B, SIDE::BID, ORDER_TYPE::IMMEDIATE_OR_CANCEL, 55, 200);
    LOB.submit_order(iocBid);

    // One fill pair (maker + taker) for the 60 available, then the cancel of the rest.
    ASSERT_EQ(size_t(3), events.size());

    EXPECT_EQ(OrderEventType::EXECUTED, events[0].type);
    EXPECT_EQ(OrderId(1), events[0].order_id);
    EXPECT_EQ(Quantity(60), events[0].quantity);
    EXPECT_EQ(Quantity(0), events[0].leaves_quantity);

    EXPECT_EQ(OrderEventType::EXECUTED, events[1].type);
    EXPECT_EQ(OrderId(2), events[1].order_id);
    EXPECT_EQ(Quantity(60), events[1].quantity);
    EXPECT_EQ(Quantity(140), events[1].leaves_quantity);

    // Cancellation of the unfilled portion
    EXPECT_EQ(OrderEventType::CANCELED, events[2].type);
    EXPECT_EQ(OrderId(2), events[2].order_id);
    EXPECT_EQ(Quantity(140), events[2].quantity);
    EXPECT_EQ(Quantity(0), events[2].leaves_quantity);
    EXPECT_EQ(RejectReason::NONE, events[2].reject_reason);

    EXPECT_EQ(Quantity(0), LOB.get_ask_quantity());
    EXPECT_EQ(Quantity(0), LOB.get_bid_quantity());
    EXPECT_EQ(Price(INVALID_PRICE), LOB.get_best_ask());
    EXPECT_EQ(Price(INVALID_PRICE), LOB.get_best_bid());
}

TEST_F(MatchingEngineTest, FullQualifyingLiquidityFillsCompletely) {
    Order bid(1, FIRM_A, SIDE::BID, ORDER_TYPE::LIMIT, 50, 100);
    LOB.submit_order(bid);

    events.clear();

    Order iocAsk(2, FIRM_B, SIDE::ASK, ORDER_TYPE::IMMEDIATE_OR_CANCEL, 40, 100);
    LOB.submit_order(iocAsk);

    std::vector<OrderEvent> fills;
    for (const auto& ev : events) {
        if (ev.type == OrderEventType::EXECUTED) {
            fills.push_back(ev);
        }
    }

    ASSERT_EQ(size_t(2), fills.size());
    EXPECT_EQ(Quantity(100), fills[0].quantity);
    EXPECT_EQ(Quantity(0), fills[1].leaves_quantity);
    EXPECT_EQ(Quantity(0), LOB.get_bid_quantity());
}

TEST_F(MatchingEngineTest, StopsAtLimitPriceEvenWithMoreWorsePricedLiquidityAvailable) {
    Order ask1(1, FIRM_A, SIDE::ASK, ORDER_TYPE::LIMIT, 50, 50);
    Order ask2(2, FIRM_A, SIDE::ASK, ORDER_TYPE::LIMIT, 60, 500);
    LOB.submit_order(ask1);
    LOB.submit_order(ask2);

    events.clear();

    Order iocBid(3, FIRM_B, SIDE::BID, ORDER_TYPE::IMMEDIATE_OR_CANCEL, 55, 200);
    LOB.submit_order(iocBid);

    EXPECT_EQ(events.back().reject_reason, RejectReason::NONE);
    EXPECT_EQ(events.back().type, OrderEventType::CANCELED);
    EXPECT_EQ(Price(60), LOB.get_best_ask());
    EXPECT_EQ(Quantity(500), LOB.get_ask_quantity());
    EXPECT_EQ(Quantity(0), LOB.get_bid_quantity());
}

TEST_F(MatchingEngineTest, NoQualifyingLiquidityAtAllProducesCanceledEvent) {
    Order ask(1, FIRM_A, SIDE::ASK, ORDER_TYPE::LIMIT, 60, 100);
    LOB.submit_order(ask);

    events.clear();

    Order iocBid(2, FIRM_B, SIDE::BID, ORDER_TYPE::IMMEDIATE_OR_CANCEL, 55, 100);
    LOB.submit_order(iocBid);

    ASSERT_FALSE(events.empty());
    EXPECT_EQ(events.back().reject_reason, RejectReason::NONE);
    EXPECT_EQ(events.back().type, OrderEventType::CANCELED);
    EXPECT_EQ(Quantity(100), LOB.get_ask_quantity());
    EXPECT_EQ(Quantity(0), LOB.get_bid_quantity());
}

TEST_F(MatchingEngineTest, SweepsMultipleQualifyingLevelsThenDropsRemainder) {
    Order ask1(1, FIRM_A, SIDE::ASK, ORDER_TYPE::LIMIT, 50, 50);
    Order ask2(2, FIRM_A, SIDE::ASK, ORDER_TYPE::LIMIT, 51, 50);
    LOB.submit_order(ask1);
    LOB.submit_order(ask2);

    events.clear();

    Order iocBid(3, FIRM_B, SIDE::BID, ORDER_TYPE::IMMEDIATE_OR_CANCEL, 60, 500);
    LOB.submit_order(iocBid);

    ASSERT_FALSE(events.empty());
    EXPECT_EQ(events.back().reject_reason, RejectReason::NONE);
    EXPECT_EQ(events.back().type, OrderEventType::CANCELED);
    EXPECT_EQ(Quantity(0), LOB.get_ask_quantity());
    EXPECT_EQ(Quantity(0), LOB.get_bid_quantity());
}

// =====================================================================
// MARKET — no price limit at all; best-effort sweep, remainder dropped
// =====================================================================

TEST_F(MatchingEngineTest, EmptyBookProducesCanceledEventAndDoesNotRestMarketOrder) {
    Order mkt(1, FIRM_A, SIDE::BID, ORDER_TYPE::MARKET, 0, 100);
    LOB.submit_order(mkt);

    ASSERT_FALSE(events.empty());
    EXPECT_EQ(events.back().reject_reason, RejectReason::NONE);
    EXPECT_EQ(events.back().type, OrderEventType::CANCELED);
    EXPECT_EQ(Quantity(0), LOB.get_bid_quantity());
}

TEST_F(MatchingEngineTest, PartialLiquidityFillsWhatItCanAndDropsRemainder) {
    Order ask(1, FIRM_A, SIDE::ASK, ORDER_TYPE::LIMIT, 50, 60);
    LOB.submit_order(ask);

    events.clear();

    Order mktBid(2, FIRM_B, SIDE::BID, ORDER_TYPE::MARKET, 0, 200);
    LOB.submit_order(mktBid);

    ASSERT_FALSE(events.empty());
    EXPECT_EQ(events.back().reject_reason, RejectReason::NONE);
    EXPECT_EQ(events.back().type, OrderEventType::CANCELED);
    EXPECT_EQ(Quantity(0), LOB.get_ask_quantity());
    EXPECT_EQ(Quantity(0), LOB.get_bid_quantity());
}

TEST_F(MatchingEngineTest, SweepsRegardlessOfPriceAcrossMultipleLevels) {
    Order ask1(1, FIRM_A, SIDE::ASK, ORDER_TYPE::LIMIT, 50, 50);
    Order ask2(2, FIRM_A, SIDE::ASK, ORDER_TYPE::LIMIT, 60, 100);
    LOB.submit_order(ask1);
    LOB.submit_order(ask2);

    events.clear();

    Order mktBid(3, FIRM_B, SIDE::BID, ORDER_TYPE::MARKET, 0, 120);
    LOB.submit_order(mktBid);

    std::vector<OrderEvent> fills;
    for (const auto& ev : events) {
        if (ev.type == OrderEventType::EXECUTED) {
            fills.push_back(ev);
        }
    }

    ASSERT_EQ(size_t(4), fills.size());
    EXPECT_EQ(Price(50), fills[0].price);
    EXPECT_EQ(Quantity(50), fills[0].quantity);
    EXPECT_EQ(Price(60), fills[2].price);
    EXPECT_EQ(Quantity(70), fills[2].quantity);

    EXPECT_EQ(Quantity(30), LOB.get_ask_quantity());
    EXPECT_EQ(Quantity(0), LOB.get_bid_quantity());
}

TEST_F(MatchingEngineTest, FullLiquidityConsumesEntireBookExactly) {
    Order bid(1, FIRM_A, SIDE::BID, ORDER_TYPE::LIMIT, 50, 100);
    LOB.submit_order(bid);

    events.clear();

    Order mktAsk(2, FIRM_B, SIDE::ASK, ORDER_TYPE::MARKET, 0, 100);
    LOB.submit_order(mktAsk);

    std::vector<OrderEvent> fills;
    for (const auto& ev : events) {
        if (ev.type == OrderEventType::EXECUTED) {
            fills.push_back(ev);
        }
    }

    ASSERT_EQ(size_t(2), fills.size());
    EXPECT_EQ(Quantity(100), fills[0].quantity);
    EXPECT_EQ(Quantity(0), LOB.get_bid_quantity());
    EXPECT_EQ(Price(INVALID_PRICE), LOB.get_best_bid());
}

TEST_F(MatchingEngineTest, TakerLegPriceReflectsActualTradePriceNotRepricedSentinel) {
    Order ask(1, FIRM_A, SIDE::ASK, ORDER_TYPE::LIMIT, 50, 100);
    LOB.submit_order(ask);

    events.clear();

    Order mktBid(2, FIRM_B, SIDE::BID, ORDER_TYPE::MARKET, 0, 100);
    LOB.submit_order(mktBid);

    std::vector<OrderEvent> fills;
    for (const auto& ev : events) {
        if (ev.type == OrderEventType::EXECUTED) {
            fills.push_back(ev);
        }
    }

    ASSERT_EQ(size_t(2), fills.size());
    EXPECT_EQ(Price(50), fills[0].price);
    EXPECT_EQ(Price(50), fills[1].price);
}

// =====================================================================
// GOOD_TILL_CANCEL / GOOD_TILL_DAY
// =====================================================================

namespace {

class RecordingGtdScheduler : public IGoodTillDayScheduler {
public:
    struct Recorded {
        char orderToken[14];
        std::chrono::system_clock::time_point cancelAt;
    };
    std::vector<Recorded> calls;

    void schedule_cancel(const char orderToken[14], std::chrono::system_clock::time_point cancelAt) override {
        Recorded r{};
        std::memcpy(r.orderToken, orderToken, 14);
        r.cancelAt = cancelAt;
        calls.push_back(r);
    }
};

OuchOrderCommand make_enter_order_command(OrderId orderId, const char orderToken[14], char side,
    Quantity shares, Price price, ORDER_TYPE orderType) {
    OuchOrderCommand cmd{};
    cmd.trace_id = static_cast<TraceId>(orderId);
    cmd.orderId = orderId;
    cmd.price = price;
    cmd.shares = shares;
    cmd.stockLocate = 0;
    std::memcpy(cmd.orderToken, orderToken, 14);
    cmd.buySellIndicator = side;
    cmd.type = CommandType::ENTER_ORDER;
    cmd.orderType = orderType;
    return cmd;
}

// side/firmId/orderType are deliberately left default — REPLACE_ORDER
// doesn't carry them on the wire either (OrderBook::replace_order inherits
// them from the existing order instead, same as real OUCH). The order being
// replaced is named by its token, as on the wire; orderId stays invalid, as
// the gateway leaves it.
OuchOrderCommand make_replace_order_command(const char existingOrderToken[14], OrderId newOrderId,
    const char newOrderToken[14], Quantity shares, Price price) {
    OuchOrderCommand cmd{};
    cmd.trace_id = static_cast<TraceId>(newOrderId); // this replace command's own trace
    cmd.orderId = INVALID_ORDER_ID;
    cmd.replacementOrderId = newOrderId;
    std::memcpy(cmd.existingOrderToken, existingOrderToken, 14);
    cmd.price = price;
    cmd.shares = shares;
    cmd.stockLocate = 0;
    std::memcpy(cmd.orderToken, newOrderToken, 14);
    cmd.type = CommandType::REPLACE_ORDER;
    return cmd;
}

// The book finds the order to cancel by orderToken alone; orderId is carried
// along but unused (the gateway sends INVALID_ORDER_ID). A token with no
// resting order is a no-op, same as the wire path's tolerant behavior.
OuchOrderCommand make_cancel_order_command(TraceId traceId, OrderId orderId, const char orderToken[14]) {
    OuchOrderCommand cmd{};
    cmd.trace_id = traceId;
    cmd.orderId = orderId;
    cmd.stockLocate = 0;
    std::memcpy(cmd.orderToken, orderToken, 14);
    cmd.type = CommandType::CANCEL_ORDER;
    return cmd;
}

} // namespace

class GoodTillDayTest : public ::testing::Test {
protected:
    std::vector<OrderEvent> events;
    std::vector<OrderTrace> traces;
    TestingPolicy<OrderEvent> policy{ events, traces };
    RecordingGtdScheduler scheduler;
    OrderBook<TestingPolicy<OrderEvent>> LOB{ policy, &scheduler };
};

TEST_F(GoodTillDayTest, GoodTillCancelRestsWithoutSchedulingAutoCancel) {
    auto cmd = make_enter_order_command(1, "GTC-TOKEN0001", 'B', 100, 50, ORDER_TYPE::GOOD_TILL_CANCEL);
    LOB.submit_order(cmd);

    ASSERT_EQ(size_t(1), events.size());
    EXPECT_EQ(OrderEventType::ACCEPTED, events[0].type);
    EXPECT_EQ(Price(50), LOB.get_best_bid());
    EXPECT_TRUE(scheduler.calls.empty());
}

TEST_F(GoodTillDayTest, GoodTillDayRestsAndSchedulesAutoCancelAtFourPmEst) {
    const char token[14] = "GTD-TOKEN0001";
    auto cmd = make_enter_order_command(1, token, 'B', 100, 50, ORDER_TYPE::GOOD_TILL_DAY);

    auto before = today_4pm_est_utc();
    LOB.submit_order(cmd);
    auto after = today_4pm_est_utc();

    ASSERT_EQ(size_t(1), events.size());
    EXPECT_EQ(OrderEventType::ACCEPTED, events[0].type);
    EXPECT_EQ(Price(50), LOB.get_best_bid());

    ASSERT_EQ(size_t(1), scheduler.calls.size());
    EXPECT_EQ(0, std::memcmp(token, scheduler.calls[0].orderToken, 14));
    EXPECT_GE(scheduler.calls[0].cancelAt, before);
    EXPECT_LE(scheduler.calls[0].cancelAt, after);
}

TEST_F(GoodTillDayTest, ReplaceOfGoodTillDayOrderReschedulesAutoCancelUnderNewToken) {
    const char oldToken[14] = "GTD-OLDTOK001";
    auto enter = make_enter_order_command(1, oldToken, 'B', 100, 50, ORDER_TYPE::GOOD_TILL_DAY);
    LOB.submit_order(enter);
    ASSERT_EQ(size_t(1), scheduler.calls.size()); // the original ENTER's own schedule

    scheduler.calls.clear();
    events.clear();

    const char newToken[14] = "GTD-NEWTOK001";
    auto replace = make_replace_order_command(oldToken, 2, newToken, 75, 60);
    auto before = today_4pm_est_utc();
    LOB.submit_order(replace);
    auto after = today_4pm_est_utc();

    ASSERT_EQ(size_t(2), events.size());
    EXPECT_EQ(OrderEventType::CANCELED, events[0].type);
    EXPECT_EQ(OrderEventType::REPLACED, events[1].type);
    EXPECT_EQ(Price(60), LOB.get_best_bid());

    ASSERT_EQ(size_t(1), scheduler.calls.size())
        << "the replacement is still GOOD_TILL_DAY and still resting — it needs its own fresh auto-cancel";
    EXPECT_EQ(0, std::memcmp(newToken, scheduler.calls[0].orderToken, 14))
        << "must schedule under the NEW token, not the one being replaced";
    EXPECT_GE(scheduler.calls[0].cancelAt, before);
    EXPECT_LE(scheduler.calls[0].cancelAt, after);
}

TEST_F(GoodTillDayTest, GoodTillDayThatFullyFillsOnEntryDoesNotScheduleAutoCancel) {
    // Resting leg entered directly as an Order with a real firm id, so it
    // doesn't self-trade-prevent against the GTD command below (which is
    // hardcoded to firm 0 by OrderBook::submit_order(OuchOrderCommand&)).
    Order restingAsk(1, FIRM_A, SIDE::ASK, ORDER_TYPE::LIMIT, 50, 100);
    LOB.submit_order(restingAsk);

    auto cmd = make_enter_order_command(2, "GTD-TOKEN0002", 'B', 100, 50, ORDER_TYPE::GOOD_TILL_DAY);
    LOB.submit_order(cmd);

    EXPECT_EQ(Price(INVALID_PRICE), LOB.get_best_bid()); // nothing rested — fully crossed
    EXPECT_TRUE(scheduler.calls.empty());
}

// =====================================================================
// Price bounds validation
// =====================================================================

TEST_F(MatchingEngineTest, OutOfRangeWirePriceIsRejectedNotIndexed) {
    // Simulates a corrupted/malicious wire price (e.g. 105) narrowed into the
    // uint8_t Price field by OuchProtocolHandler: must be rejected rather than
    // used to index BookSide::m_price_levels (size MAX_LEVELS=101) out of bounds.
    auto cmd = make_enter_order_command(1, "BAD-PRICE001", 'S', 100, 105, ORDER_TYPE::LIMIT);
    LOB.submit_order(cmd);

    ASSERT_EQ(size_t(1), events.size());
    EXPECT_EQ(OrderEventType::REJECTED, events[0].type);
    EXPECT_EQ(RejectReason::PRICE_OUT_OF_RANGE, events[0].reject_reason);
    EXPECT_EQ(Price(INVALID_PRICE), LOB.get_best_ask());
    EXPECT_EQ(Quantity(0), LOB.get_ask_quantity());
    EXPECT_EQ(size_t(1), traces.size())
        << "a rejected order has no later cancel/eviction to complete its trace — submit_order must do it directly";
}

TEST_F(MatchingEngineTest, MaxUint8WirePriceIsRejectedNotIndexed) {
    auto cmd = make_enter_order_command(1, "BAD-PRICE255", 'B', 100, 255, ORDER_TYPE::LIMIT);
    LOB.submit_order(cmd);

    ASSERT_EQ(size_t(1), events.size());
    EXPECT_EQ(OrderEventType::REJECTED, events[0].type);
    EXPECT_EQ(RejectReason::PRICE_OUT_OF_RANGE, events[0].reject_reason);
    EXPECT_EQ(Price(INVALID_PRICE), LOB.get_best_bid());
    EXPECT_EQ(Quantity(0), LOB.get_bid_quantity());
}

// =====================================================================
// Quantity validation — OUCH requires shares > 0 and < 1,000,000, i.e. valid
// quantities are 1..MAX_ORDER_QUANTITY (999,999). CANCEL is the one exception:
// its shares == 0 means "cancel all remaining" (see
// CancelOrderCommandResolvesTokenAndCancelsRestingOrder).
// =====================================================================

TEST_F(MatchingEngineTest, QuantityLimitIsInclusiveAtMaxOrderQuantity) {
    static_assert(MAX_ORDER_QUANTITY == 999'999, "OUCH: shares < 1,000,000");

    auto atLimit = make_enter_order_command(1, "MAX-QTY000001", 'B', MAX_ORDER_QUANTITY, 50, ORDER_TYPE::LIMIT);
    LOB.submit_order(atLimit);

    ASSERT_EQ(size_t(1), events.size());
    EXPECT_EQ(OrderEventType::ACCEPTED, events[0].type);
    EXPECT_EQ(MAX_ORDER_QUANTITY, events[0].quantity);
    EXPECT_EQ(MAX_ORDER_QUANTITY, LOB.get_bid_quantity());

    events.clear();

    auto overLimit = make_enter_order_command(2, "MAX-QTY000002", 'B', MAX_ORDER_QUANTITY + 1, 50,
        ORDER_TYPE::LIMIT);
    LOB.submit_order(overLimit);

    ASSERT_EQ(size_t(1), events.size());
    EXPECT_EQ(OrderEventType::REJECTED, events[0].type);
    EXPECT_EQ(RejectReason::INVALID_QUANTITY, events[0].reject_reason);
    EXPECT_EQ(Quantity(1'000'000), events[0].quantity) << "the offending quantity is echoed back";
    EXPECT_EQ(MAX_ORDER_QUANTITY, LOB.get_bid_quantity()) << "the rejected order must not rest";
}

TEST_F(MatchingEngineTest, ZeroQuantityEnterOrderIsRejectedAndNeverRests) {
    auto cmd = make_enter_order_command(1, "ZERO-QTY0001", 'B', 0, 50, ORDER_TYPE::LIMIT);
    LOB.submit_order(cmd);

    ASSERT_EQ(size_t(1), events.size());
    EXPECT_EQ(OrderEventType::REJECTED, events[0].type);
    EXPECT_EQ(RejectReason::INVALID_QUANTITY, events[0].reject_reason);
    EXPECT_EQ(OrderId(1), events[0].order_id);
    EXPECT_EQ(SIDE::BID, events[0].side);
    EXPECT_EQ(Quantity(0), events[0].quantity);
    EXPECT_EQ(Price(INVALID_PRICE), LOB.get_best_bid());
    EXPECT_EQ(Quantity(0), LOB.get_bid_quantity());
    EXPECT_EQ(size_t(1), traces.size())
        << "a rejected order has no later cancel/eviction to complete its trace — submit_order must do it directly";
}

TEST_F(MatchingEngineTest, InvalidQuantityOrderOfAnyTypeIsRejectedWithoutTouchingTheBook) {
    // Resting liquidity so an invalid-quantity aggressor that wrongly proceeded
    // would have something to trade against (or fill trivially against).
    Order ask(1, FIRM_A, SIDE::ASK, ORDER_TYPE::LIMIT, 50, 100);
    LOB.submit_order(ask);
    events.clear();
    traces.clear();

    const ORDER_TYPE types[] = {
        ORDER_TYPE::LIMIT, ORDER_TYPE::IMMEDIATE_OR_CANCEL, ORDER_TYPE::FILL_OR_KILL,
        ORDER_TYPE::MARKET, ORDER_TYPE::GOOD_TILL_CANCEL, ORDER_TYPE::MODIFY,
    };
    const Quantity badQuantities[] = { 0, MAX_ORDER_QUANTITY + 1, std::numeric_limits<Quantity>::max() };
    OrderId nextId = 10;
    size_t rejected = 0;
    for (Quantity badQuantity : badQuantities) {
        for (ORDER_TYPE type : types) {
            events.clear();
            Order bad(nextId++, FIRM_B, SIDE::BID, type, 55, badQuantity);
            LOB.submit_order(bad);
            ++rejected;

            ASSERT_EQ(size_t(1), events.size())
                << "order type " << static_cast<int>(type) << ", quantity " << badQuantity;
            EXPECT_EQ(OrderEventType::REJECTED, events[0].type)
                << "order type " << static_cast<int>(type) << ", quantity " << badQuantity;
            EXPECT_EQ(RejectReason::INVALID_QUANTITY, events[0].reject_reason)
                << "order type " << static_cast<int>(type) << ", quantity " << badQuantity;
            EXPECT_EQ(badQuantity, events[0].quantity);
        }
    }

    EXPECT_EQ(rejected, traces.size()) << "every rejected order completes its own trace";
    EXPECT_EQ(Price(50), LOB.get_best_ask());
    EXPECT_EQ(Quantity(100), LOB.get_ask_quantity());
    EXPECT_EQ(Price(INVALID_PRICE), LOB.get_best_bid());
    EXPECT_EQ(Quantity(0), LOB.get_bid_quantity());
}

TEST_F(MatchingEngineTest, ReplaceWithZeroQuantityIsRejectedAndLeavesTheOriginalOrder) {
    auto enter = make_enter_order_command(1, "REPL-ZERO0001", 'B', 100, 50, ORDER_TYPE::LIMIT);
    LOB.submit_order(enter);

    events.clear();
    traces.clear();

    auto replace = make_replace_order_command("REPL-ZERO0001", 2, "REPL-ZERO0002", 0, 60);
    LOB.submit_order(replace);

    ASSERT_EQ(size_t(1), events.size());
    EXPECT_EQ(OrderEventType::REJECTED, events[0].type);
    EXPECT_EQ(RejectReason::INVALID_QUANTITY, events[0].reject_reason);
    EXPECT_EQ(SIDE::BID, events[0].side) << "side is inherited from the order being replaced";
    EXPECT_EQ(Price(50), LOB.get_best_bid()) << "the original order must be untouched by a rejected replace";
    EXPECT_EQ(Quantity(100), LOB.get_bid_quantity());
    EXPECT_EQ(size_t(1), traces.size()) << "the rejected replace's own trace still completes";
}

TEST_F(MatchingEngineTest, ReplaceAboveMaxQuantityIsRejectedAndLeavesTheOriginalOrder) {
    auto enter = make_enter_order_command(1, "REPL-BIG00001", 'B', 100, 50, ORDER_TYPE::LIMIT);
    LOB.submit_order(enter);

    events.clear();

    auto replace = make_replace_order_command("REPL-BIG00001", 2, "REPL-BIG00002", MAX_ORDER_QUANTITY + 1, 60);
    LOB.submit_order(replace);

    ASSERT_EQ(size_t(1), events.size());
    EXPECT_EQ(OrderEventType::REJECTED, events[0].type);
    EXPECT_EQ(RejectReason::INVALID_QUANTITY, events[0].reject_reason);
    EXPECT_EQ(Price(50), LOB.get_best_bid()) << "the original order must be untouched by a rejected replace";
    EXPECT_EQ(Quantity(100), LOB.get_bid_quantity());

    // The limit is inclusive here too: a replace to exactly MAX goes through.
    events.clear();
    auto atLimit = make_replace_order_command("REPL-BIG00001", 3, "REPL-BIG00003", MAX_ORDER_QUANTITY, 60);
    LOB.submit_order(atLimit);

    ASSERT_EQ(size_t(2), events.size());
    EXPECT_EQ(OrderEventType::CANCELED, events[0].type);
    EXPECT_EQ(OrderEventType::REPLACED, events[1].type);
    EXPECT_EQ(MAX_ORDER_QUANTITY, LOB.get_bid_quantity());
}

// =====================================================================
// Modify Trade Type
// =====================================================================

TEST_F(MatchingEngineTest, ModifyProducesCancelAndAdd) {
    Order limit(1, FIRM_A, SIDE::BID, ORDER_TYPE::LIMIT, 50, 100);
    LOB.submit_order(limit);
    EXPECT_EQ(Quantity(100), LOB.get_bid_quantity());
    EXPECT_EQ(Price(50), LOB.get_best_bid());

    events.clear();

    Order modify(1, FIRM_A, SIDE::BID, ORDER_TYPE::MODIFY, 60, 50);
    LOB.submit_order(modify);

    ASSERT_EQ(2, events.size());
    EXPECT_EQ(OrderEventType::CANCELED, events[0].type);
    EXPECT_EQ(OrderEventType::ACCEPTED, events[1].type);
    EXPECT_EQ(Price(60), LOB.get_best_bid());
    EXPECT_EQ(Quantity(50), LOB.get_bid_quantity());
}

TEST_F(MatchingEngineTest, ModifyChangesQueuePosition) {
    Order limit(1, FIRM_A, SIDE::BID, ORDER_TYPE::LIMIT, 50, 40);
    Order limit2(2, FIRM_B, SIDE::BID, ORDER_TYPE::LIMIT, 50, 100);
    Order modify(1, FIRM_A, SIDE::BID, ORDER_TYPE::MODIFY, 50, 30);
    LOB.submit_order(limit);
    LOB.submit_order(limit2);
    LOB.submit_order(modify);

    EXPECT_EQ(Quantity(130), LOB.get_bid_quantity());
    EXPECT_EQ(Price(50), LOB.get_best_bid());

    events.clear();

    // Big enough to consume order 2 (100) and reach into order 1 (30).
    Order marketOrder(4, FIRM_C, SIDE::ASK, ORDER_TYPE::MARKET, 50, 120);
    LOB.submit_order(marketOrder);

    std::vector<OrderEvent> fills;
    for (const auto& ev : events) {
        if (ev.type == OrderEventType::EXECUTED) {
            fills.push_back(ev);
        }
    }

    ASSERT_EQ(size_t(4), fills.size());
    EXPECT_EQ(OrderId(2), fills[0].order_id); // Order 2 was prioritized over modified Order 1
    EXPECT_EQ(Quantity(100), fills[0].quantity);
    EXPECT_EQ(OrderId(1), fills[2].order_id); // modified Order 1 went to the back of the queue
    EXPECT_EQ(Quantity(20), fills[2].quantity);
    EXPECT_EQ(Quantity(10), fills[2].leaves_quantity);
    EXPECT_EQ(Quantity(10), LOB.get_bid_quantity());
}

// =====================================================================
// REPLACE_ORDER
// =====================================================================

TEST_F(MatchingEngineTest, ReplaceStillRestsAtNewPriceAndQuantity) {
    auto enter = make_enter_order_command(1, "REPL-ORIG0001", 'B', 100, 50, ORDER_TYPE::LIMIT);
    LOB.submit_order(enter);
    EXPECT_EQ(Price(50), LOB.get_best_bid());
    EXPECT_EQ(Quantity(100), LOB.get_bid_quantity());

    events.clear();

    auto replace = make_replace_order_command("REPL-ORIG0001", 2, "REPL-NEW00001", 75, 60);
    LOB.submit_order(replace);

    ASSERT_EQ(size_t(2), events.size());
    EXPECT_EQ(OrderEventType::CANCELED, events[0].type);
    EXPECT_EQ(OrderId(1), events[0].order_id);
    EXPECT_EQ(OrderEventType::REPLACED, events[1].type)
        << "a replacement that rests should be acked as REPLACED, not a redundant ACCEPTED";
    EXPECT_EQ(OrderId(2), events[1].order_id);
    EXPECT_EQ(Price(60), LOB.get_best_bid());
    EXPECT_EQ(Quantity(75), LOB.get_bid_quantity());
}

TEST_F(MatchingEngineTest, ReplaceThatCrossesFullyFillsImmediately) {
    // Distinct firms — make_enter_order_command doesn't set firmId (leaves
    // it default 0), so without this override both orders would share firm
    // 0 and self-trade prevention would reject the cross this test wants.
    auto restingAsk = make_enter_order_command(1, "REPL-ASK00001", 'S', 50, 60, ORDER_TYPE::LIMIT);
    restingAsk.firmId = 1;
    LOB.submit_order(restingAsk);

    auto restingBid = make_enter_order_command(2, "REPL-BID00001", 'B', 50, 40, ORDER_TYPE::LIMIT);
    restingBid.firmId = 2;
    LOB.submit_order(restingBid);
    EXPECT_EQ(Price(40), LOB.get_best_bid());

    events.clear();

    // Repriced to cross the resting ask at 60 — should match immediately
    // rather than rest, same as any order whose new price is marketable.
    auto replace = make_replace_order_command("REPL-BID00001", 3, "REPL-BID00002", 50, 60);
    LOB.submit_order(replace);

    bool sawExecuted = false;
    for (const auto& ev : events) {
        if (ev.type == OrderEventType::EXECUTED && ev.order_id == OrderId(3)) sawExecuted = true;
        EXPECT_NE(OrderEventType::ACCEPTED, ev.type) << "a fully-filled replacement should never rest";
    }
    EXPECT_TRUE(sawExecuted);
    EXPECT_EQ(Price(INVALID_PRICE), LOB.get_best_ask()) << "the resting ask should be fully consumed";
}

TEST_F(MatchingEngineTest, ReplaceWithUnknownExistingIdIsRejected) {
    auto replace = make_replace_order_command("REPL-GHOST000", 1000, "REPL-GHOST001", 50, 40);
    LOB.submit_order(replace);

    ASSERT_EQ(size_t(1), events.size());
    EXPECT_EQ(OrderEventType::REJECTED, events[0].type);
    EXPECT_EQ(RejectReason::UNKNOWN_ORDER, events[0].reject_reason);
    EXPECT_EQ(size_t(1), traces.size())
        << "a rejected replace has no later cancel/eviction to complete its own trace";
}

TEST_F(MatchingEngineTest, ReplaceWithOutOfRangePriceIsRejected) {
    auto enter = make_enter_order_command(1, "REPL-ORIG0002", 'B', 100, 50, ORDER_TYPE::LIMIT);
    LOB.submit_order(enter);

    events.clear();

    auto replace = make_replace_order_command("REPL-ORIG0002", 2, "REPL-NEW00002", 100, 255);
    LOB.submit_order(replace);

    ASSERT_EQ(size_t(1), events.size());
    EXPECT_EQ(OrderEventType::REJECTED, events[0].type);
    EXPECT_EQ(RejectReason::PRICE_OUT_OF_RANGE, events[0].reject_reason);
    EXPECT_EQ(Price(50), LOB.get_best_bid()) << "the original order must be untouched by a rejected replace";
    EXPECT_EQ(Quantity(100), LOB.get_bid_quantity());
}

// =====================================================================
// Live-order tracking — the book finds resting orders by token, keeps only
// live orders in its index, and puts no limit on order ids
// =====================================================================

namespace {
// A distinct printable token per n, like a client's.
std::array<char, 14> numbered_token(const char* prefix, uint64_t n) {
    std::array<char, 14> t{};
    char text[15];
    std::snprintf(text, sizeof text, "%s%010llu", prefix, static_cast<unsigned long long>(n % 10000000000ULL));
    std::memcpy(t.data(), text, 14);
    return t;
}
} // namespace

// Ids are never used as an index any more, so any id rests and is found again by its token.
TEST_F(MatchingEngineTest, AnyOrderIdRestsAndIsCanceledByItsToken) {
    const OrderId hugeId = std::numeric_limits<OrderId>::max() - 1;
    auto enter = make_enter_order_command(hugeId, "BIG-ID0000001", 'B', 100, 50, ORDER_TYPE::LIMIT);
    LOB.submit_order(enter);
    ASSERT_EQ(size_t(1), events.size());
    EXPECT_EQ(OrderEventType::ACCEPTED, events[0].type);
    EXPECT_EQ(hugeId, events[0].order_id);
    events.clear();

    auto cancel = make_cancel_order_command(2, INVALID_ORDER_ID, "BIG-ID0000001");
    LOB.submit_order(cancel);
    ASSERT_EQ(size_t(1), events.size());
    EXPECT_EQ(OrderEventType::CANCELED, events[0].type);
    EXPECT_EQ(hugeId, events[0].order_id);
    EXPECT_EQ(size_t(0), LOB.live_orders().size());
}

// What lets a run last indefinitely: however many orders pass through, the index holds only the ones
// resting, and with a small book it stays at its smallest size.
TEST_F(MatchingEngineTest, LiveOrderIndexHoldsOnlyRestingOrdersThroughLongChurn) {
    constexpr uint64_t ORDERS = 300'000; // more than the index's largest table has slots for, many times over
    for (uint64_t n = 1; n <= ORDERS; ++n) {
        const auto token = numbered_token("CHN", n);
        const bool bid = (n & 1) != 0;
        // Bids rest at 45 and asks at 55; one order in four (n % 8 of 1 or 2) crosses and fills one instead.
        const Price price = static_cast<Price>(bid ? (n % 8 == 1 ? 56 : 45) : (n % 8 == 2 ? 44 : 55));
        auto enter = make_enter_order_command(n, token.data(), bid ? 'B' : 'S', 10, price, ORDER_TYPE::LIMIT);
        enter.firmId = static_cast<FirmId>(bid ? 1 + n % 32 : 33 + n % 32);
        LOB.submit_order(enter);
        if (n > 8) { // cancel an older order by token, often one already filled (a no-op then)
            const auto old = numbered_token("CHN", n - 8);
            auto cancel = make_cancel_order_command(static_cast<TraceId>(n), INVALID_ORDER_ID, old.data());
            LOB.submit_order(cancel);
        }
        if (n % 4096 == 0) {
            ASSERT_EQ(LOB.live_orders().size(), static_cast<size_t>(LOB.get_resting_bids() + LOB.get_resting_asks())) << "at order " << n;
            events.clear();
            traces.clear();
        }
    }
    EXPECT_LE(LOB.live_orders().size(), size_t(16));
    EXPECT_EQ(LiveOrderIndex::DEFAULT_MIN_BUCKETS, LOB.live_orders().bucketCount());
    EXPECT_EQ(0u, LOB.live_orders().resizes());
}

// A deep book grows the index past its smallest size, and everything in it can still be found and
// canceled by token while it resizes. Once the book empties, idle time shrinks the index back.
TEST_F(MatchingEngineTest, EveryRestingOrderStaysReachableWhileTheIndexGrowsAndShrinks) {
    constexpr uint64_t DEPTH = 40'000; // several times what the smallest table holds
    for (uint64_t n = 1; n <= DEPTH; ++n) {
        const auto token = numbered_token("DEP", n);
        const bool bid = (n & 1) != 0;
        auto enter = make_enter_order_command(n, token.data(), bid ? 'B' : 'S', 5, static_cast<Price>(bid ? 1 + n % 40 : 60 + n % 40), ORDER_TYPE::LIMIT);
        LOB.submit_order(enter);
    }
    ASSERT_EQ(static_cast<size_t>(DEPTH), LOB.live_orders().size());
    EXPECT_GT(LOB.live_orders().resizes(), 0u);
    EXPECT_GT(LOB.live_orders().bucketCount(), LiveOrderIndex::DEFAULT_MIN_BUCKETS);
    events.clear();
    traces.clear();

    // Cancel in an order unrelated to entry, so lookups land in both tables while a shrink is under way.
    for (uint64_t k = 0; k < DEPTH; ++k) {
        const uint64_t n = 1 + (k * 7919) % DEPTH; // 7919 is prime and does not divide DEPTH: a permutation
        const auto token = numbered_token("DEP", n);
        auto cancel = make_cancel_order_command(static_cast<TraceId>(k), INVALID_ORDER_ID, token.data());
        LOB.submit_order(cancel);
        ASSERT_EQ(size_t(1), events.size()) << "order " << n << " was not found by its token";
        ASSERT_EQ(OrderEventType::CANCELED, events[0].type);
        ASSERT_EQ(OrderId(n), events[0].order_id);
        events.clear();
        if (k % 3 == 0) LOB.on_idle();
    }
    EXPECT_EQ(size_t(0), LOB.live_orders().size());
    EXPECT_EQ(Quantity(0), LOB.get_bid_quantity());
    EXPECT_EQ(Quantity(0), LOB.get_ask_quantity());
    for (int i = 0; i < 100'000 && LOB.live_orders().resizing(); ++i) LOB.on_idle();
    EXPECT_FALSE(LOB.live_orders().resizing());
    EXPECT_EQ(0u, LOB.live_orders().forced_finishes());
}

// A client that reuses the token of a live order moves the token to the new order, as the gateway's
// table did before: a cancel by that token reaches the newer order, and the older one, now unreachable by
// token, still trades and leaves the book cleanly when it fills.
TEST_F(MatchingEngineTest, ReusedTokenMovesToTheNewerOrder) {
    auto first = make_enter_order_command(1, "REUSED-TOKEN1", 'B', 10, 40, ORDER_TYPE::LIMIT);
    first.firmId = FIRM_A;
    LOB.submit_order(first);
    auto second = make_enter_order_command(2, "REUSED-TOKEN1", 'B', 10, 45, ORDER_TYPE::LIMIT);
    second.firmId = FIRM_A;
    LOB.submit_order(second);
    EXPECT_EQ(size_t(1), LOB.live_orders().size()) << "one token, one entry";
    events.clear();

    auto cancel = make_cancel_order_command(3, INVALID_ORDER_ID, "REUSED-TOKEN1");
    LOB.submit_order(cancel);
    ASSERT_EQ(size_t(1), events.size());
    EXPECT_EQ(OrderId(2), events[0].order_id) << "the cancel reaches the newer order";
    EXPECT_EQ(Price(40), LOB.get_best_bid()) << "the older order still rests";
    events.clear();

    LOB.submit_order(cancel);
    EXPECT_TRUE(events.empty()) << "the older order can no longer be found by the token";

    Order seller(4, FIRM_B, SIDE::ASK, ORDER_TYPE::LIMIT, 40, 10);
    LOB.submit_order(seller);
    EXPECT_EQ(Quantity(0), LOB.get_bid_quantity()) << "the older order still trades";
    EXPECT_EQ(size_t(0), LOB.live_orders().size());
}

// Replicas that applied the same commands must hold the same book, and the digest is how that is checked:
// it covers every resting order in priority order, so it must match for the same input and move for any
// difference, including which of two orders at one price arrived first.
TEST_F(MatchingEngineTest, StateDigestMatchesForTheSameOrdersAndMovesForAnyDifference) {
    std::vector<OrderEvent> otherEvents;
    std::vector<OrderTrace> otherTraces;
    TestingPolicy<OrderEvent> otherPolicy{ otherEvents, otherTraces };
    OrderBook<TestingPolicy<OrderEvent>> other{ otherPolicy };
    EXPECT_EQ(LOB.state_digest(), other.state_digest()) << "two empty books";

    for (OrderId id = 1; id <= 20; ++id) {
        const SIDE side = id % 2 ? SIDE::BID : SIDE::ASK;
        const Price price = side == SIDE::BID ? Price(40 + id % 5) : Price(60 - id % 5);
        Order a(id, FIRM_A + id, side, ORDER_TYPE::LIMIT, price, static_cast<Quantity>(10 + id));
        Order b = a;
        LOB.submit_order(a);
        other.submit_order(b);
    }
    EXPECT_EQ(LOB.state_digest(), other.state_digest());

    Order extra(21, FIRM_A, SIDE::BID, ORDER_TYPE::LIMIT, 41, 5);
    LOB.submit_order(extra);
    EXPECT_NE(LOB.state_digest(), other.state_digest()) << "one extra resting order";
    Order sameExtra(21, FIRM_A, SIDE::BID, ORDER_TYPE::LIMIT, 41, 5);
    other.submit_order(sameExtra);
    EXPECT_EQ(LOB.state_digest(), other.state_digest());

    std::vector<OrderEvent> firstEvents, secondEvents;
    std::vector<OrderTrace> firstTraces, secondTraces;
    TestingPolicy<OrderEvent> firstPolicy{ firstEvents, firstTraces };
    TestingPolicy<OrderEvent> secondPolicy{ secondEvents, secondTraces };
    OrderBook<TestingPolicy<OrderEvent>> first{ firstPolicy };
    OrderBook<TestingPolicy<OrderEvent>> second{ secondPolicy };
    Order x1(1, FIRM_A, SIDE::BID, ORDER_TYPE::LIMIT, 50, 10), y1(2, FIRM_B, SIDE::BID, ORDER_TYPE::LIMIT, 50, 10);
    Order x2 = x1, y2 = y1;
    first.submit_order(x1);
    first.submit_order(y1);
    second.submit_order(y2);
    second.submit_order(x2);
    EXPECT_NE(first.state_digest(), second.state_digest()) << "the same two orders in the other arrival order";
}

// A side holds BOOK_POOL_SIZE resting orders. The order after that must not throw out of the matching
// thread: it is rejected, and only the part that would have rested.
TEST_F(MatchingEngineTest, FullBookSideRejectsWhatCannotRestInsteadOfThrowing) {
    for (OrderId id = 1; id <= BOOK_POOL_SIZE; ++id) {
        Order bid(id, FIRM_A, SIDE::BID, ORDER_TYPE::LIMIT, 50, 1);
        LOB.submit_order(bid);
    }
    ASSERT_EQ(Quantity(BOOK_POOL_SIZE), LOB.get_bid_quantity());
    events.clear();
    traces.clear();

    Order overflow(BOOK_POOL_SIZE + 1, FIRM_A, SIDE::BID, ORDER_TYPE::LIMIT, 50, 7);
    ASSERT_NO_THROW(LOB.submit_order(overflow));
    ASSERT_EQ(size_t(1), events.size());
    EXPECT_EQ(OrderEventType::REJECTED, events[0].type);
    EXPECT_EQ(RejectReason::BOOK_FULL, events[0].reject_reason);
    EXPECT_EQ(Quantity(7), events[0].quantity);
    EXPECT_EQ(Quantity(BOOK_POOL_SIZE), LOB.get_bid_quantity()) << "the rejected order must not rest";
    EXPECT_EQ(size_t(1), traces.size());

    // The other side is unaffected, and a bid that trades first keeps its fills: only the rest is rejected.
    Order restingAsk(BOOK_POOL_SIZE + 2, FIRM_B, SIDE::ASK, ORDER_TYPE::LIMIT, 60, 10);
    LOB.submit_order(restingAsk);
    EXPECT_EQ(Quantity(10), LOB.get_ask_quantity());
    events.clear();
    traces.clear();

    Order partlyFilled(BOOK_POOL_SIZE + 3, FIRM_A, SIDE::BID, ORDER_TYPE::LIMIT, 60, 25);
    ASSERT_NO_THROW(LOB.submit_order(partlyFilled));
    ASSERT_FALSE(events.empty());
    EXPECT_EQ(OrderEventType::REJECTED, events.back().type);
    EXPECT_EQ(RejectReason::BOOK_FULL, events.back().reject_reason);
    EXPECT_EQ(Quantity(15), events.back().quantity) << "only the 15 that could not trade or rest";
    EXPECT_EQ(size_t(2), events.size() - 1) << "the two legs of the 10-share trade stand";
    EXPECT_EQ(Quantity(0), LOB.get_ask_quantity());
    EXPECT_EQ(Quantity(BOOK_POOL_SIZE), LOB.get_bid_quantity());
    events.clear();

    // Cancelling one frees a slot, and the next bid rests again.
    Order cancel(1, FIRM_A, SIDE::BID, ORDER_TYPE::CANCEL, 0, 0);
    LOB.submit_order(cancel);
    events.clear();
    Order again(BOOK_POOL_SIZE + 4, FIRM_A, SIDE::BID, ORDER_TYPE::LIMIT, 50, 3);
    LOB.submit_order(again);
    ASSERT_EQ(size_t(1), events.size());
    EXPECT_EQ(OrderEventType::ACCEPTED, events[0].type);
    EXPECT_EQ(Quantity(BOOK_POOL_SIZE - 1 + 3), LOB.get_bid_quantity());
}

// =====================================================================
// CANCEL_ORDER (via OuchOrderCommand) — the CANCEL tests earlier in this
// file exercise OrderBook::cancel semantics through the Order-based
// submit_order(Order&) overload; these instead go through
// submit_order(OuchOrderCommand&) with CommandType::CANCEL_ORDER, the actual
// path a wire CANCEL_ORDER takes (create_order_from_command's CANCEL branch,
// plus the cancel command's own trace completing separately from the
// canceled order's trace, per submit_order's comment on that split).
// =====================================================================

TEST_F(MatchingEngineTest, CancelOrderCommandResolvesTokenAndCancelsRestingOrder) {
    auto enter = make_enter_order_command(1, "CXL-ORIG00001", 'B', 100, 50, ORDER_TYPE::LIMIT);
    enter.firmId = FIRM_A; // make_enter_order_command leaves firmId at its 0 default otherwise
    LOB.submit_order(enter);
    ASSERT_EQ(Price(50), LOB.get_best_bid());

    events.clear();
    traces.clear();

    auto cancel = make_cancel_order_command(2, 1, "CXL-ORIG00001");
    LOB.submit_order(cancel);

    ASSERT_EQ(size_t(1), events.size());
    EXPECT_EQ(OrderEventType::CANCELED, events[0].type);
    EXPECT_EQ(OrderId(1), events[0].order_id);
    EXPECT_EQ(FIRM_A, events[0].firm_id);
    EXPECT_EQ(Price(50), events[0].price);
    EXPECT_EQ(Quantity(100), events[0].quantity);
    EXPECT_EQ(Quantity(0), events[0].leaves_quantity);
    EXPECT_EQ(Price(INVALID_PRICE), LOB.get_best_bid());
    EXPECT_EQ(Quantity(0), LOB.get_bid_quantity());
    // Two completions: the target order's own trace (left open since it
    // rested on ENTER, and only completes now on eviction) plus the cancel
    // command's own trace (ingress -> engine_pop -> match_done for the
    // cancel operation itself) — see submit_order(OuchOrderCommand&)'s
    // comment on why CANCEL_ORDER completes both rather than just one.
    EXPECT_EQ(size_t(2), traces.size());
}

TEST_F(MatchingEngineTest, CancelOrderCommandWithUnknownTokenIsASafeNoOp) {
    auto cancel = make_cancel_order_command(1, OrderId(INVALID_ORDER_ID), "CXL-GHOST0001");
    EXPECT_NO_THROW(LOB.submit_order(cancel));
    EXPECT_TRUE(events.empty());
    EXPECT_EQ(size_t(1), traces.size())
        << "the cancel command's own trace still completes even when no target order was found";
}

// =====================================================================
// CommandType::INVALID — OuchProtocolHandler already decided a well-formed
// frame's content can't become a real order (unknown symbol, unrecognized
// order-type byte); OrderBook just rejects it through the normal pipeline
// without ever touching the book. See OuchProtocolHandler.cpp's error
// policy and NetworkIngressPipelineTest's wire-level coverage of this.
// =====================================================================

TEST_F(MatchingEngineTest, InvalidCommandIsRejectedWithoutTouchingTheBook) {
    OuchOrderCommand cmd{};
    cmd.trace_id = 1;
    cmd.type = CommandType::INVALID;
    cmd.invalidReason = RejectReason::UNKNOWN_SYMBOL;
    cmd.buySellIndicator = 'B';
    cmd.price = 40;
    cmd.shares = 50;

    LOB.submit_order(cmd);

    ASSERT_EQ(size_t(1), events.size());
    EXPECT_EQ(OrderEventType::REJECTED, events[0].type);
    EXPECT_EQ(RejectReason::UNKNOWN_SYMBOL, events[0].reject_reason);
    EXPECT_EQ(SIDE::BID, events[0].side);
    EXPECT_EQ(Price(40), events[0].price);
    EXPECT_EQ(Quantity(50), events[0].quantity);
    EXPECT_EQ(Price(INVALID_PRICE), LOB.get_best_bid()) << "an INVALID command must never touch the book";
    EXPECT_EQ(size_t(1), traces.size());
}

// =====================================================================
// Self-trade prevention
// =====================================================================

TEST_F(MatchingEngineTest, SameFirmLimitOrdersProduceRejectReasonAndDoNotTouchEitherOrder) {
    Order ask(1, FIRM_A, SIDE::ASK, ORDER_TYPE::LIMIT, 50, 100);
    LOB.submit_order(ask);

    events.clear();

    Order bid(2, FIRM_A, SIDE::BID, ORDER_TYPE::LIMIT, 50, 100);
    LOB.submit_order(bid);

    ASSERT_FALSE(events.empty());
    EXPECT_EQ(events.back().reject_reason, RejectReason::SELF_TRADING_PREVENTION);

    EXPECT_EQ(Price(50), LOB.get_best_ask());
    EXPECT_EQ(Quantity(100), LOB.get_ask_quantity());
    EXPECT_EQ(Price(INVALID_PRICE), LOB.get_best_bid());
    EXPECT_EQ(Quantity(0), LOB.get_bid_quantity());
}

TEST_F(MatchingEngineTest, DifferentFirmsStillTradeNormally) {
    Order ask(1, FIRM_A, SIDE::ASK, ORDER_TYPE::LIMIT, 50, 100);
    LOB.submit_order(ask);

    events.clear();

    Order bid(2, FIRM_B, SIDE::BID, ORDER_TYPE::LIMIT, 50, 100);
    LOB.submit_order(bid);

    std::vector<OrderEvent> fills;
    for (const auto& ev : events) {
        if (ev.type == OrderEventType::EXECUTED) {
            fills.push_back(ev);
        }
    }

    ASSERT_EQ(size_t(2), fills.size());
    EXPECT_EQ(ask.get_id(), fills[0].order_id);
    EXPECT_EQ(FIRM_A, fills[0].firm_id);
    EXPECT_EQ(bid.get_id(), fills[1].order_id);
    EXPECT_EQ(FIRM_B, fills[1].firm_id);
}

TEST_F(MatchingEngineTest, EarlierFillsAgainstOtherFirmsStillFireBeforeHittingOwnOrder) {
    Order otherFirmAsk(1, FIRM_B, SIDE::ASK, ORDER_TYPE::LIMIT, 50, 40);
    Order ownFirmAsk(2, FIRM_A, SIDE::ASK, ORDER_TYPE::LIMIT, 50, 60);
    LOB.submit_order(otherFirmAsk);
    LOB.submit_order(ownFirmAsk);

    events.clear();

    Order bid(3, FIRM_A, SIDE::BID, ORDER_TYPE::LIMIT, 50, 100);
    LOB.submit_order(bid);

    std::vector<OrderEvent> fills;
    for (const auto& ev : events) {
        if (ev.type == OrderEventType::EXECUTED) {
            fills.push_back(ev);
        }
    }

    ASSERT_GE(fills.size(), size_t(1));
    EXPECT_EQ(otherFirmAsk.get_id(), fills[0].order_id);
    EXPECT_EQ(Quantity(40), fills[0].quantity);

    EXPECT_EQ(events.back().reject_reason, RejectReason::SELF_TRADING_PREVENTION);

    EXPECT_EQ(Quantity(60), LOB.get_ask_quantity());
    EXPECT_EQ(Quantity(0), LOB.get_bid_quantity());
}

TEST_F(MatchingEngineTest, SameFirmFillOrKillDoesNotSelfMatchWhenItsTheOnlyLiquidity) {
    Order ask(1, FIRM_A, SIDE::ASK, ORDER_TYPE::LIMIT, 50, 100);
    LOB.submit_order(ask);

    events.clear();

    Order fokBid(2, FIRM_A, SIDE::BID, ORDER_TYPE::FILL_OR_KILL, 50, 100);
    LOB.submit_order(fokBid);

    ASSERT_FALSE(events.empty());
    EXPECT_EQ(events.back().reject_reason, RejectReason::INSUFFICIENT_LIQUIDITY);
    EXPECT_EQ(Quantity(100), LOB.get_ask_quantity());
}

TEST_F(MatchingEngineTest, SameFirmMarketOrderDoesNotSelfMatch) {
    Order ask(1, FIRM_A, SIDE::ASK, ORDER_TYPE::LIMIT, 50, 100);
    LOB.submit_order(ask);

    events.clear();

    Order mktBid(2, FIRM_A, SIDE::BID, ORDER_TYPE::MARKET, 0, 100);
    LOB.submit_order(mktBid);

    ASSERT_FALSE(events.empty());
    EXPECT_EQ(events.back().reject_reason, RejectReason::SELF_TRADING_PREVENTION);
    EXPECT_EQ(Quantity(100), LOB.get_ask_quantity());
}

TEST_F(MatchingEngineTest, FillOrKillPreflightStopsAtOwnFirmAndKillsWithNoFill) {
    Order otherFirmAsk(1, FIRM_B, SIDE::ASK, ORDER_TYPE::LIMIT, 50, 40);
    Order ownFirmAsk(2, FIRM_A, SIDE::ASK, ORDER_TYPE::LIMIT, 50, 60);
    LOB.submit_order(otherFirmAsk);
    LOB.submit_order(ownFirmAsk);

    events.clear();

    // 100 is only reachable by trading through FIRM_A's own resting ask (only
    // 40 of it is genuinely available), so the FOK must die without filling
    // even the 40 that would have been legal.
    Order fokBid(3, FIRM_A, SIDE::BID, ORDER_TYPE::FILL_OR_KILL, 55, 100);
    LOB.submit_order(fokBid);

    ASSERT_FALSE(events.empty());
    EXPECT_EQ(events.back().reject_reason, RejectReason::INSUFFICIENT_LIQUIDITY);
    for (const auto& ev : events) {
        EXPECT_NE(OrderEventType::EXECUTED, ev.type) << "a killed FOK must not partially fill";
    }
    EXPECT_EQ(Quantity(100), LOB.get_ask_quantity());
    EXPECT_EQ(Quantity(0), LOB.get_bid_quantity());
}

// =====================================================================
// Telemetry trace completion for orders that never rest
// =====================================================================
// OrderTrace doesn't carry an identifying id once copied out of the arena
// (see g_telemetry_arena), so these assert on traces.size() — how many
// completions happened — rather than which specific order each entry
// belongs to.

TEST_F(MatchingEngineTest, TakerFullFillCompletesItsOwnTraceNotJustTheMakers) {
    Order restingAsk(1, FIRM_A, SIDE::ASK, ORDER_TYPE::LIMIT, 50, 100);
    LOB.submit_order(restingAsk);
    EXPECT_EQ(size_t(0), traces.size()) << "a resting order's trace stays open until it's evicted";

    Order takerBid(2, FIRM_B, SIDE::BID, ORDER_TYPE::LIMIT, 50, 100);
    LOB.submit_order(takerBid);

    // The maker's eviction completes one trace; the taker crossed and fully
    // filled without ever resting, so nothing else would ever complete its
    // own trace and the book must complete it directly.
    EXPECT_EQ(size_t(2), traces.size())
        << "both the fully-filled maker (evicted) and the fully-filled taker (never rested) should complete a trace";
}

TEST_F(MatchingEngineTest, SelfTradePreventionRejectCompletesItsOwnTrace) {
    Order restingAsk(1, FIRM_A, SIDE::ASK, ORDER_TYPE::LIMIT, 50, 100);
    LOB.submit_order(restingAsk);
    EXPECT_EQ(size_t(0), traces.size());

    // Same firm as the resting order — self-trade prevention rejects this
    // one rather than matching it. The resting order is untouched (stays
    // resting, no completion for it), but the rejected aggressor's own
    // trace has no later cancel/eviction to complete it either.
    Order aggressorBid(2, FIRM_A, SIDE::BID, ORDER_TYPE::LIMIT, 50, 100);
    LOB.submit_order(aggressorBid);

    ASSERT_FALSE(events.empty());
    EXPECT_EQ(events.back().reject_reason, RejectReason::SELF_TRADING_PREVENTION);
    EXPECT_EQ(size_t(1), traces.size())
        << "the rejected aggressor's trace should be completed even though it was never inserted";
}

TEST_F(MatchingEngineTest, ImmediateOrCancelWithNoLiquidityCompletesItsOwnTrace) {
    // No resting liquidity at all — the IOC matches nothing and its entire
    // quantity is canceled. IOC never rests by design, so nothing else would
    // ever complete its trace and the book must complete it directly.
    Order iocBid(1, FIRM_A, SIDE::BID, ORDER_TYPE::IMMEDIATE_OR_CANCEL, 50, 100);
    LOB.submit_order(iocBid);

    ASSERT_FALSE(events.empty());
    EXPECT_EQ(OrderEventType::CANCELED, events.back().type);
    EXPECT_EQ(size_t(1), traces.size());
}

// Every Order built directly in these tests has m_telemetry_idx == 0, so they
// all share g_telemetry_arena slot 0, and completing a trace doesn't reset it —
// counters accumulate across tests. Snapshot before, assert on the delta.
// Two levels / three resting orders makes the two LobExtSlot counters differ
// (2 vs 3), so a swapped or mis-indexed slot is caught too.
TEST_F(MatchingEngineTest, CrossingOrderBumpsLobExtCountersPerLevelAndPerRestingOrder) {
    Order ask1(1, FIRM_A, SIDE::ASK, ORDER_TYPE::LIMIT, 50, 60);
    Order ask2(2, FIRM_C, SIDE::ASK, ORDER_TYPE::LIMIT, 50, 60);
    Order ask3(3, FIRM_A, SIDE::ASK, ORDER_TYPE::LIMIT, 51, 60);
    LOB.submit_order(ask1);
    LOB.submit_order(ask2);
    LOB.submit_order(ask3);

    constexpr auto kPriceLevels = static_cast<size_t>(LobExtSlot::PriceLevelsTouched);
    constexpr auto kRestingOrders = static_cast<size_t>(LobExtSlot::RestingOrdersTouched);
    OrderTrace& trace = g_telemetry_arena[trace_index(0)];
    const auto levelsBefore = trace.ext_counters[kPriceLevels];
    const auto ordersBefore = trace.ext_counters[kRestingOrders];

    // Consumes both orders at 50 and 10 of the order at 51.
    Order bid(4, FIRM_B, SIDE::BID, ORDER_TYPE::LIMIT, 51, 130);
    LOB.submit_order(bid);

    EXPECT_EQ(2, trace.ext_counters[kPriceLevels] - levelsBefore) << "walked the level at 50 and the level at 51";
    EXPECT_EQ(3, trace.ext_counters[kRestingOrders] - ordersBefore) << "touched ask1, ask2 and ask3";
}

// =====================================================================
// Spread / quantity helpers
// =====================================================================

TEST_F(MatchingEngineTest, SpreadIsInvalidPriceWhenAskSideIsEmpty) {
    Order bid(1, FIRM_A, SIDE::BID, ORDER_TYPE::LIMIT, 50, 100);
    LOB.submit_order(bid);
    EXPECT_EQ(Price(INVALID_PRICE), LOB.get_bid_ask_spread());
}

TEST_F(MatchingEngineTest, SpreadIsInvalidPriceWhenBidSideIsEmpty) {
    Order ask(1, FIRM_A, SIDE::ASK, ORDER_TYPE::LIMIT, 50, 100);
    LOB.submit_order(ask);
    EXPECT_EQ(Price(INVALID_PRICE), LOB.get_bid_ask_spread());
}

TEST_F(MatchingEngineTest, ComputesPositiveSpreadWithBothSidesResting) {
    Order ask(1, FIRM_A, SIDE::ASK, ORDER_TYPE::LIMIT, 60, 100);
    Order bid(2, FIRM_B, SIDE::BID, ORDER_TYPE::LIMIT, 45, 100);
    LOB.submit_order(ask);
    LOB.submit_order(bid);
    EXPECT_EQ(Price(15), LOB.get_bid_ask_spread());
}

TEST_F(MatchingEngineTest, GenuineRestingBidAtPriceZeroIsNotTreatedAsAnEmptyBook) {
    Order ask(1, FIRM_A, SIDE::ASK, ORDER_TYPE::LIMIT, 10, 100);
    Order bid(2, FIRM_B, SIDE::BID, ORDER_TYPE::LIMIT, 0, 100);
    LOB.submit_order(ask);
    LOB.submit_order(bid);

    ASSERT_EQ(Price(0), LOB.get_best_bid());
    EXPECT_EQ(Price(10), LOB.get_bid_ask_spread());
}

// =====================================================================
// Generated match_id / sequence_number assertions
// =====================================================================

TEST_F(MatchingEngineTest, BothLegsOfOneFillShareTheSameMatchId) {
    Order ask(1, FIRM_A, SIDE::ASK, ORDER_TYPE::LIMIT, 50, 100);
    LOB.submit_order(ask);

    events.clear();

    Order bid(2, FIRM_B, SIDE::BID, ORDER_TYPE::LIMIT, 50, 100);
    LOB.submit_order(bid);

    std::vector<OrderEvent> fills;
    for (const auto& ev : events) {
        if (ev.type == OrderEventType::EXECUTED) {
            fills.push_back(ev);
        }
    }

    ASSERT_EQ(size_t(2), fills.size());
    EXPECT_EQ(fills[0].match_id, fills[1].match_id);
    EXPECT_NE(fills[0].match_id, 0);
}

TEST_F(MatchingEngineTest, DifferentTradesGetDifferentMatchIds) {
    Order ask1(1, FIRM_A, SIDE::ASK, ORDER_TYPE::LIMIT, 50, 50);
    Order bid1(2, FIRM_B, SIDE::BID, ORDER_TYPE::LIMIT, 50, 50);
    Order ask2(3, FIRM_A, SIDE::ASK, ORDER_TYPE::LIMIT, 60, 50);
    Order bid2(4, FIRM_B, SIDE::BID, ORDER_TYPE::LIMIT, 60, 50);

    LOB.submit_order(ask1);
    LOB.submit_order(bid1); // trade 1
    LOB.submit_order(ask2);
    LOB.submit_order(bid2); // trade 2

    std::vector<OrderEvent> fills;
    for (const auto& ev : events) {
        if (ev.type == OrderEventType::EXECUTED) {
            fills.push_back(ev);
        }
    }

    ASSERT_EQ(size_t(4), fills.size());
    EXPECT_NE(fills[0].match_id, fills[2].match_id);
}

TEST_F(MatchingEngineTest, SequenceNumbersAreMonotonicallyIncreasing) {
    Order bid1(1, FIRM_A, SIDE::BID, ORDER_TYPE::LIMIT, 50, 10);
    Order bid2(2, FIRM_A, SIDE::BID, ORDER_TYPE::LIMIT, 49, 10);
    LOB.submit_order(bid1);
    LOB.submit_order(bid2);

    ASSERT_GE(events.size(), size_t(2));
    for (size_t i = 1; i < events.size(); ++i) {
        EXPECT_GT(events[i].sequence_number, events[i - 1].sequence_number);
    }
}

// =====================================================================
// NetworkGateway / MulticastIngressReceiver end-to-end ingress pipeline
// =====================================================================

namespace {

// Any timeInForce value other than the two real OUCH sentinels
// OuchProtocolHandler maps (0 = IOC, 99998 = "Market Hours"/GTD) falls
// through to a plain LIMIT order — see OuchProtocolHandler.cpp. Used below
// as the default so call sites that don't care about order-type selection
// are unaffected by it.
constexpr uint32_t TIF_PLAIN_LIMIT = 1;

// Builds a real, byte-accurate NASDAQ OUCH 4.2 OUCHEnterOrder ('O') frame
// (see OUCH.hpp), wrapped in this project's own [2B BE payloadLen] envelope.
// `price` here is in whole cents (this exchange's own Price domain,
// 0-100) for the caller's convenience; internally it's converted to OUCH's
// real fixed-point wire convention (dollars * 10000) the same way
// OuchProtocolHandler decodes it back — see decodePrice() there. firmId
// defaults to 0 so existing call sites (which predate firmId and implicitly
// rely on every OUCH order sharing the same firm) don't need to change;
// pass distinct firmIds to exercise cross-firm matching instead of tripping
// self-trade prevention.
std::vector<char> BuildOuchEnterOrderFrame(const char orderToken[14], char buySellIndicator,
    uint32_t shares, const char symbol[8], uint32_t price, uint32_t timeInForce = TIF_PLAIN_LIMIT,
    uint32_t firmId = 0) {
    constexpr uint16_t payloadLen = static_cast<uint16_t>(sizeof(OUCHEnterOrder));
    uint32_t wirePrice = price * 100; // cents -> OUCH's dollars*10000 fixed point

    std::vector<char> frame(2 + payloadLen, '\0');
    size_t off = 0;
    frame[off++] = static_cast<char>((payloadLen >> 8) & 0xFF);
    frame[off++] = static_cast<char>(payloadLen & 0xFF);
    frame[off++] = 'O';
    std::memcpy(frame.data() + off, orderToken, 14); off += 14;
    frame[off++] = buySellIndicator;
    frame[off++] = static_cast<char>((shares >> 24) & 0xFF);
    frame[off++] = static_cast<char>((shares >> 16) & 0xFF);
    frame[off++] = static_cast<char>((shares >> 8) & 0xFF);
    frame[off++] = static_cast<char>(shares & 0xFF);
    std::memcpy(frame.data() + off, symbol, 8); off += 8;
    frame[off++] = static_cast<char>((wirePrice >> 24) & 0xFF);
    frame[off++] = static_cast<char>((wirePrice >> 16) & 0xFF);
    frame[off++] = static_cast<char>((wirePrice >> 8) & 0xFF);
    frame[off++] = static_cast<char>(wirePrice & 0xFF);
    frame[off++] = static_cast<char>((timeInForce >> 24) & 0xFF);
    frame[off++] = static_cast<char>((timeInForce >> 16) & 0xFF);
    frame[off++] = static_cast<char>((timeInForce >> 8) & 0xFF);
    frame[off++] = static_cast<char>(timeInForce & 0xFF);
    frame[off++] = static_cast<char>((firmId >> 24) & 0xFF);
    frame[off++] = static_cast<char>((firmId >> 16) & 0xFF);
    frame[off++] = static_cast<char>((firmId >> 8) & 0xFF);
    frame[off++] = static_cast<char>(firmId & 0xFF);
    // display / capacity / intermarketSweep / minimumQuantity / crossType /
    // customerType: real OUCH fields OuchProtocolHandler parses but doesn't
    // act on yet (see its ENTER_ORDER case) — neutral placeholder values.
    frame[off++] = 'N'; // display
    frame[off++] = 'O'; // capacity
    frame[off++] = 'N'; // intermarketSweep
    frame[off++] = 0; frame[off++] = 0; frame[off++] = 0; frame[off++] = 0; // minimumQuantity
    frame[off++] = 'N'; // crossType
    frame[off++] = ' '; // customerType
    return frame;
}

// Builds a real, byte-accurate OUCHReplaceOrder ('U') frame (see OUCH.hpp).
// Two tokens, not one reused — see OuchProtocolHandler.cpp's REPLACE_ORDER
// case. `price` is in whole cents, same convention as BuildOuchEnterOrderFrame.
std::vector<char> BuildOuchReplaceOrderFrame(const char existingToken[14], const char newToken[14],
    uint32_t shares, uint32_t price) {
    constexpr uint16_t payloadLen = static_cast<uint16_t>(sizeof(OUCHReplaceOrder));
    uint32_t wirePrice = price * 100;

    std::vector<char> frame(2 + payloadLen, '\0');
    size_t off = 0;
    frame[off++] = static_cast<char>((payloadLen >> 8) & 0xFF);
    frame[off++] = static_cast<char>(payloadLen & 0xFF);
    frame[off++] = 'U';
    std::memcpy(frame.data() + off, existingToken, 14); off += 14;
    std::memcpy(frame.data() + off, newToken, 14); off += 14;
    frame[off++] = static_cast<char>((shares >> 24) & 0xFF);
    frame[off++] = static_cast<char>((shares >> 16) & 0xFF);
    frame[off++] = static_cast<char>((shares >> 8) & 0xFF);
    frame[off++] = static_cast<char>(shares & 0xFF);
    frame[off++] = static_cast<char>((wirePrice >> 24) & 0xFF);
    frame[off++] = static_cast<char>((wirePrice >> 16) & 0xFF);
    frame[off++] = static_cast<char>((wirePrice >> 8) & 0xFF);
    frame[off++] = static_cast<char>(wirePrice & 0xFF);
    // timeInForce / display / intermarketSweep / minimumQuantity: real OUCH
    // fields OuchProtocolHandler parses but discards for REPLACE_ORDER (the
    // resulting order keeps its existing type) — left zero/neutral.
    frame[off++] = 0; frame[off++] = 0; frame[off++] = 0; frame[off++] = 0; // timeInForce
    frame[off++] = 'N'; // display
    frame[off++] = 'N'; // intermarketSweep
    frame[off++] = 0; frame[off++] = 0; frame[off++] = 0; frame[off++] = 0; // minimumQuantity
    return frame;
}

// Builds a real, byte-accurate OUCHCancelOrder ('X') frame (see OUCH.hpp) —
// already identical to this project's original custom layout, unchanged.
std::vector<char> BuildOuchCancelOrderFrame(const char orderToken[14], uint32_t shares) {
    constexpr uint16_t payloadLen = static_cast<uint16_t>(sizeof(OUCHCancelOrder));

    std::vector<char> frame(2 + payloadLen);
    size_t off = 0;
    frame[off++] = static_cast<char>((payloadLen >> 8) & 0xFF);
    frame[off++] = static_cast<char>(payloadLen & 0xFF);
    frame[off++] = 'X';
    std::memcpy(frame.data() + off, orderToken, 14); off += 14;
    frame[off++] = static_cast<char>((shares >> 24) & 0xFF);
    frame[off++] = static_cast<char>((shares >> 16) & 0xFF);
    frame[off++] = static_cast<char>((shares >> 8) & 0xFF);
    frame[off++] = static_cast<char>(shares & 0xFF);
    return frame;
}

// Busy-polls try_pop until an item is available or the timeout elapses.
// Returns false (rather than hanging) if nothing arrives in time.
template <typename TCommand, size_t Capacity>
bool WaitForPop(SPSCQueue<TCommand, Capacity>& queue, TCommand& out,
    std::chrono::milliseconds timeout = std::chrono::seconds(2)) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
        if (queue.try_pop(out)) return true;
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    return false;
}

} // namespace

TEST(NetworkIngressPipelineTest, GatewayToReceiverDeliversParsedOrderOverLoopback) {
    SymbolRegistry registry;
    uint16_t expectedStockLocate = registry.registerSymbol("TEST");
    OuchProtocolHandler handler(registry);

    NetworkConfig config;
    config.ingressListenPort = 15101;
    config.multicastIp = "239.255.0.1";
    config.multicastPort = 25101;

    NetworkGateway<OuchProtocolHandler, OuchOrderCommand> gateway(
        handler, config, "/tmp/eceo_test_seq_store_gw.dat", 1024);
    gateway.start();

    SPSCQueue<OuchOrderCommand> inboundQueue;
    MulticastIngressReceiver<OuchOrderCommand> receiver(inboundQueue, config);
    receiver.start();

    // Give the listen socket / multicast group join a moment to complete.
    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    int clientFd = socket(AF_INET, SOCK_STREAM, 0);
    ASSERT_GE(clientFd, 0);
    sockaddr_in serverAddr{};
    serverAddr.sin_family = AF_INET;
    serverAddr.sin_port = htons(config.ingressListenPort);
    inet_pton(AF_INET, "127.0.0.1", &serverAddr.sin_addr);
    ASSERT_EQ(0, connect(clientFd, (sockaddr*)&serverAddr, sizeof(serverAddr)));

    const char orderToken[14] = "TESTTOKEN0001";
    const char symbol[8] = { 'T', 'E', 'S', 'T', ' ', ' ', ' ', ' ' };
    auto frame = BuildOuchEnterOrderFrame(orderToken, 'B', 100, symbol, 42, TIF_PLAIN_LIMIT, 7);
    ASSERT_EQ(static_cast<ssize_t>(frame.size()),
        send(clientFd, frame.data(), frame.size(), 0));
    close(clientFd);

    OuchOrderCommand received{};
    ASSERT_TRUE(WaitForPop(inboundQueue, received))
        << "Order never arrived at MulticastIngressReceiver's queue";

    EXPECT_EQ(CommandType::ENTER_ORDER, received.type);
    EXPECT_EQ('B', received.buySellIndicator);
    EXPECT_EQ(Quantity(100), received.shares);
    EXPECT_EQ(Price(42), received.price);
    EXPECT_EQ(expectedStockLocate, received.stockLocate);
    EXPECT_EQ(FirmId(7), received.firmId);
    EXPECT_EQ(0, std::memcmp(orderToken, received.orderToken, 14));

    receiver.stop();
    gateway.stop();
}

// Sends `frame` on a fresh connection and returns whether the server closed
// it: sets a short receive timeout, then recv()s — 0 bytes means the peer
// (the gateway) closed the connection; a timeout means it's still open.
bool SendFrameAndCheckConnectionClosed(uint16_t port, const std::vector<char>& frame) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return false;
    sockaddr_in serverAddr{};
    serverAddr.sin_family = AF_INET;
    serverAddr.sin_port = htons(port);
    inet_pton(AF_INET, "127.0.0.1", &serverAddr.sin_addr);
    if (connect(fd, (sockaddr*)&serverAddr, sizeof(serverAddr)) != 0) {
        close(fd);
        return false;
    }
    send(fd, frame.data(), frame.size(), 0);

    timeval timeout{};
    timeout.tv_sec = 0;
    timeout.tv_usec = 500'000;
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));

    char buf[16];
    ssize_t n = recv(fd, buf, sizeof(buf), 0);
    close(fd);
    return n == 0; // EOF — the gateway closed its end
}

TEST(NetworkIngressPipelineTest, BadBodyLengthClosesTheConnection) {
    SymbolRegistry registry;
    registry.registerSymbol("TEST");
    OuchProtocolHandler handler(registry);

    NetworkConfig config;
    config.ingressListenPort = 15109;
    config.multicastIp = "239.255.0.10";
    config.multicastPort = 25110;

    NetworkGateway<OuchProtocolHandler, OuchOrderCommand> gateway(
        handler, config, "/tmp/eceo_test_seq_store_badbody.dat", 1024);
    gateway.start();
    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    // A real ENTER_ORDER ('O') needs a 49-byte frame (sizeof(OUCHEnterOrder));
    // send only 10 garbage bytes.
    constexpr uint16_t payloadLen = 1 + 10;
    std::vector<char> frame(2 + payloadLen, '\0');
    frame[0] = static_cast<char>((payloadLen >> 8) & 0xFF);
    frame[1] = static_cast<char>(payloadLen & 0xFF);
    frame[2] = 'O';

    EXPECT_TRUE(SendFrameAndCheckConnectionClosed(config.ingressListenPort, frame))
        << "a frame with a body length that can't possibly be a valid ENTER_ORDER should disconnect, not stall";

    gateway.stop();
}

TEST(NetworkIngressPipelineTest, UnrecognizedMessageTypeClosesTheConnection) {
    SymbolRegistry registry;
    registry.registerSymbol("TEST");
    OuchProtocolHandler handler(registry);

    NetworkConfig config;
    config.ingressListenPort = 15110;
    config.multicastIp = "239.255.0.11";
    config.multicastPort = 25111;

    NetworkGateway<OuchProtocolHandler, OuchOrderCommand> gateway(
        handler, config, "/tmp/eceo_test_seq_store_badtype.dat", 1024);
    gateway.start();
    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    constexpr uint16_t payloadLen = 1 + 4;
    std::vector<char> frame(2 + payloadLen, '\0');
    frame[0] = static_cast<char>((payloadLen >> 8) & 0xFF);
    frame[1] = static_cast<char>(payloadLen & 0xFF);
    frame[2] = 'Z'; // not 'O'/'X'/'U'

    EXPECT_TRUE(SendFrameAndCheckConnectionClosed(config.ingressListenPort, frame))
        << "an unrecognized message type byte should disconnect, not stall";

    gateway.stop();
}

TEST(NetworkIngressPipelineTest, UnknownSymbolIsRejectedNotDisconnected) {
    SymbolRegistry registry;
    registry.registerSymbol("TEST"); // deliberately not registering "NOPE"
    OuchProtocolHandler handler(registry);

    NetworkConfig config;
    config.ingressListenPort = 15112;
    config.multicastIp = "239.255.0.13";
    config.multicastPort = 25113;

    NetworkGateway<OuchProtocolHandler, OuchOrderCommand> gateway(
        handler, config, "/tmp/eceo_test_seq_store_badsymbol.dat", 1024);
    gateway.start();

    SPSCQueue<OuchOrderCommand> inboundQueue;
    MulticastIngressReceiver<OuchOrderCommand> receiver(inboundQueue, config);
    receiver.start();
    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    int clientFd = socket(AF_INET, SOCK_STREAM, 0);
    ASSERT_GE(clientFd, 0);
    sockaddr_in serverAddr{};
    serverAddr.sin_family = AF_INET;
    serverAddr.sin_port = htons(config.ingressListenPort);
    inet_pton(AF_INET, "127.0.0.1", &serverAddr.sin_addr);
    ASSERT_EQ(0, connect(clientFd, (sockaddr*)&serverAddr, sizeof(serverAddr)));

    const char orderToken[14] = "BADSYMBOLTOK1";
    const char badSymbol[8] = { 'N', 'O', 'P', 'E', ' ', ' ', ' ', ' ' };
    auto badFrame = BuildOuchEnterOrderFrame(orderToken, 'B', 50, badSymbol, 40);
    ASSERT_EQ(static_cast<ssize_t>(badFrame.size()), send(clientFd, badFrame.data(), badFrame.size(), 0));

    OuchOrderCommand invalid{};
    ASSERT_TRUE(WaitForPop(inboundQueue, invalid)) << "the malformed-content frame never arrived";
    EXPECT_EQ(CommandType::INVALID, invalid.type);
    EXPECT_EQ(RejectReason::UNKNOWN_SYMBOL, invalid.invalidReason);

    const char orderToken2[14] = "VALIDAFTERBD2";
    const char goodSymbol[8] = { 'T', 'E', 'S', 'T', ' ', ' ', ' ', ' ' };
    auto goodFrame = BuildOuchEnterOrderFrame(orderToken2, 'S', 25, goodSymbol, 60);
    ASSERT_EQ(static_cast<ssize_t>(goodFrame.size()), send(clientFd, goodFrame.data(), goodFrame.size(), 0));

    OuchOrderCommand valid{};
    ASSERT_TRUE(WaitForPop(inboundQueue, valid)) << "connection was closed when it shouldn't have been";
    EXPECT_EQ(CommandType::ENTER_ORDER, valid.type);

    close(clientFd);
    receiver.stop();
    gateway.stop();
}

// A wire price is a uint32_t and Price is a uint8_t, so decodePrice() in
// OuchProtocolHandler.cpp must bounds-check before narrowing. An out-of-range
// price must be rejected, not wrap (e.g. 300 -> 44, which would then pass
// OrderBook's own downstream `cmd.price > WORST_ASK` check).
TEST(NetworkIngressPipelineTest, OutOfRangePriceIsRejectedNotDisconnected) {
    SymbolRegistry registry;
    registry.registerSymbol("TEST");
    OuchProtocolHandler handler(registry);

    NetworkConfig config;
    config.ingressListenPort = 15111;
    config.multicastIp = "239.255.0.14";
    config.multicastPort = 25112;

    NetworkGateway<OuchProtocolHandler, OuchOrderCommand> gateway(
        handler, config, "/tmp/eceo_test_seq_store_badprice.dat", 1024);
    gateway.start();

    SPSCQueue<OuchOrderCommand> inboundQueue;
    MulticastIngressReceiver<OuchOrderCommand> receiver(inboundQueue, config);
    receiver.start();
    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    int clientFd = socket(AF_INET, SOCK_STREAM, 0);
    ASSERT_GE(clientFd, 0);
    sockaddr_in serverAddr{};
    serverAddr.sin_family = AF_INET;
    serverAddr.sin_port = htons(config.ingressListenPort);
    inet_pton(AF_INET, "127.0.0.1", &serverAddr.sin_addr);
    ASSERT_EQ(0, connect(clientFd, (sockaddr*)&serverAddr, sizeof(serverAddr)));

    const char orderToken[14] = "BADPRICETOKN1";
    const char symbol[8] = { 'T', 'E', 'S', 'T', ' ', ' ', ' ', ' ' };
    // 300 cents is well outside [WORST_BID, WORST_ASK] = [0, 100]. Before
    // decodePrice()'s bounds check existed, this would have silently
    // wrapped to 44 (300 mod 256) and passed OrderBook's own check instead.
    auto badFrame = BuildOuchEnterOrderFrame(orderToken, 'B', 50, symbol, 300);
    ASSERT_EQ(static_cast<ssize_t>(badFrame.size()), send(clientFd, badFrame.data(), badFrame.size(), 0));

    OuchOrderCommand invalid{};
    ASSERT_TRUE(WaitForPop(inboundQueue, invalid)) << "the malformed-content frame never arrived";
    EXPECT_EQ(CommandType::INVALID, invalid.type);
    EXPECT_EQ(RejectReason::PRICE_OUT_OF_RANGE, invalid.invalidReason);

    const char orderToken2[14] = "VALIDAFTERBD3";
    auto goodFrame = BuildOuchEnterOrderFrame(orderToken2, 'S', 25, symbol, 60);
    ASSERT_EQ(static_cast<ssize_t>(goodFrame.size()), send(clientFd, goodFrame.data(), goodFrame.size(), 0));

    OuchOrderCommand valid{};
    ASSERT_TRUE(WaitForPop(inboundQueue, valid)) << "connection was closed when it shouldn't have been";
    EXPECT_EQ(CommandType::ENTER_ORDER, valid.type);

    close(clientFd);
    receiver.stop();
    gateway.stop();
}

// Same shape as the out-of-range price test above: an ENTER or REPLACE whose
// shares are outside OUCH's "> 0 and < 1,000,000" is well-formed but
// semantically invalid, so it becomes a CommandType::INVALID rather than
// closing the connection. 1,000,000 is the first invalid value; 999,999 the
// last valid one.
TEST(NetworkIngressPipelineTest, OutOfRangeSharesEnterAndReplaceAreRejectedNotDisconnected) {
    SymbolRegistry registry;
    registry.registerSymbol("TEST");
    OuchProtocolHandler handler(registry);

    NetworkConfig config;
    config.ingressListenPort = 15116;
    config.multicastIp = "239.255.0.19";
    config.multicastPort = 25119;

    NetworkGateway<OuchProtocolHandler, OuchOrderCommand> gateway(
        handler, config, "/tmp/eceo_test_seq_store_zeroqty.dat", 1024);
    gateway.start();

    SPSCQueue<OuchOrderCommand> inboundQueue;
    MulticastIngressReceiver<OuchOrderCommand> receiver(inboundQueue, config);
    receiver.start();
    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    int clientFd = socket(AF_INET, SOCK_STREAM, 0);
    ASSERT_GE(clientFd, 0);
    sockaddr_in serverAddr{};
    serverAddr.sin_family = AF_INET;
    serverAddr.sin_port = htons(config.ingressListenPort);
    inet_pton(AF_INET, "127.0.0.1", &serverAddr.sin_addr);
    ASSERT_EQ(0, connect(clientFd, (sockaddr*)&serverAddr, sizeof(serverAddr)));

    auto sendFrame = [&](const std::vector<char>& frame) {
        ASSERT_EQ(static_cast<ssize_t>(frame.size()), send(clientFd, frame.data(), frame.size(), 0));
    };

    const char symbol[8] = { 'T', 'E', 'S', 'T', ' ', ' ', ' ', ' ' };

    // Zero-share ENTER.
    sendFrame(BuildOuchEnterOrderFrame("ZEROSHARES001", 'B', 0, symbol, 40));
    OuchOrderCommand invalidEnter{};
    ASSERT_TRUE(WaitForPop(inboundQueue, invalidEnter)) << "the zero-share ENTER never arrived";
    EXPECT_EQ(CommandType::INVALID, invalidEnter.type);
    EXPECT_EQ(RejectReason::INVALID_QUANTITY, invalidEnter.invalidReason);

    // One past the OUCH limit.
    sendFrame(BuildOuchEnterOrderFrame("ZEROSHARES00A", 'B', 1'000'000, symbol, 40));
    OuchOrderCommand tooBig{};
    ASSERT_TRUE(WaitForPop(inboundQueue, tooBig)) << "the oversized ENTER never arrived";
    EXPECT_EQ(CommandType::INVALID, tooBig.type);
    EXPECT_EQ(RejectReason::INVALID_QUANTITY, tooBig.invalidReason);

    // Exactly at the limit is fine.
    sendFrame(BuildOuchEnterOrderFrame("ZEROSHARES00B", 'B', 999'999, symbol, 40));
    OuchOrderCommand atLimit{};
    ASSERT_TRUE(WaitForPop(inboundQueue, atLimit)) << "connection was closed when it shouldn't have been";
    EXPECT_EQ(CommandType::ENTER_ORDER, atLimit.type);
    EXPECT_EQ(Quantity(999'999), atLimit.shares);

    // A valid order, so there is something for a REPLACE to target.
    const char goodToken[14] = "ZEROSHARES002";
    sendFrame(BuildOuchEnterOrderFrame(goodToken, 'B', 50, symbol, 40));
    OuchOrderCommand entered{};
    ASSERT_TRUE(WaitForPop(inboundQueue, entered)) << "connection was closed when it shouldn't have been";
    ASSERT_EQ(CommandType::ENTER_ORDER, entered.type);

    // Zero-share REPLACE of that order.
    sendFrame(BuildOuchReplaceOrderFrame(goodToken, "ZEROSHARES003", 0, 45));
    OuchOrderCommand invalidReplace{};
    ASSERT_TRUE(WaitForPop(inboundQueue, invalidReplace)) << "the zero-share REPLACE never arrived";
    EXPECT_EQ(CommandType::INVALID, invalidReplace.type);
    EXPECT_EQ(RejectReason::INVALID_QUANTITY, invalidReplace.invalidReason);

    // Oversized REPLACE of the same order.
    sendFrame(BuildOuchReplaceOrderFrame(goodToken, "ZEROSHARES00C", 1'000'000, 45));
    OuchOrderCommand tooBigReplace{};
    ASSERT_TRUE(WaitForPop(inboundQueue, tooBigReplace)) << "the oversized REPLACE never arrived";
    EXPECT_EQ(CommandType::INVALID, tooBigReplace.type);
    EXPECT_EQ(RejectReason::INVALID_QUANTITY, tooBigReplace.invalidReason);

    // The connection survived all of them.
    sendFrame(BuildOuchEnterOrderFrame("ZEROSHARES004", 'S', 25, symbol, 60));
    OuchOrderCommand valid{};
    ASSERT_TRUE(WaitForPop(inboundQueue, valid)) << "connection was closed when it shouldn't have been";
    EXPECT_EQ(CommandType::ENTER_ORDER, valid.type);

    close(clientFd);
    receiver.stop();
    gateway.stop();
}

// The gateway keeps no table of tokens: it mints one id per enter and per replace, from any starting
// point and without limit, and passes tokens through for the book to resolve. A cancel carries only the
// token; a replace carries both the token it names and the new one.
TEST(NetworkIngressPipelineTest, HandlerMintsIdsAndPassesTokensThroughToTheBook) {
    SymbolRegistry registry;
    registry.registerSymbol("TEST");
    const OrderId firstId = std::numeric_limits<OrderId>::max() - 3; // ids never index anything, so none is too big
    OuchProtocolHandler handler(registry, firstId);
    const char symbol[8] = { 'T', 'E', 'S', 'T', ' ', ' ', ' ', ' ' };

    const auto parse = [&](const std::vector<char>& frame) {
        OuchOrderCommand cmd{};
        EXPECT_EQ(frame.size(), handler.validateAndParse(frame.data(), frame.size(), cmd));
        return cmd;
    };

    const auto enter = parse(BuildOuchEnterOrderFrame("PASS-THRU0001", 'B', 10, symbol, 40));
    EXPECT_EQ(CommandType::ENTER_ORDER, enter.type);
    EXPECT_EQ(firstId, enter.orderId);
    EXPECT_EQ(0, std::memcmp("PASS-THRU0001", enter.orderToken, 14));

    const auto cancel = parse(BuildOuchCancelOrderFrame("PASS-THRU0001", 0));
    EXPECT_EQ(CommandType::CANCEL_ORDER, cancel.type);
    EXPECT_EQ(INVALID_ORDER_ID, cancel.orderId) << "the gateway does not know which order the token names";
    EXPECT_EQ(0, std::memcmp("PASS-THRU0001", cancel.orderToken, 14));

    const auto replace = parse(BuildOuchReplaceOrderFrame("PASS-THRU0001", "PASS-THRU0002", 10, 45));
    EXPECT_EQ(CommandType::REPLACE_ORDER, replace.type);
    EXPECT_EQ(INVALID_ORDER_ID, replace.orderId);
    EXPECT_EQ(firstId + 1, replace.replacementOrderId) << "a replace mints from the same counter as an enter";
    EXPECT_EQ(0, std::memcmp("PASS-THRU0001", replace.existingOrderToken, 14));
    EXPECT_EQ(0, std::memcmp("PASS-THRU0002", replace.orderToken, 14));

    const auto unknown = parse(BuildOuchCancelOrderFrame("NEVER-ENTERED", 0));
    EXPECT_EQ(CommandType::CANCEL_ORDER, unknown.type) << "an unknown token still goes to the book, which ignores it";

    const auto next = parse(BuildOuchEnterOrderFrame("PASS-THRU0003", 'S', 10, symbol, 60));
    EXPECT_EQ(firstId + 2, next.orderId) << "cancels mint nothing";
}

// =====================================================================
// LiveOrderIndex — the book's token index on its own
// =====================================================================

namespace {
std::string index_token(uint64_t v, unsigned salt) {
    std::string t(14, '\0');
    std::memcpy(&t[0], &v, sizeof v);
    t[13] = static_cast<char>(salt);
    return t;
}
} // namespace

TEST(LiveOrderIndexTest, RejectsBucketCountsItCannotUse) {
    EXPECT_THROW(LiveOrderIndex(100, 16), std::invalid_argument) << "not a power of two";
    EXPECT_THROW(LiveOrderIndex(64, 4), std::invalid_argument) << "below 8";
    EXPECT_THROW(LiveOrderIndex(64, 128), std::invalid_argument) << "min above max";
    EXPECT_NO_THROW(LiveOrderIndex(64, 64)) << "a fixed size is allowed";
}

// At its largest size the index holds half its slots and refuses the next new token; OrderBook sizes it so
// that never happens, but it must fail loudly rather than loop or overwrite.
TEST(LiveOrderIndexTest, RefusesANewTokenWhenFullAtItsLargestSize) {
    LiveOrderIndex index(16, 8);
    std::vector<std::string> tokens;
    auto never = [](LiveOrderIndex::Ref) { return false; };
    for (unsigned n = 0; n < 8; ++n) {
        tokens.push_back(index_token(n, 1));
        index.insert_or_repoint(LiveOrderIndex::tag_of(tokens.back().data()), n, never);
        index.step(1000);
    }
    EXPECT_EQ(size_t(8), index.size());
    EXPECT_EQ(size_t(16), index.bucketCount());
    const std::string extra = index_token(99, 1);
    EXPECT_THROW(index.insert_or_repoint(LiveOrderIndex::tag_of(extra.data()), 99, never), std::logic_error);
    EXPECT_EQ(size_t(8), index.size());
}

// The default index is two 8 MB tables on the huge-page allocation path; it starts at its smallest size.
TEST(LiveOrderIndexTest, DefaultIndexStartsSmallWithRoomForBothPools) {
    LiveOrderIndex index;
    EXPECT_EQ(LiveOrderIndex::DEFAULT_MIN_BUCKETS, index.bucketCount());
    EXPECT_GE(index.capacity(), size_t(2) * BOOK_POOL_SIZE);
    const std::string t = index_token(7, 3);
    std::vector<std::string> tokenOf(8);
    tokenOf[5] = t;
    auto match = [&](LiveOrderIndex::Ref r) { return tokenOf[r] == t; };
    index.insert_or_repoint(LiveOrderIndex::tag_of(t.data()), 5, match);
    const std::size_t at = index.find(LiveOrderIndex::tag_of(t.data()), match);
    ASSERT_NE(LiveOrderIndex::NOT_FOUND, at);
    EXPECT_EQ(5u, index.ref_at(at));
}

// The index against a std::unordered_map model, with tiny tables so that growing, shrinking, erasing in
// the middle of a copy, wrap-around and token reuse all happen constantly. Every lookup must agree with
// the model, and once emptied the index must shrink back to its smallest size.
TEST(LiveOrderIndexTest, AgreesWithAMapThroughRandomGrowthAndShrinkage) {
    std::uint64_t totalResizes = 0;
    for (unsigned seed = 1; seed <= 40; ++seed) {
        SCOPED_TRACE(seed);
        std::mt19937_64 rng(seed);
        const std::size_t maxB = std::size_t{ 1 } << (6 + seed % 7); // 64 .. 4096
        const std::size_t minB = std::size_t{ 1 } << (3 + seed % 3); // 8 .. 32
        LiveOrderIndex index(maxB, minB);
        const std::size_t capacity = maxB / 2;
        const std::size_t poolSize = capacity + 8;
        std::vector<std::string> tokenOf(poolSize);
        std::vector<char> used(poolSize, 0);
        std::vector<LiveOrderIndex::Ref> freeRefs;
        for (std::size_t r = poolSize; r-- > 0;) freeRefs.push_back(static_cast<LiveOrderIndex::Ref>(r));
        std::unordered_map<std::string, LiveOrderIndex::Ref> model; // token -> the ref the index must find
        std::vector<std::string> recent;
        auto newToken = [&] { return index_token(rng() % (capacity * 3 + 7), seed); };
        auto matcher = [&](const std::string& t) { return [&, t](LiveOrderIndex::Ref r) { return used[r] && tokenOf[r] == t; }; };
        auto tagOf = [](const std::string& t) { return LiveOrderIndex::tag_of(t.data()); };

        std::size_t target = 0;
        for (int k = 0; k < 20000; ++k) {
            if (k % 2000 == 0) target = rng() % (capacity + 1);
            const unsigned draw = rng() % 100;
            const bool wantMore = model.size() < target;
            if (draw < 5) {
                index.step(rng() % 6);
            }
            else if ((wantMore && draw < 70) || (!wantMore && draw < 25)) {
                // An order rests, sometimes reusing a recent token (the entry moves to it).
                if (freeRefs.empty()) continue;
                const std::string t = (!recent.empty() && rng() % 4 == 0) ? recent[rng() % recent.size()] : newToken();
                if (!model.count(t) && model.size() >= capacity) continue;
                const LiveOrderIndex::Ref r = freeRefs.back();
                freeRefs.pop_back();
                used[r] = 1;
                tokenOf[r] = t;
                index.insert_or_repoint(tagOf(t), r, matcher(t));
                model[t] = r;
                recent.push_back(t);
                if (recent.size() > 64) recent.erase(recent.begin());
            }
            else if (draw < 60) {
                // A cancel: find by token, then erase where it was found.
                const std::string t = (!recent.empty() && rng() % 2) ? recent[rng() % recent.size()] : newToken();
                const std::size_t at = index.find(tagOf(t), matcher(t));
                const auto it = model.find(t);
                if (it == model.end()) {
                    ASSERT_EQ(LiveOrderIndex::NOT_FOUND, at);
                    continue;
                }
                ASSERT_NE(LiveOrderIndex::NOT_FOUND, at);
                ASSERT_EQ(it->second, index.ref_at(at));
                index.erase_at(at);
                used[it->second] = 0;
                freeRefs.push_back(it->second);
                model.erase(it);
            }
            else {
                // A fill: erase by the order's own tag and ref, which fails if its token moved to a newer order.
                const auto r = static_cast<LiveOrderIndex::Ref>(rng() % poolSize);
                if (!used[r]) continue;
                const std::string t = tokenOf[r];
                const bool findable = model.count(t) && model[t] == r;
                ASSERT_EQ(findable, index.erase(tagOf(t), r));
                if (findable) model.erase(t);
                used[r] = 0;
                freeRefs.push_back(r);
            }
            ASSERT_EQ(model.size(), index.size());
            if (k % 997 == 0) {
                for (const auto& [t, r] : model) {
                    const std::size_t at = index.find(tagOf(t), matcher(t));
                    ASSERT_NE(LiveOrderIndex::NOT_FOUND, at);
                    ASSERT_EQ(r, index.ref_at(at));
                }
                ASSERT_GE(index.bucketCount(), minB);
                ASSERT_LE(index.bucketCount(), maxB);
            }
        }

        for (auto it = model.begin(); it != model.end();) {
            const std::size_t at = index.find(tagOf(it->first), matcher(it->first));
            ASSERT_NE(LiveOrderIndex::NOT_FOUND, at);
            index.erase_at(at);
            it = model.erase(it);
        }
        // A shrink starts on an erase; with nothing left to erase, an insert and erase of one entry pokes it.
        for (int i = 0; i < 100000 && (index.resizing() || index.bucketCount() > minB); ++i) {
            index.step(64);
            if (!index.resizing() && index.bucketCount() > minB) {
                const std::string t = newToken();
                used[0] = 1;
                tokenOf[0] = t;
                index.insert_or_repoint(tagOf(t), 0, matcher(t));
                index.erase(tagOf(t), 0);
                used[0] = 0;
            }
        }
        EXPECT_EQ(size_t(0), index.size());
        EXPECT_EQ(minB, index.bucketCount());
        EXPECT_EQ(0u, index.forced_finishes()) << "a resize should always finish before the next one is needed";
        totalResizes += index.resizes();
    }
    EXPECT_GT(totalResizes, 100u) << "the test is only worth something if the index resized a lot";
}

// The egress frame is held inline, so encoding never allocates; this pins its byte layout.
TEST(OrderEventFrameTest, EncodesTheDocumentedLayoutIntoAFixedBuffer) {
    OrderEvent evt{};
    evt.type = OrderEventType::EXECUTED;
    evt.order_id = 0x0102030405060708ull;
    evt.side = SIDE::ASK;
    evt.price = 42;
    evt.quantity = 0x0A0B0C0D;
    evt.leaves_quantity = 0x11121314;
    evt.match_id = 0x2122232425262728ull;
    evt.reject_reason = RejectReason::BOOK_FULL;

    const OrderEventFrame frame = OuchEventEncoder::encode(evt);
    const unsigned char expected[] = {
        0x00, 0x1C,                                      // payload length: type byte plus 27 body bytes
        'E',
        0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08,  // order id
        'S', 42,                                         // side, price
        0x0A, 0x0B, 0x0C, 0x0D,                          // quantity
        0x11, 0x12, 0x13, 0x14,                          // leaves quantity
        0x21, 0x22, 0x23, 0x24, 0x25, 0x26, 0x27, 0x28,  // match id
        static_cast<unsigned char>(RejectReason::BOOK_FULL) };
    ASSERT_EQ(sizeof(expected), frame.size());
    EXPECT_EQ(0, std::memcmp(expected, frame.data(), sizeof(expected)));
}

// Builds a real OUCHEnterOrder frame with the price field set to a raw
// wire value directly (not routed through BuildOuchEnterOrderFrame's own
// cents*100 convenience conversion), so this test can't pass just because
// the builder's conversion and the parser's decode happen to cancel out —
// it locks in the actual OUCH fixed-point convention (dollars * 10000)
// independently of this file's own test helpers.
TEST(NetworkIngressPipelineTest, RealOuchFixedPointPriceIsDecodedToCents) {
    SymbolRegistry registry;
    uint16_t expectedStockLocate = registry.registerSymbol("TEST");
    OuchProtocolHandler handler(registry);

    NetworkConfig config;
    config.ingressListenPort = 15113;
    config.multicastIp = "239.255.0.15";
    config.multicastPort = 25116;

    NetworkGateway<OuchProtocolHandler, OuchOrderCommand> gateway(
        handler, config, "/tmp/eceo_test_seq_store_fixedpoint.dat", 1024);
    gateway.start();

    SPSCQueue<OuchOrderCommand> inboundQueue;
    MulticastIngressReceiver<OuchOrderCommand> receiver(inboundQueue, config);
    receiver.start();
    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    int clientFd = socket(AF_INET, SOCK_STREAM, 0);
    ASSERT_GE(clientFd, 0);
    sockaddr_in serverAddr{};
    serverAddr.sin_family = AF_INET;
    serverAddr.sin_port = htons(config.ingressListenPort);
    inet_pton(AF_INET, "127.0.0.1", &serverAddr.sin_addr);
    ASSERT_EQ(0, connect(clientFd, (sockaddr*)&serverAddr, sizeof(serverAddr)));

    OUCHEnterOrder wire{};
    wire.messageType = 'O';
    std::memcpy(wire.orderToken, "FIXEDPOINTTOK", 14);
    wire.buySellIndicator = 'B';
    wire.shares = htonl(100);
    std::memcpy(wire.stock, "TEST    ", 8);
    wire.price = htonl(4200); // real OUCH fixed point for "$0.42" -> 42 cents
    wire.timeInForce = htonl(1);
    std::memcpy(wire.mpid, "    ", 4);
    wire.display = 'N';
    wire.capacity = 'O';
    wire.intermarketSweep = 'N';
    wire.minimumQuantity = 0;
    wire.crossType = 'N';
    wire.customerType = ' ';

    uint16_t payloadLen = static_cast<uint16_t>(sizeof(OUCHEnterOrder));
    std::vector<char> frame(2 + payloadLen);
    frame[0] = static_cast<char>((payloadLen >> 8) & 0xFF);
    frame[1] = static_cast<char>(payloadLen & 0xFF);
    std::memcpy(frame.data() + 2, &wire, sizeof(OUCHEnterOrder));

    ASSERT_EQ(static_cast<ssize_t>(frame.size()), send(clientFd, frame.data(), frame.size(), 0));
    close(clientFd);

    OuchOrderCommand received{};
    ASSERT_TRUE(WaitForPop(inboundQueue, received)) << "Order never arrived at MulticastIngressReceiver's queue";

    EXPECT_EQ(CommandType::ENTER_ORDER, received.type);
    EXPECT_EQ(Price(42), received.price);
    EXPECT_EQ(expectedStockLocate, received.stockLocate);

    receiver.stop();
    gateway.stop();
}

// OuchProtocolHandler recovers ORDER_TYPE from timeInForce, since real OUCH
// has no order-type byte: 0 = IOC, 99998 = "Market Hours" (this exchange's
// own GOOD_TILL_DAY), everything else falls through to a plain LIMIT order.
TEST(NetworkIngressPipelineTest, TimeInForceMapsToOrderType) {
    SymbolRegistry registry;
    registry.registerSymbol("TEST");
    OuchProtocolHandler handler(registry);

    NetworkConfig config;
    config.ingressListenPort = 15114;
    config.multicastIp = "239.255.0.16";
    config.multicastPort = 25117;

    NetworkGateway<OuchProtocolHandler, OuchOrderCommand> gateway(
        handler, config, "/tmp/eceo_test_seq_store_tifmap.dat", 1024);
    gateway.start();

    SPSCQueue<OuchOrderCommand> inboundQueue;
    MulticastIngressReceiver<OuchOrderCommand> receiver(inboundQueue, config);
    receiver.start();
    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    int clientFd = socket(AF_INET, SOCK_STREAM, 0);
    ASSERT_GE(clientFd, 0);
    sockaddr_in serverAddr{};
    serverAddr.sin_family = AF_INET;
    serverAddr.sin_port = htons(config.ingressListenPort);
    inet_pton(AF_INET, "127.0.0.1", &serverAddr.sin_addr);
    ASSERT_EQ(0, connect(clientFd, (sockaddr*)&serverAddr, sizeof(serverAddr)));

    const char symbol[8] = { 'T', 'E', 'S', 'T', ' ', ' ', ' ', ' ' };
    struct Case { const char* token; uint32_t timeInForce; ORDER_TYPE expected; };
    const Case cases[] = {
        { "TIF-IOC000001", 0,     ORDER_TYPE::IMMEDIATE_OR_CANCEL },
        { "TIF-GTD000001", 99998, ORDER_TYPE::GOOD_TILL_DAY },
        { "TIF-LIMIT00001", 500,  ORDER_TYPE::LIMIT },
    };

    for (const auto& c : cases) {
        char token[14];
        std::memcpy(token, c.token, 14);
        auto frame = BuildOuchEnterOrderFrame(token, 'B', 50, symbol, 40, c.timeInForce);
        ASSERT_EQ(static_cast<ssize_t>(frame.size()), send(clientFd, frame.data(), frame.size(), 0));

        OuchOrderCommand received{};
        ASSERT_TRUE(WaitForPop(inboundQueue, received)) << "order for timeInForce=" << c.timeInForce << " never arrived";
        EXPECT_EQ(CommandType::ENTER_ORDER, received.type);
        EXPECT_EQ(c.expected, received.orderType) << "wrong ORDER_TYPE for timeInForce=" << c.timeInForce;
    }

    close(clientFd);
    receiver.stop();
    gateway.stop();
}

TEST(NetworkIngressPipelineTest, ReplaceOrderCarriesBothTokensAndMintsANewId) {
    SymbolRegistry registry;
    registry.registerSymbol("TEST");
    OuchProtocolHandler handler(registry);

    NetworkConfig config;
    config.ingressListenPort = 15106;
    config.multicastIp = "239.255.0.6";
    config.multicastPort = 25106;

    NetworkGateway<OuchProtocolHandler, OuchOrderCommand> gateway(
        handler, config, "/tmp/eceo_test_seq_store_replace.dat", 1024);
    gateway.start();

    SPSCQueue<OuchOrderCommand> inboundQueue;
    MulticastIngressReceiver<OuchOrderCommand> receiver(inboundQueue, config);
    receiver.start();

    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    auto sendFrame = [&](const std::vector<char>& frame) {
        int fd = socket(AF_INET, SOCK_STREAM, 0);
        sockaddr_in serverAddr{};
        serverAddr.sin_family = AF_INET;
        serverAddr.sin_port = htons(config.ingressListenPort);
        inet_pton(AF_INET, "127.0.0.1", &serverAddr.sin_addr);
        ASSERT_EQ(0, connect(fd, (sockaddr*)&serverAddr, sizeof(serverAddr)));
        ASSERT_EQ(static_cast<ssize_t>(frame.size()), send(fd, frame.data(), frame.size(), 0));
        close(fd);
    };

    const char symbol[8] = { 'T', 'E', 'S', 'T', ' ', ' ', ' ', ' ' };
    const char existingToken[14] = "REPLACE-OLD01";
    const char newToken[14] = "REPLACE-NEW01";

    sendFrame(BuildOuchEnterOrderFrame(existingToken, 'B', 50, symbol, 40));

    OuchOrderCommand entered{};
    ASSERT_TRUE(WaitForPop(inboundQueue, entered)) << "ENTER_ORDER never arrived";
    ASSERT_EQ(CommandType::ENTER_ORDER, entered.type);

    sendFrame(BuildOuchReplaceOrderFrame(existingToken, newToken, 75, 45));

    OuchOrderCommand replaced{};
    ASSERT_TRUE(WaitForPop(inboundQueue, replaced)) << "REPLACE_ORDER never arrived";

    EXPECT_EQ(CommandType::REPLACE_ORDER, replaced.type);
    EXPECT_EQ(OrderId(INVALID_ORDER_ID), replaced.orderId)
        << "the gateway does not resolve the existing token; the book finds the order by it";
    EXPECT_EQ(0, std::memcmp(existingToken, replaced.existingOrderToken, 14))
        << "existingOrderToken should carry the token of the order being replaced";
    EXPECT_NE(entered.orderId, replaced.replacementOrderId)
        << "the replacement must get a distinct id, not reuse the original's";
    EXPECT_NE(OrderId(INVALID_ORDER_ID), replaced.replacementOrderId);
    EXPECT_EQ(0, std::memcmp(newToken, replaced.orderToken, 14))
        << "orderToken should carry the NEW token, not the existing one";
    EXPECT_EQ(Quantity(75), replaced.shares);
    EXPECT_EQ(Price(45), replaced.price);

    receiver.stop();
    gateway.stop();
}

TEST(NetworkIngressPipelineTest, CancelOrderCarriesItsTokenToTheBook) {
    SymbolRegistry registry;
    registry.registerSymbol("TEST");
    OuchProtocolHandler handler(registry);

    NetworkConfig config;
    config.ingressListenPort = 15107;
    config.multicastIp = "239.255.0.7";
    config.multicastPort = 25107;

    NetworkGateway<OuchProtocolHandler, OuchOrderCommand> gateway(
        handler, config, "/tmp/eceo_test_seq_store_cancel.dat", 1024);
    gateway.start();

    SPSCQueue<OuchOrderCommand> inboundQueue;
    MulticastIngressReceiver<OuchOrderCommand> receiver(inboundQueue, config);
    receiver.start();

    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    auto sendFrame = [&](const std::vector<char>& frame) {
        int fd = socket(AF_INET, SOCK_STREAM, 0);
        sockaddr_in serverAddr{};
        serverAddr.sin_family = AF_INET;
        serverAddr.sin_port = htons(config.ingressListenPort);
        inet_pton(AF_INET, "127.0.0.1", &serverAddr.sin_addr);
        ASSERT_EQ(0, connect(fd, (sockaddr*)&serverAddr, sizeof(serverAddr)));
        ASSERT_EQ(static_cast<ssize_t>(frame.size()), send(fd, frame.data(), frame.size(), 0));
        close(fd);
    };

    const char symbol[8] = { 'T', 'E', 'S', 'T', ' ', ' ', ' ', ' ' };
    const char orderToken[14] = "CANCEL-TOK001";

    sendFrame(BuildOuchEnterOrderFrame(orderToken, 'B', 50, symbol, 40));

    OuchOrderCommand entered{};
    ASSERT_TRUE(WaitForPop(inboundQueue, entered)) << "ENTER_ORDER never arrived";
    ASSERT_EQ(CommandType::ENTER_ORDER, entered.type);

    sendFrame(BuildOuchCancelOrderFrame(orderToken, 50));

    OuchOrderCommand canceled{};
    ASSERT_TRUE(WaitForPop(inboundQueue, canceled)) << "CANCEL_ORDER never arrived";

    EXPECT_EQ(CommandType::CANCEL_ORDER, canceled.type);
    EXPECT_EQ(OrderId(INVALID_ORDER_ID), canceled.orderId)
        << "the gateway does not resolve the token; the book finds the order by it";
    EXPECT_EQ(0, std::memcmp(orderToken, canceled.orderToken, 14));

    receiver.stop();
    gateway.stop();
}

TEST(NetworkIngressPipelineTest, CancelOrderWithUnknownTokenStillReachesTheBook) {
    SymbolRegistry registry;
    registry.registerSymbol("TEST");
    OuchProtocolHandler handler(registry);

    NetworkConfig config;
    config.ingressListenPort = 15108;
    config.multicastIp = "239.255.0.8";
    config.multicastPort = 25108;

    NetworkGateway<OuchProtocolHandler, OuchOrderCommand> gateway(
        handler, config, "/tmp/eceo_test_seq_store_cancel_unknown.dat", 1024);
    gateway.start();

    SPSCQueue<OuchOrderCommand> inboundQueue;
    MulticastIngressReceiver<OuchOrderCommand> receiver(inboundQueue, config);
    receiver.start();

    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    int fd = socket(AF_INET, SOCK_STREAM, 0);
    sockaddr_in serverAddr{};
    serverAddr.sin_family = AF_INET;
    serverAddr.sin_port = htons(config.ingressListenPort);
    inet_pton(AF_INET, "127.0.0.1", &serverAddr.sin_addr);
    ASSERT_EQ(0, connect(fd, (sockaddr*)&serverAddr, sizeof(serverAddr)));

    const char unknownToken[14] = "NEVER-SENT001";
    auto frame = BuildOuchCancelOrderFrame(unknownToken, 0);
    ASSERT_EQ(static_cast<ssize_t>(frame.size()), send(fd, frame.data(), frame.size(), 0));
    close(fd);

    OuchOrderCommand canceled{};
    ASSERT_TRUE(WaitForPop(inboundQueue, canceled)) << "CANCEL_ORDER never arrived";

    EXPECT_EQ(CommandType::CANCEL_ORDER, canceled.type);
    EXPECT_EQ(OrderId(INVALID_ORDER_ID), canceled.orderId)
        << "an unknown token should not stall the frame; the book ignores it downstream instead";

    receiver.stop();
    gateway.stop();
}

TEST(NetworkIngressPipelineTest, DistinctFirmIdsAllowOuchOrdersToMatch) {
    SymbolRegistry registry;
    registry.registerSymbol("TEST");
    OuchProtocolHandler handler(registry);

    NetworkConfig config;
    config.ingressListenPort = 15105;
    config.multicastIp = "239.255.0.5";
    config.multicastPort = 25105;

    NetworkGateway<OuchProtocolHandler, OuchOrderCommand> gateway(
        handler, config, "/tmp/eceo_test_seq_store_firmid.dat", 1024);
    gateway.start();

    SPSCQueue<OuchOrderCommand> inboundQueue;
    MulticastIngressReceiver<OuchOrderCommand> receiver(inboundQueue, config);
    receiver.start();

    SPSCQueue<OrderEvent, 16384> eventQ;
    SPSCQueue<OrderTrace, 16384> traceQ;
    SPSCProducerPolicy<OrderEvent> policy{ eventQ, traceQ };
    OrderBook<SPSCProducerPolicy<OrderEvent>> lob{ policy };

    MatchingService<OuchOrderCommand, OrderBook<SPSCProducerPolicy<OrderEvent>>> matchingService(inboundQueue, lob);
    matchingService.start();

    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    auto sendFrame = [&](const std::vector<char>& frame) {
        int fd = socket(AF_INET, SOCK_STREAM, 0);
        sockaddr_in serverAddr{};
        serverAddr.sin_family = AF_INET;
        serverAddr.sin_port = htons(config.ingressListenPort);
        inet_pton(AF_INET, "127.0.0.1", &serverAddr.sin_addr);
        ASSERT_EQ(0, connect(fd, (sockaddr*)&serverAddr, sizeof(serverAddr)));
        ASSERT_EQ(static_cast<ssize_t>(frame.size()), send(fd, frame.data(), frame.size(), 0));
        close(fd);
    };

    const char symbol[8] = { 'T', 'E', 'S', 'T', ' ', ' ', ' ', ' ' };
    const char askToken[14] = "FIRMIDASK0001";
    const char bidToken[14] = "FIRMIDBID0001";

    // Resting ask from firm 1, crossed by a bid from firm 2 — distinct firm
    // ids, so self-trade prevention must not block this (see OuchOrderCommand
    // ::firmId and OrderBook::create_order_from_command).
    sendFrame(BuildOuchEnterOrderFrame(askToken, 'S', 50, symbol, 40, TIF_PLAIN_LIMIT, 1));
    sendFrame(BuildOuchEnterOrderFrame(bidToken, 'B', 50, symbol, 40, TIF_PLAIN_LIMIT, 2));

    OrderEvent evt{};
    bool sawExecuted = false;
    for (int i = 0; i < 4 && !sawExecuted; ++i) {
        ASSERT_TRUE(WaitForPop(eventQ, evt)) << "Expected events never arrived";
        if (evt.type == OrderEventType::EXECUTED) sawExecuted = true;
    }
    EXPECT_TRUE(sawExecuted) << "Distinct-firm orders should match instead of "
                                 "hitting self-trade prevention";

    matchingService.stop();
    receiver.stop();
    gateway.stop();
}

TEST(NetworkIngressPipelineTest, ReceiverRecoversGapViaRetransmitServer) {
    SequenceStore<OuchOrderCommand> store("/tmp/eceo_test_seq_store_retransmit.dat", 1024);

    SequencedInboundMessage<OuchOrderCommand> msg0{};
    msg0.sequenceNumber = 0;
    msg0.ingressTaiNs = 1;
    msg0.clientSessionId = 1;
    msg0.command.trace_id = 500;
    msg0.command.type = CommandType::ENTER_ORDER;
    msg0.command.shares = 111;
    msg0.command.price = 10;
    msg0.command.buySellIndicator = 'B';
    std::memcpy(msg0.command.orderToken, "MISSING-ORDER0", 14);
    store.append(msg0);

    SequencedInboundMessage<OuchOrderCommand> msg1{};
    msg1.sequenceNumber = 1;
    msg1.ingressTaiNs = 2;
    msg1.clientSessionId = 1;
    msg1.command.trace_id = 501;
    msg1.command.type = CommandType::ENTER_ORDER;
    msg1.command.shares = 222;
    msg1.command.price = 20;
    msg1.command.buySellIndicator = 'S';
    std::memcpy(msg1.command.orderToken, "LIVE-ORDER0001", 14);
    store.append(msg1);

    RetransmitServer<OuchOrderCommand> retransmitServer(store, 45102);
    retransmitServer.start();

    NetworkConfig config;
    config.multicastIp = "239.255.0.2";
    config.multicastPort = 25102;
    config.retransmitServerIp = "127.0.0.1";
    config.retransmitServerPort = 45102;

    SPSCQueue<OuchOrderCommand> inboundQueue;
    MulticastIngressReceiver<OuchOrderCommand> receiver(inboundQueue, config);
    receiver.start();

    // Give the multicast group join a moment to complete.
    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    // Simulate NetworkGateway's fan-out, but skip seq 0 to force a gap:
    // the receiver expects 0, sees 1 arrive live, and must recover 0 itself.
    int senderFd = socket(AF_INET, SOCK_DGRAM, 0);
    ASSERT_GE(senderFd, 0);
    sockaddr_in destAddr{};
    destAddr.sin_family = AF_INET;
    destAddr.sin_port = htons(config.multicastPort);
    inet_pton(AF_INET, config.multicastIp.c_str(), &destAddr.sin_addr);
    ASSERT_EQ(static_cast<ssize_t>(sizeof(msg1)),
        sendto(senderFd, &msg1, sizeof(msg1), 0, (sockaddr*)&destAddr, sizeof(destAddr)));
    close(senderFd);

    OuchOrderCommand first{};
    ASSERT_TRUE(WaitForPop(inboundQueue, first))
        << "Recovered (gap-filled) order never arrived";
    EXPECT_EQ(Quantity(111), first.shares) << "Expected the retransmit-recovered seq-0 order first";

    OuchOrderCommand second{};
    ASSERT_TRUE(WaitForPop(inboundQueue, second))
        << "Live order never arrived after gap recovery";
    EXPECT_EQ(Quantity(222), second.shares) << "Expected the live seq-1 order second";

    receiver.stop();
    retransmitServer.stop();
}

TEST(NetworkIngressPipelineTest, UnrecoverableGapStopsProcessingLiveTraffic) {
    // Deliberately never append()'d — every sequence read returns
    // NOT_YET_ARRIVED, simulating a gap so large the ring buffer never held
    // any of it (equivalent to it having wrapped past the whole range).
    SequenceStore<OuchOrderCommand> store("/tmp/eceo_test_seq_store_unrecoverable_gap.dat", 1024);

    RetransmitServer<OuchOrderCommand> retransmitServer(store, 45103);
    retransmitServer.start();

    NetworkConfig config;
    config.multicastIp = "239.255.0.9";
    config.multicastPort = 25109;
    config.retransmitServerIp = "127.0.0.1";
    config.retransmitServerPort = 45103;

    SPSCQueue<OuchOrderCommand> inboundQueue;
    MulticastIngressReceiver<OuchOrderCommand> receiver(inboundQueue, config);
    receiver.start();

    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    int senderFd = socket(AF_INET, SOCK_DGRAM, 0);
    ASSERT_GE(senderFd, 0);
    sockaddr_in destAddr{};
    destAddr.sin_family = AF_INET;
    destAddr.sin_port = htons(config.multicastPort);
    inet_pton(AF_INET, config.multicastIp.c_str(), &destAddr.sin_addr);

    // The receiver expects seq 0; this arrives as seq 50, so it detects a
    // [0,50) gap and tries to recover it — impossible, the store is empty.
    SequencedInboundMessage<OuchOrderCommand> farAhead{};
    farAhead.sequenceNumber = 50;
    farAhead.ingressTaiNs = 1;
    farAhead.clientSessionId = 1;
    farAhead.command.trace_id = 900;
    farAhead.command.type = CommandType::ENTER_ORDER;
    farAhead.command.shares = 100;
    farAhead.command.price = 10;
    farAhead.command.buySellIndicator = 'B';
    std::memcpy(farAhead.command.orderToken, "UNRECOVERABLE1", 14);
    ASSERT_EQ(static_cast<ssize_t>(sizeof(farAhead)),
        sendto(senderFd, &farAhead, sizeof(farAhead), 0, (sockaddr*)&destAddr, sizeof(destAddr)));

    OuchOrderCommand received{};
    EXPECT_FALSE(WaitForPop(inboundQueue, received, std::chrono::milliseconds(500)))
        << "An unrecoverable gap should stop processing, not push the live message that revealed it";
    EXPECT_TRUE(receiver.hitUnrecoverableGap());

    // A later live message should also never be processed — rxLoop actually
    // returned, it isn't just slow.
    SequencedInboundMessage<OuchOrderCommand> later{};
    later.sequenceNumber = 51;
    later.ingressTaiNs = 2;
    later.clientSessionId = 1;
    later.command.trace_id = 901;
    later.command.type = CommandType::ENTER_ORDER;
    later.command.shares = 200;
    later.command.price = 20;
    later.command.buySellIndicator = 'S';
    std::memcpy(later.command.orderToken, "UNRECOVERABLE2", 14);
    sendto(senderFd, &later, sizeof(later), 0, (sockaddr*)&destAddr, sizeof(destAddr));
    close(senderFd);

    OuchOrderCommand shouldNotArrive{};
    EXPECT_FALSE(WaitForPop(inboundQueue, shouldNotArrive, std::chrono::milliseconds(300)))
        << "rxLoop should have already returned; no further live traffic should be processed";

    receiver.stop();
    retransmitServer.stop();
}

TEST(NetworkIngressPipelineTest, TelemetryIsCapturedConsistentlyAcrossStages) {
    SymbolRegistry registry;
    registry.registerSymbol("TEST");
    OuchProtocolHandler handler(registry);

    NetworkConfig config;
    config.ingressListenPort = 15103;
    config.multicastIp = "239.255.0.3";
    config.multicastPort = 25103;

    NetworkGateway<OuchProtocolHandler, OuchOrderCommand> gateway(
        handler, config, "/tmp/eceo_test_seq_store_telemetry.dat", 1024);
    gateway.start();

    SPSCQueue<OuchOrderCommand> inboundQueue;
    MulticastIngressReceiver<OuchOrderCommand> receiver(inboundQueue, config);
    receiver.start();

    // Real (thread-safe) producer policy, since MatchingService runs on its
    // own thread and on_trace_complete()/on_order_event() fire from there —
    // TestingPolicy's plain std::vectors aren't safe to share across threads.
    SPSCQueue<OrderEvent, 16384> eventQ;
    SPSCQueue<OrderTrace, 16384> traceQ;
    SPSCProducerPolicy<OrderEvent> policy{ eventQ, traceQ };
    OrderBook<SPSCProducerPolicy<OrderEvent>> lob{ policy };

    MatchingService<OuchOrderCommand, OrderBook<SPSCProducerPolicy<OrderEvent>>> matchingService(inboundQueue, lob);
    matchingService.start();

    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    // g_telemetry_arena is one process-wide global shared by every test in
    // this binary, and trace_index(0) is where every directly-constructed
    // MatchingEngineTest Order lands too (m_telemetry_idx defaults to 0
    // there), and NetworkGateway restarts its sequence at 0 in every test, so
    // earlier tests in this process can leave stale timestamps and counters in
    // it that would satisfy the assertions below without this test's flow ever
    // writing them. Nothing of this test's is running against the slot yet
    // (the client hasn't connected), so start from a clean one.
    OrderTrace& trace = g_telemetry_arena[trace_index(0)];
    trace = OrderTrace{};
    constexpr auto kPriceLevels = static_cast<size_t>(LobExtSlot::PriceLevelsTouched);
    constexpr auto kRestingOrders = static_cast<size_t>(LobExtSlot::RestingOrdersTouched);

    int clientFd = socket(AF_INET, SOCK_STREAM, 0);
    ASSERT_GE(clientFd, 0);
    sockaddr_in serverAddr{};
    serverAddr.sin_family = AF_INET;
    serverAddr.sin_port = htons(config.ingressListenPort);
    inet_pton(AF_INET, "127.0.0.1", &serverAddr.sin_addr);
    ASSERT_EQ(0, connect(clientFd, (sockaddr*)&serverAddr, sizeof(serverAddr)));

    // NOTE: on_trace_complete only fires when an order is *evicted* from the
    // book (fully filled or canceled); a lone resting ACCEPTED order never
    // triggers it. So this test reads the arena directly rather than relying
    // on eviction: this is the only order NetworkGateway will parse in this
    // test, so its trace_id is deterministically sequence 0.
    const char orderToken[14] = "TELEMTOKEN001";
    const char symbol[8] = { 'T', 'E', 'S', 'T', ' ', ' ', ' ', ' ' };
    auto frame = BuildOuchEnterOrderFrame(orderToken, 'B', 50, symbol, 30);
    ASSERT_EQ(static_cast<ssize_t>(frame.size()),
        send(clientFd, frame.data(), frame.size(), 0));
    close(clientFd);

    OrderEvent accepted{};
    ASSERT_TRUE(WaitForPop(eventQ, accepted)) << "Order was never accepted by the book";

    // match_done_tai_ns is written just after submit_order() returns, which
    // can land a hair after the ACCEPTED event popped above — give it a moment.
    for (int i = 0; i < 200 && trace.match_done_tai_ns == 0; ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }

    EXPECT_NE(0u, trace.ingress_tai_ns) << "NetworkGateway's socket-read timestamp never made it into the arena";
    EXPECT_NE(0u, trace.replica_ingress_tai_ns)
        << "MulticastIngressReceiver's own receipt timestamp never made it into the arena";
    EXPECT_GE(trace.replica_ingress_tai_ns, trace.ingress_tai_ns)
        << "the replica can't receive a packet before the gateway sent it";
    EXPECT_NE(0u, trace.engine_pop_tai_ns) << "MatchingService's queue-pop timestamp never made it into the arena";
    EXPECT_NE(0u, trace.match_done_tai_ns) << "MatchingService's post-submit timestamp never made it into the arena";
    EXPECT_GE(trace.match_done_tai_ns, trace.engine_pop_tai_ns)
        << "match_done_tai_ns and engine_pop_tai_ns are both stamped from the same thread in sequence";
    EXPECT_EQ(0, trace.ext_counters[kPriceLevels])
        << "a lone order into an empty book never calls walk_price_level";
    EXPECT_EQ(0, trace.ext_counters[kRestingOrders])
        << "a lone order into an empty book never calls walk_price_level";

    matchingService.stop();
    receiver.stop();
    gateway.stop();
}

namespace {

// Stands in for LeaderHeartbeatClient's isLeader() (duck-typed, matching
// GtdCancelService's THeartbeatClient template parameter) without needing a
// real heartbeat round-trip against a ReplicaArbiter.
struct FakeLeaderCheck {
    bool leader{ true };
    bool isLeader() const { return leader; }
};

} // namespace

TEST(NetworkIngressPipelineTest, GtdCancelServiceFiresScheduledCancelWithinBoundedWindow) {
    SymbolRegistry registry;
    registry.registerSymbol("TEST");
    OuchProtocolHandler handler(registry);

    NetworkConfig config;
    config.ingressListenPort = 15104;
    config.multicastIp = "239.255.0.4";
    config.multicastPort = 25104;

    NetworkGateway<OuchProtocolHandler, OuchOrderCommand> gateway(
        handler, config, "/tmp/eceo_test_seq_store_gtd.dat", 1024);
    gateway.start();

    SPSCQueue<OuchOrderCommand> inboundQueue;
    MulticastIngressReceiver<OuchOrderCommand> receiver(inboundQueue, config);
    receiver.start();

    SPSCQueue<OrderEvent, 16384> eventQ;
    SPSCQueue<OrderTrace, 16384> traceQ;
    SPSCProducerPolicy<OrderEvent> policy{ eventQ, traceQ };
    OrderBook<SPSCProducerPolicy<OrderEvent>> lob{ policy };

    MatchingService<OuchOrderCommand, OrderBook<SPSCProducerPolicy<OrderEvent>>> matchingService(inboundQueue, lob);
    matchingService.start();

    // The service itself is just another OUCH TCP client of this same
    // gateway — no wiring to OrderBook's own GTD hook needed for this test
    // (that's covered by GoodTillDayTest); here we exercise its real
    // heap/poll/TCP-send machinery end to end. FakeLeaderCheck defaults to
    // leader=true, so this test isn't exercising the gating itself — see
    // GtdCancelServiceDoesNotFireWhenNotLeader for that.
    FakeLeaderCheck fakeLeader;
    GtdCancelService<FakeLeaderCheck> gtdCancelService(config, fakeLeader);
    gtdCancelService.start();

    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    int clientFd = socket(AF_INET, SOCK_STREAM, 0);
    ASSERT_GE(clientFd, 0);
    sockaddr_in serverAddr{};
    serverAddr.sin_family = AF_INET;
    serverAddr.sin_port = htons(config.ingressListenPort);
    inet_pton(AF_INET, "127.0.0.1", &serverAddr.sin_addr);
    ASSERT_EQ(0, connect(clientFd, (sockaddr*)&serverAddr, sizeof(serverAddr)));

    const char orderToken[14] = "GTDSVCTOKEN01";
    const char symbol[8] = { 'T', 'E', 'S', 'T', ' ', ' ', ' ', ' ' };
    // This test only exercises GtdCancelService's own TCP-send machinery via
    // an externally-scheduled cancel below — it doesn't depend on the
    // order's own ORDER_TYPE, so the default (plain LIMIT) is fine here.
    auto frame = BuildOuchEnterOrderFrame(orderToken, 'B', 100, symbol, 40);
    ASSERT_EQ(static_cast<ssize_t>(frame.size()),
        send(clientFd, frame.data(), frame.size(), 0));
    close(clientFd);

    OrderEvent accepted{};
    ASSERT_TRUE(WaitForPop(eventQ, accepted)) << "Order was never accepted";
    ASSERT_EQ(OrderEventType::ACCEPTED, accepted.type);

    // Bypass OrderBook's own 4pm computation — schedule directly for the near
    // future so the test doesn't wait for a real 4pm.
    gtdCancelService.schedule_cancel(orderToken,
        std::chrono::system_clock::now() + std::chrono::milliseconds(50));

    OrderEvent canceled{};
    ASSERT_TRUE(WaitForPop(eventQ, canceled, std::chrono::milliseconds(500)))
        << "GtdCancelService never fired the scheduled cancel within the bounded window";
    EXPECT_EQ(OrderEventType::CANCELED, canceled.type);
    EXPECT_EQ(accepted.order_id, canceled.order_id);

    gtdCancelService.stop();
    matchingService.stop();
    receiver.stop();
    gateway.stop();
}

TEST(NetworkIngressPipelineTest, GtdCancelServiceDoesNotFireWhenNotLeader) {
    SymbolRegistry registry;
    registry.registerSymbol("TEST");
    OuchProtocolHandler handler(registry);

    NetworkConfig config;
    config.ingressListenPort = 15115;
    config.multicastIp = "239.255.0.18";
    config.multicastPort = 25118;

    NetworkGateway<OuchProtocolHandler, OuchOrderCommand> gateway(
        handler, config, "/tmp/eceo_test_seq_store_gtd_notleader.dat", 1024);
    gateway.start();

    SPSCQueue<OuchOrderCommand> inboundQueue;
    MulticastIngressReceiver<OuchOrderCommand> receiver(inboundQueue, config);
    receiver.start();

    SPSCQueue<OrderEvent, 16384> eventQ;
    SPSCQueue<OrderTrace, 16384> traceQ;
    SPSCProducerPolicy<OrderEvent> policy{ eventQ, traceQ };
    OrderBook<SPSCProducerPolicy<OrderEvent>> lob{ policy };

    MatchingService<OuchOrderCommand, OrderBook<SPSCProducerPolicy<OrderEvent>>> matchingService(inboundQueue, lob);
    matchingService.start();

    FakeLeaderCheck fakeLeader;
    fakeLeader.leader = false;
    GtdCancelService<FakeLeaderCheck> gtdCancelService(config, fakeLeader);
    gtdCancelService.start();

    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    int clientFd = socket(AF_INET, SOCK_STREAM, 0);
    ASSERT_GE(clientFd, 0);
    sockaddr_in serverAddr{};
    serverAddr.sin_family = AF_INET;
    serverAddr.sin_port = htons(config.ingressListenPort);
    inet_pton(AF_INET, "127.0.0.1", &serverAddr.sin_addr);
    ASSERT_EQ(0, connect(clientFd, (sockaddr*)&serverAddr, sizeof(serverAddr)));

    const char orderToken[14] = "GTDNOTLEADER1";
    const char symbol[8] = { 'T', 'E', 'S', 'T', ' ', ' ', ' ', ' ' };
    auto frame = BuildOuchEnterOrderFrame(orderToken, 'B', 100, symbol, 40);
    ASSERT_EQ(static_cast<ssize_t>(frame.size()),
        send(clientFd, frame.data(), frame.size(), 0));
    close(clientFd);

    OrderEvent accepted{};
    ASSERT_TRUE(WaitForPop(eventQ, accepted)) << "Order was never accepted";
    ASSERT_EQ(OrderEventType::ACCEPTED, accepted.type);

    gtdCancelService.schedule_cancel(orderToken,
        std::chrono::system_clock::now() + std::chrono::milliseconds(50));

    OrderEvent notCanceled{};
    EXPECT_FALSE(WaitForPop(eventQ, notCanceled, std::chrono::milliseconds(300)))
        << "a non-leader GtdCancelService must not send the cancel";

    // Flip to leader and confirm the gate re-opens — this isn't a permanently
    // closed switch, and a later leadership change should let the next due
    // entry through normally.
    fakeLeader.leader = true;
    const char orderToken2[14] = "GTDNOWLEADER1";
    auto frame2 = BuildOuchEnterOrderFrame(orderToken2, 'S', 25, symbol, 60);
    int clientFd2 = socket(AF_INET, SOCK_STREAM, 0);
    ASSERT_GE(clientFd2, 0);
    ASSERT_EQ(0, connect(clientFd2, (sockaddr*)&serverAddr, sizeof(serverAddr)));
    ASSERT_EQ(static_cast<ssize_t>(frame2.size()),
        send(clientFd2, frame2.data(), frame2.size(), 0));
    close(clientFd2);

    OrderEvent accepted2{};
    ASSERT_TRUE(WaitForPop(eventQ, accepted2)) << "Second order was never accepted";
    ASSERT_EQ(OrderEventType::ACCEPTED, accepted2.type);

    gtdCancelService.schedule_cancel(orderToken2,
        std::chrono::system_clock::now() + std::chrono::milliseconds(50));

    OrderEvent canceled{};
    ASSERT_TRUE(WaitForPop(eventQ, canceled, std::chrono::milliseconds(500)))
        << "GtdCancelService never fired once the gate reopened (leader=true)";
    EXPECT_EQ(OrderEventType::CANCELED, canceled.type);
    EXPECT_EQ(accepted2.order_id, canceled.order_id);

    gtdCancelService.stop();
    matchingService.stop();
    receiver.stop();
    gateway.stop();
}

// TelemetryWraparoundTest lives here, not in the Core repo's own test suite,
// because it drives Core's MulticastIngressReceiver/telemetry-arena machinery
// through OuchOrderCommand — the only concrete command type this codebase
// has today. Core has no protocol-agnostic double to exercise this with in
// isolation; that's a real gap, not a placement choice.
// =====================================================================
// Telemetry arena wraparound detection — g_telemetry_arena_collisions is a
// single process-wide global (like g_telemetry_arena itself), so these
// assert on the DELTA a specific action causes rather than an absolute
// value, immune to whatever earlier tests in this binary already did.
// =====================================================================

TEST(TelemetryWraparoundTest, DetectsCollisionWhenSlotNeverReleased) {
    NetworkConfig config;
    config.multicastIp = "239.255.0.14";
    config.multicastPort = 25114;

    SPSCQueue<OuchOrderCommand> inboundQueue;
    MulticastIngressReceiver<OuchOrderCommand> receiver(inboundQueue, config);
    receiver.start();
    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    int senderFd = socket(AF_INET, SOCK_DGRAM, 0);
    ASSERT_GE(senderFd, 0);
    sockaddr_in destAddr{};
    destAddr.sin_family = AF_INET;
    destAddr.sin_port = htons(config.multicastPort);
    inet_pton(AF_INET, config.multicastIp.c_str(), &destAddr.sin_addr);

    // Large, distinctive trace_ids unlikely to collide with anything any
    // other test in this binary uses (most use small ids like 1-10) — differ
    // by exactly TELEMETRY_POOL_SIZE, so trace_index() maps both to the same
    // slot. sequenceNumber is unrelated and must stay small/sequential —
    // MulticastIngressReceiver treats a jump in IT (not trace_id) as a gap.
    constexpr TraceId firstTrace = 500'000;
    constexpr TraceId secondTrace = firstTrace + static_cast<TraceId>(TELEMETRY_POOL_SIZE);

    auto sendMsg = [&](uint64_t seq, TraceId traceId, const char token[14]) {
        SequencedInboundMessage<OuchOrderCommand> msg{};
        msg.sequenceNumber = seq;
        msg.ingressTaiNs = 1;
        msg.clientSessionId = 1;
        msg.command.trace_id = traceId;
        msg.command.type = CommandType::ENTER_ORDER;
        std::memcpy(msg.command.orderToken, token, 14);
        ASSERT_EQ(static_cast<ssize_t>(sizeof(msg)),
            sendto(senderFd, &msg, sizeof(msg), 0, (sockaddr*)&destAddr, sizeof(destAddr)));
    };

    sendMsg(0, firstTrace, "WRAP-FIRST0001");
    OuchOrderCommand received1{};
    ASSERT_TRUE(WaitForPop(inboundQueue, received1)) << "first message never arrived";

    uint64_t afterFirst = g_telemetry_arena_collisions.load(std::memory_order_relaxed);

    // Second claim of the SAME slot, different trace_id, with no
    // complete_trace() ever called for firstTrace in between — a genuine
    // collision: firstTrace's telemetry is about to be silently stomped.
    sendMsg(1, secondTrace, "WRAP-SECOND001");
    OuchOrderCommand received2{};
    ASSERT_TRUE(WaitForPop(inboundQueue, received2)) << "second message never arrived";

    uint64_t afterSecond = g_telemetry_arena_collisions.load(std::memory_order_relaxed);
    EXPECT_EQ(afterFirst + 1, afterSecond)
        << "reclaiming a still-owned slot without an intervening complete_trace() must count as a collision";

    close(senderFd);
    receiver.stop();
}

TEST(TelemetryWraparoundTest, NoCollisionWhenSlotWasProperlyReleased) {
    NetworkConfig config;
    config.multicastIp = "239.255.0.15";
    config.multicastPort = 25115;

    SPSCQueue<OuchOrderCommand> inboundQueue;
    MulticastIngressReceiver<OuchOrderCommand> receiver(inboundQueue, config);
    receiver.start();
    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    int senderFd = socket(AF_INET, SOCK_DGRAM, 0);
    ASSERT_GE(senderFd, 0);
    sockaddr_in destAddr{};
    destAddr.sin_family = AF_INET;
    destAddr.sin_port = htons(config.multicastPort);
    inet_pton(AF_INET, config.multicastIp.c_str(), &destAddr.sin_addr);

    constexpr TraceId firstTrace = 600'000;
    constexpr TraceId secondTrace = firstTrace + static_cast<TraceId>(TELEMETRY_POOL_SIZE);

    auto sendMsg = [&](uint64_t seq, TraceId traceId, const char token[14]) {
        SequencedInboundMessage<OuchOrderCommand> msg{};
        msg.sequenceNumber = seq;
        msg.ingressTaiNs = 1;
        msg.clientSessionId = 1;
        msg.command.trace_id = traceId;
        msg.command.type = CommandType::ENTER_ORDER;
        std::memcpy(msg.command.orderToken, token, 14);
        ASSERT_EQ(static_cast<ssize_t>(sizeof(msg)),
            sendto(senderFd, &msg, sizeof(msg), 0, (sockaddr*)&destAddr, sizeof(destAddr)));
    };

    sendMsg(0, firstTrace, "RLSD-FIRST0001");
    OuchOrderCommand received1{};
    ASSERT_TRUE(WaitForPop(inboundQueue, received1)) << "first message never arrived";

    // Properly release the slot, same as OrderBook does on real trace
    // completion, before the second claim arrives.
    std::vector<OrderEvent> events;
    std::vector<OrderTrace> traces;
    TestingPolicy<OrderEvent> policy{ events, traces };
    complete_trace(policy, firstTrace);

    uint64_t afterRelease = g_telemetry_arena_collisions.load(std::memory_order_relaxed);

    sendMsg(1, secondTrace, "RLSD-SECOND001");
    OuchOrderCommand received2{};
    ASSERT_TRUE(WaitForPop(inboundQueue, received2)) << "second message never arrived";

    uint64_t afterSecond = g_telemetry_arena_collisions.load(std::memory_order_relaxed);
    EXPECT_EQ(afterRelease, afterSecond)
        << "a properly-released slot must not register as a collision when legitimately reclaimed";

    close(senderFd);
    receiver.stop();
}
