#pragma once
#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <new>
#include <stdexcept>
#include <sys/mman.h>

// The resting orders of one book, by order token: the only way a cancel or a replace finds the order it
// names. Owned and touched only by the matching thread, so it needs no synchronization.
//
// It holds live orders only. OrderBook inserts an entry when an order comes to rest and erases it when
// the order leaves the book (filled, canceled or replaced), so it never holds more than the book's two
// pools and a run can last indefinitely. Which slot an entry sits in never affects what the book does
// (a lookup always confirms the token itself), so replicas need not resize at the same moment.
//
// Why it resizes. A lookup costs what its cache line costs. With few live orders in a big table every
// entry sits on its own line and every new token lands on a cold one, so the table is kept about as small
// as its live orders allow: a book of a hundred orders touches a 128 KB table that stays in L2.
//
// Layout and rules, chosen for the matching thread's latency:
//   - A slot is 8 bytes: the low 32 bits of the token's hash (its "tag") and a Ref to the order. The
//     token itself stays on the Order, which a cancel or replace reads anyway.
//   - Open addressing with linear probing, at most half full, so a probe almost always ends in its home
//     slot or the next one. Outside a resize, deletion shifts later entries of the run back (no
//     tombstones), so probe runs never grow with churn.
//   - Two tables of the largest size are allocated, emptied and faulted in up front (on huge pages when
//     the kernel agrees), so a resize never allocates. The active size is a mask over one of them.
//   - It grows to double when an insert would pass half full, and shrinks to half when fewer than 1/16
//     of its slots are used, never below the minimum. The gap between the two keeps it from flip-flopping.
//   - A resize copies entries to the other table a few at a time (step()), oldest slot first, while
//     lookups check the new table and then the part of the old one not yet copied. The work is meant to
//     run while the matching thread is idle (OrderBook::on_idle). A mutation during a resize also does a
//     unit of it, and two when idle time has not kept up, which is enough to finish before the new table
//     itself would need to resize, and one otherwise so a resize always ends; see backstop().
//   - During a resize an erase in the old table leaves a tombstone, so no entry is shifted behind the
//     copy cursor. The old table is emptied again (a few cache lines per step) before it is reused.
class LiveOrderIndex {
public:
    // Which order an entry points to: OrderBook packs the book side and the pool slot into it.
    using Ref = std::uint32_t;
    static constexpr Ref NO_ORDER = UINT32_MAX;

    // 2^20 slots: four times the 262,144 orders one book side can hold, so with both sides full the
    // largest table is half full. 2^14 slots (128 KB) is the smallest it shrinks to.
    static constexpr std::size_t DEFAULT_MAX_BUCKETS = std::size_t{ 1 } << 20;
    static constexpr std::size_t DEFAULT_MIN_BUCKETS = std::size_t{ 1 } << 14;

    // Both counts must be powers of two, 8 <= minBuckets <= maxBuckets <= 2^32 (a slot's home bucket is
    // read from its 32-bit tag). At most maxBuckets / 2 entries fit.
    explicit LiveOrderIndex(std::size_t maxBuckets = DEFAULT_MAX_BUCKETS, std::size_t minBuckets = DEFAULT_MIN_BUCKETS)
        : m_maxBuckets(checkedCount(maxBuckets)), m_minBuckets(checkedCount(minBuckets)),
          m_tables{ allocate(m_maxBuckets), allocate(m_maxBuckets) } {
        if (m_minBuckets > m_maxBuckets) throw std::invalid_argument("LiveOrderIndex min bucket count exceeds max");
        m_new = m_tables[0].get();
        m_newMask = m_minBuckets - 1;
    }

    // Where find() reports that nothing matched.
    static constexpr std::size_t NOT_FOUND = SIZE_MAX;

    // The 32-bit tag of a 14-byte order token: the low half of a 64-bit hash. Its low bits pick the home
    // slot, so the tag is all an entry needs to be found or erased again; Order keeps it next to the token.
    [[nodiscard]] static std::uint32_t tag_of(const char token[14]) noexcept {
        // Two whole 8-byte loads (bytes 0-7 and 6-13, overlapping) rather than an 8-, a 4- and a 2-byte one:
        // narrower loads that cut across the stores that just wrote the token cannot be forwarded from them.
        std::uint64_t hi, lo;
        std::memcpy(&hi, token, 8);
        std::memcpy(&lo, token + 6, 8);
        return static_cast<std::uint32_t>(mix(hi) ^ mix(lo ^ 0x9e3779b97f4a7c15ULL)); // two chains, run in parallel
    }

    // Starts loading the slot a probe for this tag begins at. Hint only.
    void prefetch(std::uint32_t tag) const noexcept { __builtin_prefetch(&m_new[tag & m_newMask]); }

    // The position of the entry with this tag for which isMatch(ref) is true, or NOT_FOUND. isMatch checks
    // the token on the order the Ref points to. A position stays valid until the next insert, erase or step.
    template <typename IsMatch>
    [[nodiscard]] std::size_t find(std::uint32_t tag, IsMatch&& isMatch) const noexcept {
        const std::size_t at = findNew(tag, isMatch);
        if (at != NOT_FOUND || m_phase != Phase::COPYING) return at;
        const std::size_t old = findOld(tag, isMatch);
        return old == NOT_FOUND ? NOT_FOUND : (old | OLD_POSITION);
    }

    [[nodiscard]] Ref ref_at(std::size_t position) const noexcept {
        return (position & OLD_POSITION) ? m_old[position & ~OLD_POSITION].ref : m_new[position].ref;
    }

    // Points the token's entry at ref, adding the entry if the token has none. When a live order already
    // has the token (isMatch(ref) true for its entry), the entry moves to the new order and the old one
    // can no longer be found by token, the same as a client reusing a token always did here.
    template <typename IsMatch>
    void insert_or_repoint(std::uint32_t tag, Ref ref, IsMatch&& isMatch) {
        // One probe finds either the token's entry or the empty slot a new entry goes in.
        std::size_t i = tag & m_newMask;
        for (;; i = (i + 1) & m_newMask) {
            Slot& slot = m_new[i];
            if (slot.ref == NO_ORDER) break;
            if (slot.tag == tag && isMatch(slot.ref)) {
                slot.ref = ref;
                return;
            }
        }
        if (m_phase == Phase::COPYING) {
            // Not in the new table, but maybe in the part of the old one not yet copied: retire it there,
            // and add it to the new table below like any new entry.
            const std::size_t old = findOld(tag, isMatch);
            if (old != NOT_FOUND) {
                m_old[old].ref = TOMBSTONE;
                --m_oldLive;
                --m_size;
            }
        }
        // Only an entry that is really new needs room (a full index can still repoint). Making room may
        // finish or begin a resize, which changes the table inserts go to, so the slot is found again.
        if (m_size + 1 > bucketCount() / 2) {
            makeRoom();
            insertNew(tag, ref);
        }
        else {
            m_new[i] = Slot{ tag, ref };
        }
        ++m_size;
        backstop();
    }

    // Removes the entry at a position find() returned.
    void erase_at(std::size_t position) noexcept {
        if (position & OLD_POSITION) {
            m_old[position & ~OLD_POSITION].ref = TOMBSTONE;
            --m_oldLive;
        }
        else {
            eraseNewAt(position);
        }
        --m_size;
        afterErase();
    }

    // Removes the entry for ref, which was inserted with this tag. False if there is none (its token was
    // since taken over by another order).
    bool erase(std::uint32_t tag, Ref ref) noexcept {
        for (std::size_t i = tag & m_newMask;; i = (i + 1) & m_newMask) {
            const Ref at = m_new[i].ref;
            if (at == ref) {
                erase_at(i);
                return true;
            }
            if (at == NO_ORDER) break;
        }
        if (m_phase != Phase::COPYING) return false;
        for (std::size_t i = tag & m_oldMask;; i = (i + 1) & m_oldMask) {
            const Ref at = m_old[i].ref;
            if (at == NO_ORDER) return false;
            if (at == ref && i >= m_cursor) {
                erase_at(i | OLD_POSITION);
                return true;
            }
        }
    }

    // Does up to `units` of an ongoing resize: copying one entry, scanning 32 old slots or emptying 256 is
    // one unit. A no-op outside a resize. OrderBook calls it while the matching thread is idle.
    void step(std::size_t units) noexcept {
        while (units != 0 && m_phase != Phase::STEADY) {
            if (m_phase == Phase::COPYING) {
                if (m_cursor == m_oldMask + 1) {
                    m_phase = Phase::CLEANING;
                    m_cleaned = 0;
                    continue;
                }
                const Slot slot = m_old[m_cursor++];
                if (slot.ref != NO_ORDER && slot.ref != TOMBSTONE) {
                    insertNew(slot.tag, slot.ref);
                    --m_oldLive;
                    --units;
                }
                else if ((m_cursor & 31) == 0) {
                    --units;
                }
            }
            else {
                const std::size_t n = std::min<std::size_t>(256, m_oldMask + 1 - m_cleaned);
                std::memset(static_cast<void*>(m_old + m_cleaned), 0xFF, n * sizeof(Slot));
                m_cleaned += n;
                --units;
                if (m_cleaned == m_oldMask + 1) {
                    m_phase = Phase::STEADY;
                    m_old = nullptr;
                }
            }
        }
    }

    [[nodiscard]] std::size_t size() const noexcept { return m_size; }
    [[nodiscard]] std::size_t capacity() const noexcept { return m_maxBuckets / 2; }
    [[nodiscard]] std::size_t bucketCount() const noexcept { return m_newMask + 1; }
    [[nodiscard]] bool resizing() const noexcept { return m_phase != Phase::STEADY; }
    // Resizes begun, and how many of them a mutation had to finish all at once (should stay 0).
    [[nodiscard]] std::uint64_t resizes() const noexcept { return m_resizes; }
    [[nodiscard]] std::uint64_t forced_finishes() const noexcept { return m_forcedFinishes; }

private:
    struct Slot {
        std::uint32_t tag; // tag_of(token); the home slot is tag & mask
        Ref ref;           // NO_ORDER marks an empty slot, TOMBSTONE an erased one (old table only)
    };
    static_assert(sizeof(Slot) == 8);

    // OrderBook's Refs are a pool slot below 2^18, with bit 31 for the ask side, so this is never one.
    static constexpr Ref TOMBSTONE = UINT32_MAX - 1;
    // Marks a position in the old table. Positions in the new table are below 2^32.
    static constexpr std::size_t OLD_POSITION = std::size_t{ 1 } << 63;

    enum class Phase : std::uint8_t { STEADY, COPYING, CLEANING };

    template <typename IsMatch>
    [[nodiscard]] std::size_t findNew(std::uint32_t tag, IsMatch& isMatch) const noexcept {
        for (std::size_t i = tag & m_newMask;; i = (i + 1) & m_newMask) {
            const Slot& slot = m_new[i];
            if (slot.ref == NO_ORDER) return NOT_FOUND;
            if (slot.tag == tag && isMatch(slot.ref)) return i;
        }
    }

    // Only the slots at or past the copy cursor count: the ones before it are already in the new table.
    // The old table gains no entries during a resize, so a probe always reaches an empty slot.
    template <typename IsMatch>
    [[nodiscard]] std::size_t findOld(std::uint32_t tag, IsMatch& isMatch) const noexcept {
        for (std::size_t i = tag & m_oldMask;; i = (i + 1) & m_oldMask) {
            const Slot& slot = m_old[i];
            if (slot.ref == NO_ORDER) return NOT_FOUND;
            if (i >= m_cursor && slot.ref != TOMBSTONE && slot.tag == tag && isMatch(slot.ref)) return i;
        }
    }

    void insertNew(std::uint32_t tag, Ref ref) noexcept {
        std::size_t i = tag & m_newMask;
        while (m_new[i].ref != NO_ORDER) i = (i + 1) & m_newMask;
        m_new[i] = Slot{ tag, ref };
    }

    // Backward-shift deletion: walk the rest of the probe run and move back every entry that the hole now
    // sits between its home slot and where it is, so no lookup ever stops early.
    void eraseNewAt(std::size_t hole) noexcept {
        for (std::size_t next = (hole + 1) & m_newMask;; next = (next + 1) & m_newMask) {
            const Slot& slot = m_new[next];
            if (slot.ref == NO_ORDER) break;
            const std::size_t home = slot.tag & m_newMask;
            if (((next - home) & m_newMask) >= ((next - hole) & m_newMask)) {
                m_new[hole] = slot;
                hole = next;
            }
        }
        m_new[hole] = Slot{ UINT32_MAX, NO_ORDER };
    }

    // An insert would pass half full: start growing, finishing a resize still under way first.
    void makeRoom() {
        if (m_phase != Phase::STEADY) {
            ++m_forcedFinishes; // the backstop should make this unreachable
            step(SIZE_MAX);
            if (m_size + 1 <= bucketCount() / 2) return;
        }
        if (bucketCount() == m_maxBuckets) {
            // OrderBook never gets here: the largest table has room for both pools twice over.
            throw std::logic_error("LiveOrderIndex is full");
        }
        begin(bucketCount() * 2);
    }

    void afterErase() noexcept {
        if (m_phase == Phase::STEADY) {
            if (bucketCount() > m_minBuckets && m_size < bucketCount() / 16) begin(bucketCount() / 2);
            return;
        }
        backstop();
    }

    // Moves to the other table at the given size. Its slots are all empty: each table is emptied after it
    // was last the old one, and was empty to begin with.
    void begin(std::size_t buckets) noexcept {
        m_old = m_new;
        m_oldMask = m_newMask;
        m_active ^= 1;
        m_new = m_tables[m_active].get();
        m_newMask = buckets - 1;
        m_cursor = 0;
        m_oldLive = m_size;
        m_phase = Phase::COPYING;
        ++m_resizes;
    }

    // Keeps a resize moving, and ahead of the inserts that could need the next one. Every mutation during
    // a resize does one unit, so a resize ends even on a matching thread that is never idle (a resize left
    // half done would make every lookup check two tables). `headroom` is how many inserts the new table
    // takes before it is half full and `remaining` bounds the work left, in step() units: once remaining
    // passes headroom a mutation does two units, which ends the resize within the headroom left.
    void backstop() noexcept {
        if (m_phase == Phase::STEADY) return;
        const std::size_t oldBuckets = m_oldMask + 1;
        std::size_t remaining = (oldBuckets - m_cleaned) / 256 + 1;
        if (m_phase == Phase::COPYING) remaining = m_oldLive + (oldBuckets - m_cursor) / 32 + oldBuckets / 256 + 2;
        const std::size_t half = bucketCount() / 2;
        const std::size_t headroom = half > m_size ? half - m_size : 0;
        step(remaining > headroom ? 2 : 1);
    }

    static std::uint64_t mix(std::uint64_t x) noexcept {
        x ^= x >> 30;
        x *= 0xbf58476d1ce4e5b9ULL;
        x ^= x >> 27;
        x *= 0x94d049bb133111ebULL;
        x ^= x >> 31;
        return x;
    }

    static std::size_t checkedCount(std::size_t bucketCount) {
        if (bucketCount < 8 || (bucketCount & (bucketCount - 1)) != 0 || bucketCount > (std::size_t{ 1 } << 32)) {
            throw std::invalid_argument("LiveOrderIndex bucket counts must be powers of two in [8, 2^32]");
        }
        return bucketCount;
    }

    static constexpr std::size_t HUGE_PAGE_BYTES = 2u << 20;

    // An empty slot is all ones (ref == NO_ORDER), so a table is emptied with memset.
    using TablePtr = std::unique_ptr<Slot[], void (*)(Slot*)>;

    static TablePtr allocate(std::size_t bucketCount) {
        const std::size_t bytes = bucketCount * sizeof(Slot);
        if (bytes < HUGE_PAGE_BYTES) {
            Slot* table = new Slot[bucketCount];
            std::memset(static_cast<void*>(table), 0xFF, bytes);
            return TablePtr(table, [](Slot* p) { delete[] p; });
        }
        void* memory = std::aligned_alloc(HUGE_PAGE_BYTES, bytes); // bytes is a multiple of 2 MiB here
        if (!memory) throw std::bad_alloc();
        madvise(memory, bytes, MADV_HUGEPAGE); // advisory: the table works on ordinary pages if the kernel declines
        std::memset(memory, 0xFF, bytes);      // empty every slot, and touch every page now rather than on the hot path
        return TablePtr(static_cast<Slot*>(memory), [](Slot* p) { std::free(p); });
    }

    std::size_t m_maxBuckets;
    std::size_t m_minBuckets;
    TablePtr m_tables[2];

    // The table inserts go to (the only one outside a resize).
    Slot* m_new;
    std::size_t m_newMask;
    // During a resize: the table being copied from, how far the copy has got, how many of its entries
    // past that point are still live, and (once copied) how much of it has been emptied again.
    Slot* m_old{ nullptr };
    std::size_t m_oldMask{ 0 };
    std::size_t m_cursor{ 0 };
    std::size_t m_oldLive{ 0 };
    std::size_t m_cleaned{ 0 };
    Phase m_phase{ Phase::STEADY };
    int m_active{ 0 };

    std::size_t m_size{ 0 };
    std::uint64_t m_resizes{ 0 };
    std::uint64_t m_forcedFinishes{ 0 };
};
