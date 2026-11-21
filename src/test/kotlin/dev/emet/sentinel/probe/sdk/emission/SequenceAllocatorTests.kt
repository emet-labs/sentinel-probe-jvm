package dev.emet.sentinel.probe.sdk.emission

import org.junit.jupiter.api.Test
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CountDownLatch
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicLong
import kotlin.concurrent.thread
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNull
import kotlin.test.assertTrue

class SequenceAllocatorTests {
    private val startMillis = 1_794_000_000_000L
    private val clock = AtomicLong(startMillis * NANOS_PER_MILLI)

    private fun allocator(
        epoch: Long? = null,
        previousEpoch: Long? = null,
    ): SequenceAllocator = SequenceAllocator(nowUnixNanos = clock::get, epoch = epoch, previousEpoch = previousEpoch)

    private fun setClockMillis(millis: Long) = clock.set(millis * NANOS_PER_MILLI)

    @Test
    fun `the epoch is the clock in Unix milliseconds`() {
        clock.set(startMillis * NANOS_PER_MILLI + 999_999L)
        val sequence = allocator()
        assertEquals(startMillis, sequence.epoch())
        assertEquals(Slot(startMillis, 1L), sequence.allocate())
    }

    @Test
    fun `an explicit epoch overrides the clock`() {
        assertEquals(Slot(42L, 1L), allocator(epoch = 42L).allocate())
    }

    @Test
    fun `a previous epoch the clock is ahead of keeps the clock`() {
        assertEquals(startMillis, allocator(previousEpoch = startMillis - 60_000L).epoch())
    }

    @Test
    fun `a previous epoch the clock is behind takes previous plus one`() {
        assertEquals(startMillis + 1L, allocator(previousEpoch = startMillis).epoch())
        assertEquals(startMillis + 60_001L, allocator(previousEpoch = startMillis + 60_000L).epoch())
    }

    @Test
    fun `an override that is not greater than the previous epoch is refused`() {
        val equal = assertFailsWith<SequenceException> { allocator(epoch = 100L, previousEpoch = 100L) }
        assertEquals(SequenceException.EPOCH_NOT_GREATER, equal.code)
        val lower = assertFailsWith<SequenceException> { allocator(epoch = 50L, previousEpoch = 100L) }
        assertEquals(SequenceException.EPOCH_NOT_GREATER, lower.code)
        assertEquals(101L, allocator(epoch = 101L, previousEpoch = 100L).epoch())
    }

    @Test
    fun `negative epochs are refused at construction`() {
        assertFailsWith<IllegalArgumentException> { allocator(epoch = -1L) }
        assertFailsWith<IllegalArgumentException> { allocator(previousEpoch = -1L) }
    }

    @Test
    fun `a fresh epoch declares zero with no filtered range and no previous epoch`() {
        val declaration = allocator().declaration()
        assertEquals(SequenceDeclaration(startMillis, 0L, 0L, emptyList(), null, attempted = 0L), declaration)
        assertEquals(0L, allocator().highestAllocated())
    }

    @Test
    fun `allocation numbers slots from one within the epoch`() {
        val sequence = allocator()
        assertEquals(listOf(1L, 2L, 3L), List(3) { sequence.allocate().number })
        assertEquals(3L, sequence.highestAllocated())
        assertEquals(EpochDeclaration(startMillis, 3L, 0L), sequence.declaration().epochDeclaration())
    }

    @Test
    fun `complete through advances only over a whole exported prefix`() {
        val sequence = allocator()
        val slots = List(3) { sequence.allocate() }
        sequence.markExported(slots[2])
        assertEquals(0L, sequence.declaration().completeThrough)
        sequence.markExported(slots[0])
        assertEquals(1L, sequence.declaration().completeThrough)
        sequence.markExported(slots[1])
        assertEquals(3L, sequence.declaration().completeThrough)
    }

    @Test
    fun `a failed export stalls the prefix until the slot is exported`() {
        val sequence = allocator()
        val slots = List(3) { sequence.allocate() }
        sequence.markExported(slots[0])
        sequence.markFailed(slots[1])
        sequence.markExported(slots[2])
        assertEquals(1L, sequence.declaration().completeThrough)
        sequence.markExported(slots[1])
        assertEquals(3L, sequence.declaration().completeThrough)
    }

    @Test
    fun `a filtered slot stalls the prefix and records its Filter epoch`() {
        val sequence = allocator()
        val slots = List(3) { sequence.allocate() }
        sequence.markExported(slots[0])
        sequence.markFiltered(slots[1], 4L)
        sequence.markExported(slots[2])
        val declaration = sequence.declaration()
        assertEquals(1L, declaration.completeThrough)
        assertEquals(listOf(FilteredRange(2L, 2L, 4L)), declaration.filtered)
        sequence.markExported(slots[1])
        assertEquals(1L, sequence.declaration().completeThrough, "FILTERED is terminal until #542")
    }

    @Test
    fun `adjacent filtered slots merge only within one Filter epoch`() {
        val sequence = allocator()
        val slots = List(7) { sequence.allocate() }
        sequence.markFiltered(slots[3], 4L)
        sequence.markFiltered(slots[1], 4L)
        sequence.markFiltered(slots[2], 4L)
        sequence.markFiltered(slots[4], 5L)
        sequence.markFiltered(slots[6], 5L)
        assertEquals(
            listOf(FilteredRange(2L, 4L, 4L), FilteredRange(5L, 5L, 5L), FilteredRange(7L, 7L, 5L)),
            sequence.declaration().filtered,
        )
    }

    @Test
    fun `marks for unknown, foreign or settled slots are no-ops`() {
        val sequence = allocator()
        val first = sequence.allocate()
        val second = sequence.allocate()
        sequence.markExported(Slot(first.epoch + 1L, 1L))
        sequence.markExported(Slot(first.epoch, 3L))
        sequence.markExported(Slot(first.epoch, 0L))
        assertEquals(0L, sequence.declaration().completeThrough)
        sequence.markExported(first)
        sequence.markFailed(first)
        sequence.markFiltered(first, 1L)
        assertEquals(1L, sequence.declaration().completeThrough)
        assertEquals(emptyList(), sequence.declaration().filtered)
        sequence.markFiltered(second, 2L)
        sequence.markFailed(second)
        sequence.markExported(second)
        assertEquals(1L, sequence.declaration().completeThrough)
        assertEquals(listOf(FilteredRange(2L, 2L, 2L)), sequence.declaration().filtered)
    }

    @Test
    fun `a failed slot cannot be marked filtered`() {
        val sequence = allocator()
        val slot = sequence.allocate()
        sequence.markFailed(slot)
        sequence.markFiltered(slot, 1L)
        assertEquals(emptyList(), sequence.declaration().filtered)
    }

    @Test
    fun `declaration never seals and the next allocation stays in the epoch`() {
        val sequence = allocator()
        sequence.markExported(sequence.allocate())
        sequence.declaration()
        assertEquals(Slot(startMillis, 2L), sequence.allocate())
    }

    @Test
    fun `declare with a slot in flight does not seal`() {
        val sequence = allocator()
        sequence.allocate()
        assertEquals(EpochDeclaration(startMillis, 1L, 0L), sequence.declare().epochDeclaration())
        assertEquals(Slot(startMillis, 2L), sequence.allocate())
    }

    @Test
    fun `a declared close seals the epoch and the next allocation rolls`() {
        val sequence = allocator()
        sequence.markExported(sequence.allocate())
        assertEquals(EpochDeclaration(startMillis, 1L, 1L), sequence.declare().epochDeclaration())
        assertEquals(Slot(startMillis + 1L, 1L), sequence.allocate())
        val rolled = sequence.declaration()
        assertEquals(EpochDeclaration(startMillis, 1L, 1L), rolled.previous?.withoutChain())
        assertEquals(EpochDeclaration(startMillis + 1L, 1L, 0L), rolled.epochDeclaration())
    }

    @Test
    fun `the roll takes the clock when it is ahead of the next epoch`() {
        val sequence = allocator()
        sequence.markExported(sequence.allocate())
        sequence.declare()
        setClockMillis(startMillis + 60_000L)
        assertEquals(Slot(startMillis + 60_000L, 1L), sequence.allocate())
    }

    @Test
    fun `an empty epoch declared closed rolls on the next allocation`() {
        val sequence = allocator()
        assertEquals(EpochDeclaration(startMillis, 0L, 0L), sequence.declare().epochDeclaration())
        assertEquals(Slot(startMillis + 1L, 1L), sequence.allocate())
        assertEquals(EpochDeclaration(startMillis, 0L, 0L), sequence.declaration().previous?.withoutChain())
    }

    @Test
    fun `after the roll a mark for the closed epoch is a no-op`() {
        val sequence = allocator()
        assertNull(sequence.declaration().previous)
        val slot = sequence.allocate()
        sequence.markFailed(slot)
        sequence.markExported(slot)
        sequence.declare()
        val next = sequence.allocate()
        sequence.markFiltered(next, 2L)
        assertEquals(listOf(FilteredRange(1L, 1L, 2L)), sequence.declaration().filtered)
        sequence.markExported(slot)
        assertEquals(EpochDeclaration(startMillis + 1L, 1L, 0L), sequence.declaration().epochDeclaration())
        assertEquals(EpochDeclaration(startMillis, 1L, 1L), sequence.declaration().previous?.withoutChain())
    }

    @Test
    fun `an epoch past the maximum is an overflow, never a wrap`() {
        val rolled = allocator(epoch = Long.MAX_VALUE)
        rolled.declare()
        val roll = assertFailsWith<SequenceException> { rolled.allocate() }
        assertEquals(SequenceException.SEQUENCE_OVERFLOW, roll.code)
        assertEquals(Long.MAX_VALUE, rolled.epoch())
        val restart = assertFailsWith<SequenceException> { allocator(previousEpoch = Long.MAX_VALUE) }
        assertEquals(SequenceException.SEQUENCE_OVERFLOW, restart.code)
    }

    @Test
    fun `no slot is ever allocated in an epoch whose close was declared`() {
        // I3: allocation and declare() race on the one lock. Either declare() sees the slot in
        // flight, or the allocation opens a new epoch; a slot never lands in a closed epoch.
        val sequence = allocator()
        val workers = 4
        val perWorker = 2_000
        val slots = ConcurrentHashMap.newKeySet<Slot>()
        val closed = ConcurrentHashMap<Long, Long>()
        val done = AtomicBoolean(false)
        val ready = CountDownLatch(workers + 1)
        val declarer =
            thread {
                ready.countDown()
                ready.await()
                while (!done.get()) {
                    val declaration = sequence.declare()
                    if (declaration.completeThrough == declaration.lastEmitted) {
                        closed[declaration.epoch] = declaration.lastEmitted
                    }
                }
            }
        val threads =
            List(workers) {
                thread {
                    ready.countDown()
                    ready.await()
                    repeat(perWorker) {
                        val slot = sequence.allocate()
                        assertTrue(slots.add(slot), "slot $slot allocated twice")
                        sequence.markExported(slot)
                    }
                }
            }
        threads.forEach { it.join() }
        done.set(true)
        declarer.join()
        assertEquals(workers * perWorker, slots.size)
        for (slot in slots) {
            val close = closed[slot.epoch] ?: continue
            assertTrue(slot.number <= close, "slot $slot was allocated after epoch ${slot.epoch} closed at $close")
        }
    }

    // --- Epoch chain (ADR-0024 amendment, formal/wire-spec.md section 5) ---

    private fun sealedEpoch(sequence: SequenceAllocator): Slot {
        sequence.noteAttempt()
        val slot = sequence.allocate()
        sequence.markExported(slot)
        sequence.declare()
        return slot
    }

    @Test
    fun `C1 a hook entry counts before allocation and allocate never counts again`() {
        val sequence = allocator()
        sequence.noteAttempt()
        sequence.allocate()
        assertEquals(1L, sequence.declaration().attempted)
        sequence.noteAttempt()
        sequence.noteAttempt()
        sequence.allocate()
        assertEquals(3L, sequence.declaration().attempted)
        assertEquals(2L, sequence.declaration().lastEmitted)
    }

    @Test
    fun `C1 a lost attempt shows attempted above last emitted`() {
        val sequence = allocator()
        sequence.noteAttempt()
        sequence.markExported(sequence.allocate())
        sequence.noteAttempt() // the hook entry fails before allocate()
        val declaration = sequence.declaration()
        assertEquals(2L, declaration.attempted)
        assertEquals(1L, declaration.lastEmitted)
    }

    @Test
    fun `C1 a lost attempt across a seal lands in the next epoch and leaves the sealed one exact`() {
        val sequence = allocator()
        sealedEpoch(sequence)
        sequence.noteAttempt() // sealed: rolls exactly as allocate() would
        val rolled = sequence.declaration()
        assertEquals(startMillis + 1L, rolled.epoch)
        assertEquals(1L, rolled.attempted)
        assertEquals(0L, rolled.lastEmitted)
        assertEquals(startMillis, rolled.predecessorEpoch)
        val closing = rolled.previous!!
        assertEquals(1L, closing.attempted)
        assertEquals(closing.lastEmitted, closing.attempted)
    }

    @Test
    fun `an allocation the host made without noteAttempt never declares attempted below last emitted`() {
        val sequence = allocator()
        sequence.allocate()
        sequence.allocate()
        assertEquals(2L, sequence.declaration().attempted)
    }

    @Test
    fun `C2 sealed at is the producer clock at the first closing declaration and never moves`() {
        val sequence = allocator()
        sequence.noteAttempt()
        val slot = sequence.allocate()
        assertNull(sequence.declare().sealedAtUnixNanos)
        sequence.markExported(slot)
        setClockMillis(startMillis + 5L)
        val sealed = sequence.declare().sealedAtUnixNanos
        assertEquals((startMillis + 5L) * NANOS_PER_MILLI, sealed)
        setClockMillis(startMillis + 900L)
        assertEquals(sealed, sequence.declare().sealedAtUnixNanos)
        assertEquals(sealed, sequence.declaration().sealedAtUnixNanos)
    }

    // C2 amended 2026-11-15: an epoch seals only when attempted == last_emitted.

    @Test
    fun `C2 a heartbeat between note attempt and allocate does not seal`() {
        val sequence = allocator()
        sequence.noteAttempt()
        val during = sequence.declare()
        assertNull(during.sealedAtUnixNanos)
        assertEquals(Triple(0L, 0L, 1L), Triple(during.lastEmitted, during.completeThrough, during.attempted))
        assertEquals(Slot(startMillis, 1L), sequence.allocate())
        assertNull(sequence.declare().sealedAtUnixNanos)
    }

    @Test
    fun `C2 the epoch stays open with complete through equal last while attempted is above last`() {
        val sequence = allocator()
        sequence.noteAttempt()
        val first = sequence.allocate()
        sequence.noteAttempt()
        sequence.markExported(first)
        val open = sequence.declare()
        assertEquals(Triple(1L, 1L, 2L), Triple(open.lastEmitted, open.completeThrough, open.attempted))
        assertNull(open.sealedAtUnixNanos)
        val second = sequence.allocate()
        assertEquals(Slot(startMillis, 2L), second)
        sequence.markExported(second)
        val closed = sequence.declare()
        assertTrue(closed.sealedAtUnixNanos != null)
        assertEquals(closed.lastEmitted, closed.attempted)
    }

    @Test
    fun `C2 a lost attempt keeps the epoch open so a sealed epoch never has attempted above last`() {
        val sequence = allocator()
        sequence.noteAttempt()
        val slot = sequence.allocate()
        sequence.noteAttempt()
        sequence.markExported(slot)
        repeat(3) {
            val d = sequence.declare()
            assertNull(d.sealedAtUnixNanos)
            assertTrue(d.attempted!! > d.lastEmitted)
        }
    }

    @Test
    fun `C2 an idle epoch with no attempts still seals`() {
        assertEquals(startMillis * NANOS_PER_MILLI, allocator().declare().sealedAtUnixNanos)
    }

    @Test
    fun `C2 and C7 sealed at never steps backwards when the clock does`() {
        val first = allocator()
        sealedEpoch(first)
        val sealed = first.declaration().sealedAtUnixNanos!!
        first.noteAttempt()
        first.allocate()
        setClockMillis(startMillis - 10_000L)
        first.markExported(Slot(first.epoch(), 1L))
        val second = first.declare()
        assertTrue(second.sealedAtUnixNanos!! >= sealed)
    }

    @Test
    fun `C3 a roll sets the predecessor and keeps the closing declaration unchanged`() {
        val sequence = allocator()
        sealedEpoch(sequence)
        val sealedDeclaration = sequence.declaration().currentEpoch()
        sequence.noteAttempt()
        sequence.allocate()
        setClockMillis(startMillis + 77L)
        val rolled = sequence.declare()
        assertEquals(startMillis, rolled.predecessorEpoch)
        assertNull(rolled.sealedAtUnixNanos)
        assertEquals(sealedDeclaration, rolled.previous)
        assertEquals(null, sealedDeclaration.predecessorEpoch)
        sequence.markExported(Slot(rolled.epoch, 1L))
        sequence.declare()
        sequence.noteAttempt()
        val third = sequence.declaration()
        assertEquals(startMillis + 1L, third.predecessorEpoch)
        assertEquals(startMillis + 1L, third.previous!!.epoch)
        assertEquals(startMillis, third.previous!!.predecessorEpoch)
        assertTrue(third.previous!!.sealedAtUnixNanos != null)
    }

    @Test
    fun `C4 restart sets the predecessor only when a previous epoch was persisted`() {
        assertEquals(100L, allocator(previousEpoch = 100L).declaration().predecessorEpoch)
        assertNull(allocator().declaration().predecessorEpoch)
        assertEquals(100L, allocator(epoch = 200L, previousEpoch = 100L).declaration().predecessorEpoch)
        assertNull(allocator(epoch = 200L).declaration().predecessorEpoch)
        // attempted is not persisted: a restarted allocator starts at zero.
        assertEquals(0L, allocator(previousEpoch = 100L).declaration().attempted)
    }

    @Test
    fun `C1 an attempt on an overflowing roll is a SequenceException`() {
        val rolled = allocator(epoch = Long.MAX_VALUE)
        rolled.declare()
        assertEquals(SequenceException.SEQUENCE_OVERFLOW, assertFailsWith<SequenceException> { rolled.noteAttempt() }.code)
        assertEquals(0L, rolled.declaration().attempted)
    }

    @Test
    fun `attempted is never below last emitted under contention`() {
        val sequence = allocator()
        val threads =
            List(4) {
                thread {
                    repeat(1_000) {
                        sequence.noteAttempt()
                        if (it % 3 != 0) sequence.markExported(sequence.allocate())
                        val declaration = sequence.declaration()
                        assertTrue(declaration.attempted!! >= declaration.lastEmitted)
                    }
                }
            }
        threads.forEach { it.join() }
    }

    private fun EpochDeclaration.withoutChain(): EpochDeclaration = EpochDeclaration(epoch, lastEmitted, completeThrough)

    private fun SequenceDeclaration.epochDeclaration(): EpochDeclaration = EpochDeclaration(epoch, lastEmitted, completeThrough)

    private companion object {
        const val NANOS_PER_MILLI = 1_000_000L
    }
}
