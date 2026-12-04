package dev.emet.sentinel.probe.sdk.otlp

import dev.emet.sentinel.probe.sdk.emission.SequenceAllocator
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.io.IOException
import java.nio.file.Files
import java.nio.file.Path
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue

class EpochStateFileTests {
    private data class Run(
        val epoch: Long,
        val predecessor: Long?,
        val saved: Boolean,
    )

    // run is one process lifetime: take the state, emit one Event, shut down.
    private fun run(
        path: Path,
        accept: Boolean,
    ): Run {
        val predecessor = EpochStateFile.take(path)
        val sequence = SequenceAllocator(previousEpoch = predecessor)
        val heartbeat = heartbeat(sequence, accept)
        sequence.markExported(sequence.allocate())
        val epoch = sequence.declaration().epoch
        val reports = heartbeat.shutdown()
        return Run(epoch, predecessor, EpochStateFile.save(path, sequence.declaration(), reports))
    }

    private fun heartbeat(
        sequence: SequenceAllocator,
        accept: Boolean,
    ): CompletenessHeartbeat =
        CompletenessHeartbeat(
            sequence = sequence,
            send = { check(accept) { "refused" } },
            intervalMillis = 0L,
        )

    @Test
    fun `an accepted sealed epoch is carried into the next run once`(
        @TempDir directory: Path,
    ) {
        val path = directory.resolve("epoch")

        val first = run(path, accept = true)
        assertNull(first.predecessor)
        assertTrue(first.saved)

        // Sentinel refuses the next run's close: nothing is left to claim.
        val second = run(path, accept = false)
        assertEquals(first.epoch, second.predecessor)
        assertTrue(second.epoch > first.epoch)
        assertFalse(second.saved)
        assertFalse(Files.exists(path))

        assertNull(run(path, accept = true).predecessor)
    }

    @Test
    fun `an epoch with an unexported slot is not saved`(
        @TempDir directory: Path,
    ) {
        val path = directory.resolve("epoch")
        val sequence = SequenceAllocator()
        val heartbeat = heartbeat(sequence, accept = true)
        sequence.allocate()
        val reports = heartbeat.shutdown()

        assertFalse(EpochStateFile.save(path, sequence.declaration(), reports))
        assertFalse(Files.exists(path))
    }

    @Test
    fun `an unreadable file is refused and removed`(
        @TempDir directory: Path,
    ) {
        val path = directory.resolve("epoch")
        Files.writeString(path, "0\n")

        assertFailsWith<IOException> { EpochStateFile.take(path) }
        assertNull(EpochStateFile.take(path))
    }
}
