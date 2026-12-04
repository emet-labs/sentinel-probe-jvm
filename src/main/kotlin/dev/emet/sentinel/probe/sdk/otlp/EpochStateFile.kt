// EpochStateFile keeps the sealed Sequence Epoch of one run for the next one (EME-490).
package dev.emet.sentinel.probe.sdk.otlp

import dev.emet.sentinel.probe.sdk.emission.SequenceDeclaration
import java.io.IOException
import java.nio.file.Files
import java.nio.file.NoSuchFileException
import java.nio.file.Path
import java.nio.file.StandardCopyOption

// EpochStateFile keeps the sealed Sequence Epoch of one run for the next one, so a clean restart
// declares it as its predecessor and needs no rearm-activation (EME-490). Use one file per source
// and process, on storage that outlives the process, and delete it if Sentinel's store is reset.
public object EpochStateFile {
    private val savedEpoch = Regex("[1-9][0-9]{0,18}")

    // take reads and removes the file; pass the result as the allocator's previousEpoch. It is
    // null when there is no file. On a throw the run claims no predecessor.
    @Throws(IOException::class)
    public fun take(path: Path): Long? {
        val content =
            try {
                Files.readAllBytes(path)
            } catch (_: NoSuchFileException) {
                return null
            }
        // Removed before use: a claim that cannot be consumed is not made.
        Files.delete(path)
        val text = content.decodeToString().trim()
        return text.takeIf { savedEpoch.matches(it) }?.toLongOrNull()
            ?: throw IOException("unreadable epoch state file: $path")
    }

    // save writes the current epoch if it is sealed with attempted == last_emitted ==
    // complete_through and reports, the result of the heartbeat's shutdown(), show that Sentinel
    // accepted that close. Call it after the span exporter has shut down, with the allocator's
    // declaration() from after that. It returns whether it wrote the file.
    @Throws(IOException::class)
    public fun save(
        path: Path,
        declared: SequenceDeclaration,
        reports: List<CompletenessReport>,
    ): Boolean {
        val sealed =
            declared.sealedAtUnixNanos != null &&
                declared.completeThrough == declared.lastEmitted &&
                declared.attempted == declared.lastEmitted
        val closed =
            reports.any { it.sequenceEpoch == declared.epoch && it.completeThrough == declared.lastEmitted }
        if (!sealed || !closed || !reports.all { it.accepted }) return false
        val target = path.toAbsolutePath()
        // createTempFile makes the file readable by its owner only.
        val temporary = Files.createTempFile(target.parent, target.fileName.toString(), ".tmp")
        Files.writeString(temporary, "${declared.epoch}\n")
        Files.move(temporary, target, StandardCopyOption.ATOMIC_MOVE)
        return true
    }
}
