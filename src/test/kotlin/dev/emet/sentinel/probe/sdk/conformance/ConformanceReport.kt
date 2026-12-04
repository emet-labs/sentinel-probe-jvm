package dev.emet.sentinel.probe.sdk.conformance

import dev.emet.sentinel.probe.sdk.config.JsonParser
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardCopyOption

// The executed-vector report (#489). With the system property sentinel.conformance.reports set
// (build.gradle.kts forwards SENTINEL_CONFORMANCE_REPORT_DIR), a conformance test writes
// <dir>/jvm/<suite kind>/<part>.json once every case it lists has passed;
// tools/check-probe-sdk-conformance.py --executed counts the ids. Unset, nothing is written.
internal object ConformanceReport {
    private val part = Regex("^[A-Za-z0-9._-]+$")

    @Suppress("UNCHECKED_CAST")
    fun write(
        suiteKind: String,
        partName: String,
        formatVersion: String,
        executed: List<String>,
    ) {
        val root = System.getProperty("sentinel.conformance.reports")
        if (root.isNullOrBlank()) return
        require(part.matches(partName)) { "bad report part $partName" }
        val manifestPath =
            Path
                .of(requireNotNull(System.getProperty("sentinel.repository.root")))
                .resolve("testdata/probe-sdk-conformance/manifest-v1.json")
        val manifest = JsonParser(manifestPath.toFile().readText()).parseValue() as Map<String, Any?>
        val ids = executed.joinToString(",") { quote(it) }
        val body =
            "{\"manifest_version\":${quote(manifest["format_version"] as String)}," +
                "\"format_version\":${quote(formatVersion)},\"executed\":[$ids]}"
        val dir = Path.of(root, "jvm", suiteKind)
        Files.createDirectories(dir)
        val temporary = dir.resolve(".$partName.${ProcessHandle.current().pid()}.tmp")
        Files.writeString(temporary, body)
        Files.move(temporary, dir.resolve("$partName.json"), StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING)
    }

    private fun quote(text: String): String = "\"" + text.replace("\\", "\\\\").replace("\"", "\\\"") + "\""
}
