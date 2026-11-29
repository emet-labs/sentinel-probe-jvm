// Bearer is the Authorization: Bearer header a Probe presents to Sentinel (#457, #705).
// Absent, no header is sent: a loopback Sentinel without SENTINEL_API_TOKENS_FILE accepts
// unauthenticated exports.
package dev.emet.sentinel.probe.sdk.otlp

import dev.emet.sentinel.probe.sdk.emission.SpanExportRefusal

// RFC 6750 b64token: 1*( ALPHA / DIGIT / "-" / "." / "_" / "~" / "+" / "/" ) *"=", the same
// check Sentinel applies.
private val B64TOKEN = Regex("[A-Za-z0-9\\-._~+/]+=*")

// bearerAuthorization is the Authorization value for token, or null when token is null. A blank
// or non-b64token value throws SpanExportRefusal, whose message never carries the token.
internal fun bearerAuthorization(token: String?): String? {
    if (token == null) return null
    val trimmed = token.trim()
    if (trimmed.isEmpty()) throw SpanExportRefusal("bearer token must not be blank")
    if (!B64TOKEN.matches(trimmed)) throw SpanExportRefusal("bearer token must be an RFC 6750 b64token")
    return "Bearer $trimmed"
}
