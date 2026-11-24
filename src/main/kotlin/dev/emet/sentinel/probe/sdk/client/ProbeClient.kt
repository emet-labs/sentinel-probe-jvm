package dev.emet.sentinel.probe.sdk.client

import dev.emet.sentinel.probe.sdk.enforcement.DecideResult
import dev.emet.sentinel.probe.sdk.otlp.OtlpLogReceiver
import dev.emet.sentinel.probe.v1.DecideRequest

// ProbeClient owns the Probe's filter state and builds decision requests against it.
// Kotlin analog of sdk/go/client/client.go.
//
// Safe for concurrent use: all mutable state lives behind FilterStore's atomic reference.
public class ProbeClient(
    // config carries the Probe's identity and the Sentinel it talks to.
    public val config: Config,
    // decider returns the DecideResponse the OTLP log receiver decoded for this request
    // (fromLogReceiver wires it); in tests it is a stub. Without one the client is
    // detect-only: it holds Filters, and decideFunc returns an error, so a missing receiver
    // fails safe through the gate's fail mode at the first enforcement call and never permits.
    private val decider: ((DecideRequest) -> DecideResult)? = null,
) {
    private val store: FilterStore = FilterStore.newFilterStore(config.initialFilter)

    // Config describes the Probe's identity and the Sentinel it talks to. Analog of
    // probe-client.ts's ProbeClientConfig.
    public data class Config(
        // sourceHandle is the Probe's source_handle, used in DecideRequest.source_handle.
        public val sourceHandle: String,
        // sentinelBaseUrl is the OTLP base URL the host passes to its exporter; ProbeClient
        // never dials it. The field exists for parity with the reference's
        // ProbeClientConfig.sentinelBaseUrl, and so a host can keep its endpoint configuration
        // in one struct.
        public val sentinelBaseUrl: String = "",
        // initialFilter optionally seeds the store before the first push, for example from a
        // local cache.
        public val initialFilter: dev.emet.sentinel.model.v1.EventFilter? = null,
    )

    // currentFilter returns the EventFilter for this source, or null before the first refresh.
    // The reference is stable until the next setFilter.
    public fun currentFilter(): dev.emet.sentinel.model.v1.EventFilter? = store.get()

    // acknowledgedEpoch returns the held filter epoch, the value a Probe stamps into
    // ProducerEvent.acknowledged_filter_epoch. null means no epoch is held; it does not mean 0.
    public fun acknowledgedEpoch(): Long? = store.epoch()

    // setFilter swaps in a new EventFilter, reporting whether the store was actually updated.
    // Only a first filter or a strictly newer epoch updates it; an equal epoch is a no-op and an
    // older or epoch-less filter is refused (see FilterStore.set).
    //
    // Where the new filter comes from is out of SDK scope: in v1 Sentinel pushes filters
    // (ADR-0006) and no push RPC exists in decision.proto, so the host calls setFilter when a
    // push arrives. Same division of labour as the TypeScript reference.
    public fun setFilter(filter: dev.emet.sentinel.model.v1.EventFilter?): Boolean = store.set(filter)

    // refreshOnEpoch reports whether an announced epoch warrants fetching a new filter.
    public fun refreshOnEpoch(newEpoch: Long?): Boolean = store.shouldRefresh(newEpoch)

    // buildDecideRequest builds a DecideRequest against the held filter epoch.
    //
    // The event must already have been projected by ApplyFilter; this method does not project,
    // exactly as the TypeScript reference does not. remainingBudgetNs is null when the caller
    // set no latency budget.
    public fun buildDecideRequest(
        event: dev.emet.sentinel.model.v1.ProducerEvent,
        requestID: String,
        idempotencyKey: String,
        remainingBudgetNs: Long?,
    ): DecideRequest {
        val builder =
            DecideRequest
                .newBuilder()
                .setRequestId(requestID)
                .setIdempotencyKey(idempotencyKey)
                .setSourceHandle(config.sourceHandle)
                .setProducerEvent(event)
        val epoch = store.epoch()
        if (epoch != null) builder.setFilterEpoch(epoch)
        if (remainingBudgetNs != null) builder.setRemainingTransportBudgetNanoseconds(remainingBudgetNs)
        return builder.build()
    }

    // sourceHandle returns the configured source handle, which the enforcement gate stamps into
    // every DecideRequest.
    public fun sourceHandle(): String = config.sourceHandle

    // decideFunc exposes the decide dependency the enforcement gate's Deps.decide expects, so a
    // host does not have to adapt the decider by hand. Without a decider it returns an error
    // for every request, and the gate applies its fail mode.
    public fun decideFunc(): (DecideRequest) -> DecideResult = decider ?: { DecideResult.Err(IllegalStateException(NO_RECEIVER)) }

    public companion object {
        private const val NO_RECEIVER = "DecideResponse receiver is not configured"

        // fromLogReceiver wires the OTLP log receiver as the only decision path and applies
        // EventFilter logs to this client. Decide is not called.
        @JvmStatic
        public fun fromLogReceiver(
            config: Config,
            receiver: OtlpLogReceiver,
        ): ProbeClient {
            val client = ProbeClient(config, receiver::decide)
            receiver.addFilterListener { filter ->
                client.setFilter(filter)
            }
            return client
        }
    }
}
