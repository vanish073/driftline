package io.github.vanish073.driftline.sim.kernel;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.vanish073.driftline.core.event.EventEnvelope;
import io.github.vanish073.driftline.core.event.EventType;
import io.github.vanish073.driftline.core.event.PaymentPayload;
import io.github.vanish073.driftline.core.event.Sha256;
import io.github.vanish073.driftline.core.event.Source;
import io.github.vanish073.driftline.core.id.MerchantId;
import io.github.vanish073.driftline.core.id.OrderId;
import io.github.vanish073.driftline.core.id.PaymentId;
import io.github.vanish073.driftline.core.money.Money;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

/** D104: the log stamps each append with virtual time, so the end-of-run check can judge only what came before a cut-off. */
class SimLogTest {

    @Test
    void endOffsetBeforeCountsWhatWasOnTheLogByThen() {
        AtomicLong now = new AtomicLong();
        SimLog log = new SimLog(2, now::get);
        assertThat(log.endOffsetBefore(0, 1_000)).isZero();

        now.set(100);
        log.append(envelope(0));
        log.append(envelope(0));
        now.set(500);
        log.append(envelope(0));
        log.append(envelope(1));

        assertThat(log.endOffsetBefore(0, 100)).as("an append at the cut-off itself is not judged").isZero();
        assertThat(log.endOffsetBefore(0, 101)).isEqualTo(2);
        assertThat(log.endOffsetBefore(0, 500)).isEqualTo(2);
        assertThat(log.endOffsetBefore(0, 501)).isEqualTo(3);
        assertThat(log.endOffsetBefore(1, 501)).isEqualTo(1);
        assertThat(log.endOffset(0)).isEqualTo(3);
    }

    @Test
    void anUnknownPartitionIsRefused() {
        assertThatThrownBy(() -> new SimLog(1).endOffsetBefore(1, 0)).isInstanceOf(IllegalArgumentException.class);
    }

    private static EventEnvelope envelope(int partition) {
        Instant t = Instant.parse("2026-11-13T06:00:00Z");
        return new EventEnvelope(1, MerchantId.of("m_0"), partition, Source.GATEWAY, "evt_1", EventType.PAYMENT_SUCCEEDED,
                t, t, Sha256.of("evt_1".getBytes(StandardCharsets.UTF_8)),
                new PaymentPayload(PaymentId.of("pay_1"), OrderId.of("ord_1"), Money.ofPaise(49_900)), Optional.empty());
    }
}
