package io.github.vanish073.driftline.sim.invariant;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.vanish073.driftline.core.hooks.Canaries;
import io.github.vanish073.driftline.core.hooks.Canary;
import io.github.vanish073.driftline.sim.Profile;
import io.github.vanish073.driftline.sim.RunResult;
import io.github.vanish073.driftline.sim.Simulation;
import org.junit.jupiter.api.Test;

/**
 * The two seeds that found the oracle's gaps in the nightly runs of December 2026. Neither was a bug in Driftline, so
 * they are tests here and not in the regression corpus (CLAUDE.md: the corpus is for simulator-found bugs).
 */
class OracleEdgeSeedsTest {

    /**
     * D104: the last day's late bank file was released and appended 18 ms before the run ended (nightly run
     * 49256404090). The matcher had no turn left; a record appended in the last {@code DRAIN_GRACE_MILLIS} is not judged.
     */
    @Test
    void aRecordAppendedJustBeforeTheEndIsNotCalledUndrained() {
        RunResult r = Simulation.run(109851280818125844L, Profile.PR, Canaries.NONE, false);
        assertThat(r.violation()).isEmpty();
    }

    /**
     * D105: with C01 (dedupe off) a duplicate bank file's records reached the matcher twice and its guard raised
     * FILE_CONFLICT (nightly run 48240505118). That is one event processed twice, so INV-EVENT-ONCE names it, and C01
     * counts as caught.
     */
    @Test
    void aSettlementRecordProcessedTwiceTripsEventOnce() {
        RunResult r = Simulation.run(300482405051180001L, Profile.PR, Canaries.of(Canary.DEDUPE_OFF), false);
        Violation v = r.violation().orElseThrow();
        assertThat(v.invariant()).isEqualTo(Invariants.EVENT_ONCE);
        assertThat(v.detail()).contains("reached the settlement records twice", "FILE_CONFLICT m_0/stl_m_0_20261115");
    }
}
