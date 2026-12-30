package com.drmq.broker;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class RateTrackerTest {
    private static final long SEC = 1_000_000_000L;

    @Test
    void aRegularTickGivesTheDeltaPerSecond() {
        RateTracker r = new RateTracker();
        assertEquals(0, r.update(1000, 0), "the first reading has nothing to compare with, so no spike");
        assertEquals(500, r.update(1500, SEC), 1e-9);
        assertEquals(200, r.update(1700, 2 * SEC), 1e-9);
    }

    @Test
    void aLateTickIsDividedByTheRealIntervalNotByOneSecond() {
        RateTracker r = new RateTracker();
        r.update(0, 0);
        assertEquals(500, r.update(1000, 2 * SEC), 1e-9, "1000 messages over 2 s is 500/s, not a 1000/s spike");
    }

    @Test
    void aBurstOfCatchUpTicksDoesNotProduceNoiseOrZeros() {
        RateTracker r = new RateTracker();
        r.update(0, 0);
        assertEquals(100, r.update(100, SEC), 1e-9);
        assertEquals(100, r.update(101, SEC + 5_000_000L), 1e-9, "5 ms later: keep the previous rate");
        assertEquals(50, r.update(150, 2 * SEC), 1e-9, "the next real reading uses the whole interval since the last accepted one: 50 over 1 s");
    }

    @Test
    void aCounterThatGoesBackwardsIsAResetNotANegativeRate() {
        RateTracker r = new RateTracker();
        r.update(500, 0);
        assertEquals(0, r.update(10, SEC), 1e-9);
    }
}
