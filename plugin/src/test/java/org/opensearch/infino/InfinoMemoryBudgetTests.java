/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.opensearch.common.settings.Settings;
import org.opensearch.core.common.unit.ByteSizeUnit;
import org.opensearch.core.common.unit.ByteSizeValue;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.monitor.jvm.JvmInfo;
import org.opensearch.monitor.os.OsProbe;
import org.opensearch.test.OpenSearchTestCase;

import java.util.Map;

public class InfinoMemoryBudgetTests extends OpenSearchTestCase {

    private static long gb(long n) {
        return new ByteSizeValue(n, ByteSizeUnit.GB).getBytes();
    }

    public void testUnsetItIsWhatTheJvmAndTheEnginesMetadataLeave() {
        // 32 GB, less 4 of heap, 1 for the rest of the JVM and 8 of metadata, leaves 19.
        assertEquals(gb(19), InfinoPlugin.defaultMemoryBudget(gb(32), gb(4)).getBytes());
    }

    /**
     * At OpenSearch's recommended heap, half the node's memory, the default is
     * a quarter of the node's memory less 1 GB: 3 GB on a 16 GB node.
     */
    public void testAtTheRecommendedHeapItIsAboveTheFloor() {
        // 16 GB, less 8 of heap, 1 and 4 of metadata, leaves 3.
        assertEquals(gb(3), InfinoPlugin.defaultMemoryBudget(gb(16), gb(8)).getBytes());
        // 32 GB: 32 - 16 - 1 - 8 = 7.
        assertEquals(gb(7), InfinoPlugin.defaultMemoryBudget(gb(32), gb(16)).getBytes());
        // 64 GB with the largest compressed-pointer heap, 31 GB: 64 - 31 - 1 - 16 = 16.
        assertEquals(gb(16), InfinoPlugin.defaultMemoryBudget(gb(64), gb(31)).getBytes());
    }

    public void testUnsetItIsNeverUnderTheFloor() {
        long floor = InfinoPlugin.MEMORY_BUDGET_FLOOR.getBytes();
        // 8 GB at half for the heap: 8 - 4 - 1 - 2 leaves 1, the floor; 6 GB leaves half of that.
        assertEquals(floor, InfinoPlugin.defaultMemoryBudget(gb(8), gb(4)).getBytes());
        assertEquals(floor, InfinoPlugin.defaultMemoryBudget(gb(6), gb(3)).getBytes());
        // A JVM given more than the node has, and memory that cannot be read.
        assertEquals(floor, InfinoPlugin.defaultMemoryBudget(gb(4), gb(8)).getBytes());
        assertEquals(floor, InfinoPlugin.defaultMemoryBudget(0, gb(4)).getBytes());
        assertEquals(floor, InfinoPlugin.defaultMemoryBudget(-1, gb(4)).getBytes());
    }

    /**
     * The default is in whole megabytes and reads as a value the setting
     * takes back, as the node logs it; a fraction, which no size OpenSearch
     * reads takes, is refused.
     */
    public void testTheDefaultReadsAsAValueTheSettingTakes() {
        // 16 GB less 3 bytes: what is left is not a whole number of megabytes.
        ByteSizeValue odd = InfinoPlugin.defaultMemoryBudget(gb(16) - 3, gb(8));
        assertEquals("3071mb", odd.getStringRep());
        Settings logged = Settings.builder().put(InfinoPlugin.MEMORY_BUDGET_KEY, odd.getStringRep()).build();
        assertEquals(odd.getBytes(), InfinoPlugin.MEMORY_BUDGET.get(logged).getBytes());
        assertEquals("3072mb", InfinoPlugin.defaultMemoryBudget(gb(16), gb(8)).getStringRep());
        Settings fraction = Settings.builder().put(InfinoPlugin.MEMORY_BUDGET_KEY, "1.5gb").build();
        expectThrows(IllegalArgumentException.class, () -> InfinoPlugin.MEMORY_BUDGET.get(fraction));
    }

    public void testAnExplicitBudgetIsTakenAsIs() {
        Settings settings = Settings.builder().put(InfinoPlugin.MEMORY_BUDGET_KEY, "3gb").build();
        assertEquals(gb(3), InfinoPlugin.MEMORY_BUDGET.get(settings).getBytes());
        Settings least = Settings.builder().put(InfinoPlugin.MEMORY_BUDGET_KEY, "512mb").build();
        assertEquals(InfinoPlugin.MEMORY_BUDGET_MIN.getBytes(), InfinoPlugin.MEMORY_BUDGET.get(least).getBytes());
    }

    public void testZeroMeasuresOnly() {
        Settings settings = Settings.builder().put(InfinoPlugin.MEMORY_BUDGET_KEY, "0b").build();
        assertEquals(0, InfinoPlugin.MEMORY_BUDGET.get(settings).getBytes());
    }

    public void testABudgetUnderTheLeastOrUnderZeroIsRefused() {
        Settings small = Settings.builder().put(InfinoPlugin.MEMORY_BUDGET_KEY, "511mb").build();
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> InfinoPlugin.MEMORY_BUDGET.get(small));
        assertTrue(e.getMessage(), e.getMessage().contains(InfinoPlugin.MEMORY_BUDGET_KEY));
        Settings negative = Settings.builder().put(InfinoPlugin.MEMORY_BUDGET_KEY, "-1").build();
        expectThrows(IllegalArgumentException.class, () -> InfinoPlugin.MEMORY_BUDGET.get(negative));
    }

    /** Unset, the setting takes the default sized from this node's memory and heap. */
    public void testUnsetItIsTheDefaultSizedFromTheNode() {
        long expected = InfinoPlugin.defaultMemoryBudget(
            OsProbe.getInstance().getTotalPhysicalMemorySize(),
            JvmInfo.jvmInfo().getMem().getHeapMax().getBytes()
        ).getBytes();
        assertEquals(expected, InfinoPlugin.MEMORY_BUDGET.get(Settings.EMPTY).getBytes());
    }

    /**
     * A refusal for the budget is a 429 that the commit path keeps apart from
     * the hosted service's request rate, which alone backs commits off.
     */
    public void testABudgetRefusalIsA429ApartFromTheRequestRate() {
        InfinoNative.InfinoException budget = InfinoNative.InfinoException.of(
            "refused",
            Map.of("status", 429, "over_budget", true),
            RestStatus.INTERNAL_SERVER_ERROR
        );
        assertEquals(RestStatus.TOO_MANY_REQUESTS, budget.retryStatus());
        assertTrue(budget.overBudget());
        InfinoNative.InfinoException rate = InfinoNative.InfinoException.of(
            "slow down",
            Map.of("status", 429),
            RestStatus.INTERNAL_SERVER_ERROR
        );
        assertEquals(RestStatus.TOO_MANY_REQUESTS, rate.retryStatus());
        assertFalse(rate.overBudget());
    }

}
