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

import java.lang.reflect.Proxy;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

public class InfinoMemoryBudgetTests extends OpenSearchTestCase {

    private static long gb(long n) {
        return new ByteSizeValue(n, ByteSizeUnit.GB).getBytes();
    }

    /** The budget's default with the decoded-column cache's default taken out, as an unset node sizes both. */
    private static ByteSizeValue unsetBudget(long totalBytes, long heapBytes) {
        return InfinoPlugin.defaultMemoryBudget(totalBytes, heapBytes, InfinoPlugin.defaultColumnCache(totalBytes, heapBytes).getBytes());
    }

    public void testUnsetItIsWhatTheJvmTheEnginesMetadataAndTheColumnCacheLeave() {
        // 32 GB, less 4 of heap, 1 for the rest of the JVM and 8 of metadata, leaves 19; with no cache all of it.
        assertEquals(gb(19), InfinoPlugin.defaultMemoryBudget(gb(32), gb(4), 0).getBytes());
        // The cache takes a sixteenth of the node, 2 GB, and the budget the 17 left.
        assertEquals(gb(2), InfinoPlugin.defaultColumnCache(gb(32), gb(4)).getBytes());
        assertEquals(gb(17), unsetBudget(gb(32), gb(4)).getBytes());
        // A cache set larger takes its size out of the budget's default.
        assertEquals(gb(11), InfinoPlugin.defaultMemoryBudget(gb(32), gb(4), gb(8)).getBytes());
    }

    /**
     * At OpenSearch's recommended heap, half the node's memory, the JVM and
     * the files a search has open leave a quarter of the node's memory less
     * 1 GB, of which the cache takes a sixteenth of the node.
     */
    public void testAtTheRecommendedHeapItIsAboveTheFloor() {
        // 16 GB, less 8 of heap, 1 and 4 of metadata, leaves 3: 1 for the cache and 2 for the budget.
        assertEquals(gb(1), InfinoPlugin.defaultColumnCache(gb(16), gb(8)).getBytes());
        assertEquals(gb(2), unsetBudget(gb(16), gb(8)).getBytes());
        // 32 GB: 32 - 16 - 1 - 8 = 7, of which 2 for the cache.
        assertEquals(gb(2), InfinoPlugin.defaultColumnCache(gb(32), gb(16)).getBytes());
        assertEquals(gb(5), unsetBudget(gb(32), gb(16)).getBytes());
        // 64 GB with the largest compressed-pointer heap, 31 GB: 64 - 31 - 1 - 16 = 16, of which 4 for the cache.
        assertEquals(gb(4), InfinoPlugin.defaultColumnCache(gb(64), gb(31)).getBytes());
        assertEquals(gb(12), unsetBudget(gb(64), gb(31)).getBytes());
    }

    public void testUnsetItIsNeverUnderTheFloor() {
        long floor = InfinoPlugin.MEMORY_BUDGET_FLOOR.getBytes();
        // 8 GB at half for the heap: 8 - 4 - 1 - 2 leaves 1, the floor; 6 GB leaves half of that.
        assertEquals(floor, unsetBudget(gb(8), gb(4)).getBytes());
        assertEquals(floor, unsetBudget(gb(6), gb(3)).getBytes());
        // A JVM given more than the node has, and memory that cannot be read.
        assertEquals(floor, unsetBudget(gb(4), gb(8)).getBytes());
        assertEquals(floor, unsetBudget(0, gb(4)).getBytes());
        assertEquals(floor, unsetBudget(-1, gb(4)).getBytes());
        // A cache set past what the node leaves.
        assertEquals(floor, InfinoPlugin.defaultMemoryBudget(gb(16), gb(8), gb(8)).getBytes());
    }

    /** The cache's default takes only what the node leaves above the budget's floor, so it never lowers the budget to it. */
    public void testUnsetTheColumnCacheTakesOnlyRoomAboveTheBudgetsFloor() {
        // 20 GB at a 10 GB heap: 20 - 10 - 1 - 5 leaves 4, so a sixteenth, 1.25 GB, fits.
        assertEquals(new ByteSizeValue(1280, ByteSizeUnit.MB).getBytes(), InfinoPlugin.defaultColumnCache(gb(20), gb(10)).getBytes());
        // 10 GB at a 5 GB heap: 10 - 5 - 1 - 2.5 leaves 1.5, so not a sixteenth (640 MB) but the 512 MB above the floor.
        assertEquals(new ByteSizeValue(512, ByteSizeUnit.MB).getBytes(), InfinoPlugin.defaultColumnCache(gb(10), gb(5)).getBytes());
        assertEquals(InfinoPlugin.MEMORY_BUDGET_FLOOR.getBytes(), unsetBudget(gb(10), gb(5)).getBytes());
        // Nodes with no room above the floor keep none.
        assertEquals(0, InfinoPlugin.defaultColumnCache(gb(8), gb(4)).getBytes());
        assertEquals(0, InfinoPlugin.defaultColumnCache(gb(4), gb(8)).getBytes());
        assertEquals(0, InfinoPlugin.defaultColumnCache(0, gb(4)).getBytes());
        assertEquals(0, InfinoPlugin.defaultColumnCache(-1, gb(4)).getBytes());
    }

    /**
     * The defaults are in whole megabytes and read as values the settings
     * take back, as the node logs them; a fraction, which no size OpenSearch
     * reads takes, is refused.
     */
    public void testTheDefaultReadsAsAValueTheSettingTakes() {
        // 16 GB less 3 bytes: neither a sixteenth nor what is left is a whole number of megabytes.
        ByteSizeValue cache = InfinoPlugin.defaultColumnCache(gb(16) - 3, gb(8));
        assertEquals("1023mb", cache.getStringRep());
        ByteSizeValue odd = unsetBudget(gb(16) - 3, gb(8));
        assertEquals("2048mb", odd.getStringRep());
        Settings logged = Settings.builder()
            .put(InfinoPlugin.MEMORY_BUDGET_KEY, odd.getStringRep())
            .put(InfinoPlugin.COLUMN_CACHE_SIZE_KEY, cache.getStringRep())
            .build();
        assertEquals(odd.getBytes(), InfinoPlugin.MEMORY_BUDGET.get(logged).getBytes());
        assertEquals(cache.getBytes(), InfinoPlugin.COLUMN_CACHE_SIZE.get(logged).getBytes());
        assertEquals("3072mb", InfinoPlugin.defaultMemoryBudget(gb(16), gb(8), 0).getStringRep());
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
        long total = OsProbe.getInstance().getTotalPhysicalMemorySize();
        long heap = JvmInfo.jvmInfo().getMem().getHeapMax().getBytes();
        assertEquals(InfinoPlugin.defaultColumnCache(total, heap).getBytes(), InfinoPlugin.COLUMN_CACHE_SIZE.get(Settings.EMPTY).getBytes());
        assertEquals(unsetBudget(total, heap).getBytes(), InfinoPlugin.MEMORY_BUDGET.get(Settings.EMPTY).getBytes());
    }

    /** A cache set on the node is taken as is, and out of the budget's default; 0 keeps none, and under 0 is refused. */
    public void testAnExplicitColumnCacheIsTakenAsIs() {
        long total = OsProbe.getInstance().getTotalPhysicalMemorySize();
        long heap = JvmInfo.jvmInfo().getMem().getHeapMax().getBytes();
        Settings set = Settings.builder().put(InfinoPlugin.COLUMN_CACHE_SIZE_KEY, "300mb").build();
        assertEquals(new ByteSizeValue(300, ByteSizeUnit.MB).getBytes(), InfinoPlugin.COLUMN_CACHE_SIZE.get(set).getBytes());
        long withSet = InfinoPlugin.defaultMemoryBudget(total, heap, new ByteSizeValue(300, ByteSizeUnit.MB).getBytes()).getBytes();
        assertEquals(withSet, InfinoPlugin.MEMORY_BUDGET.get(set).getBytes());
        Settings none = Settings.builder().put(InfinoPlugin.COLUMN_CACHE_SIZE_KEY, "0b").build();
        assertEquals(0, InfinoPlugin.COLUMN_CACHE_SIZE.get(none).getBytes());
        assertEquals(InfinoPlugin.defaultMemoryBudget(total, heap, 0).getBytes(), InfinoPlugin.MEMORY_BUDGET.get(none).getBytes());
        Settings negative = Settings.builder().put(InfinoPlugin.COLUMN_CACHE_SIZE_KEY, "-1").build();
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> InfinoPlugin.COLUMN_CACHE_SIZE.get(negative));
        assertTrue(e.getMessage(), e.getMessage().contains(InfinoPlugin.COLUMN_CACHE_SIZE_KEY));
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

    /** {@code infino.column_cache.size} on the node is the size the bridge is given when it loads. */
    public void testTheColumnCacheSettingReachesTheBridge() {
        long before = InfinoNative.columnCacheBytes();
        try {
            new InfinoPlugin(Settings.builder().put(InfinoPlugin.COLUMN_CACHE_SIZE_KEY, "3mb").build());
            assertEquals(new ByteSizeValue(3, ByteSizeUnit.MB).getBytes(), InfinoNative.columnCacheBytes());
        } finally {
            InfinoNative.columnCacheBytes(before);
        }
    }

    /**
     * Sizing the cache passes the node's size to the bridge; a bridge that
     * answers 0, having built its cache already, fails the node's start and
     * names the setting.
     */
    public void testABridgeThatBuiltItsCacheAlreadyFailsTheStart() {
        long bytes = new ByteSizeValue(3, ByteSizeUnit.MB).getBytes();
        AtomicLong asked = new AtomicLong(-1);
        InfinoNative.sizeColumnCache(sizingBridge(1, asked), bytes);
        assertEquals("the bridge is given the node's size", bytes, asked.get());
        IllegalStateException e = expectThrows(IllegalStateException.class, () -> InfinoNative.sizeColumnCache(sizingBridge(0, asked), bytes));
        assertTrue(e.getMessage(), e.getMessage().contains(InfinoPlugin.COLUMN_CACHE_SIZE_KEY));
    }

    /** A bridge whose cache sizing answers {@code answer}, noting the size it is asked for in {@code asked}. */
    private static InfinoLib sizingBridge(int answer, AtomicLong asked) {
        return (InfinoLib) Proxy.newProxyInstance(InfinoLib.class.getClassLoader(), new Class<?>[] { InfinoLib.class }, (proxy, method, args) -> {
            if (method.getName().equals("infino_set_decoded_column_cache_bytes")) {
                asked.set((Long) args[0]);
                return answer;
            }
            throw new UnsupportedOperationException(method.getName());
        });
    }

}
