/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import com.sun.jna.Memory;
import com.sun.jna.Pointer;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * A fake of the hosted service over tables of the bridge's own on disk, whose
 * account may be at its row limit: a declaration that would create a table or
 * add a column is then refused, as the bridge answers such a refusal. The
 * first connection opened through it is the account's; a write on any other
 * is noted in {@link #misplaced}.
 */
final class RowLimitedService implements InvocationHandler {
    /** What the bridge answers at the limit: its own words, then the service's as the engine gives them. */
    static final String LIMIT = InfinoNative.ACCOUNT_FULL
        + ": backend: schema: server returned 403: the key was refused for this call: account row limit reached: 10 of 10 rows stored";
    /** The calls that change a table's rows. */
    private static final Set<String> WRITES = Set.of(
        "infino_append_prepared",
        "infino_index_batch",
        "infino_index_batch_buf",
        "infino_delete_osids",
        "infino_prepare_batch",
        "infino_prepare_batch_meta"
    );

    private final InfinoLib real;
    private volatile Pointer account;
    /** Whether the account is at its row limit. */
    volatile boolean full;
    /** The error object every declaration on the account is answered with, or null for none. */
    volatile String refusal;
    /** Whether the account fails to drop a table. */
    volatile boolean failsDrops;
    /** How many declarations the account was asked for. */
    final AtomicInteger declarations = new AtomicInteger();
    /** The writes sent to a connection other than the account's. */
    final List<String> misplaced = new CopyOnWriteArrayList<>();

    RowLimitedService(InfinoLib real) {
        this.real = real;
    }

    /** Serve the node from a new fake keeping its tables in {@code dir}, not at its limit. */
    static RowLimitedService start(Path dir) {
        RowLimitedService service = new RowLimitedService(InfinoNative.lib());
        InfinoNative.useLib(service.lib());
        InfinoNative.configure(new InfinoNative.Target("file://" + dir, null, true, "a fake of the hosted service"));
        return service;
    }

    /** Serve the node from its own storage again. */
    static void stop() {
        InfinoNative.configure(InfinoNative.Target.node());
        InfinoNative.useLib(null);
    }

    private InfinoLib lib() {
        return (InfinoLib) Proxy.newProxyInstance(InfinoLib.class.getClassLoader(), new Class<?>[] { InfinoLib.class }, this);
    }

    /** Whether the account holds {@code table}. */
    boolean holds(String table) {
        return !columns(table).isEmpty();
    }

    private Set<String> columns(String table) {
        Pointer p = real.infino_columns(account, table);
        String json = p == null ? "" : p.getString(0, StandardCharsets.UTF_8.name());
        real.infino_free_string(p);
        Set<String> out = new HashSet<>();
        if (!json.isEmpty()) {
            InfinoNative.rows(json).forEach(column -> out.add((String) column.get("name")));
        }
        return out;
    }

    /** What the bridge answers a declaration of {@code table} at the limit, or null when the table needs nothing. */
    private String refusedAtLimit(String table, String mapping) {
        Set<String> held = columns(table);
        if (held.isEmpty()) {
            return "{\"limit\":\"" + LIMIT + "\",\"absent\":true}";
        }
        List<String> lacks = new ArrayList<>();
        if (InfinoNative.object(mapping).get("properties") instanceof Map<?, ?> fields) {
            for (Object field : fields.keySet()) {
                if (!held.contains(field) && !held.contains(field + ".gte")) {
                    lacks.add("\"" + field + "\"");
                }
            }
        }
        return lacks.isEmpty() ? null : "{\"limit\":\"" + LIMIT + "\",\"lacks\":" + lacks + ",\"kept\":[]}";
    }

    @Override
    public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
        String name = method.getName();
        if (WRITES.contains(name) && !args[0].equals(account)) {
            misplaced.add(name + " " + args[1]);
        }
        switch (name) {
            case "infino_free_string":
                if (args[0] instanceof Memory) {
                    return null; // an answer of this fake's own
                }
                break;
            case "infino_open_with":
                Pointer opened = (Pointer) call(method, args);
                if (account == null) {
                    account = opened;
                }
                return opened;
            case "infino_take_over", "infino_check_writer":
                return cString("{}"); // the hosted service keeps no writer
            case "infino_ensure_table":
                if (args[0].equals(account)) {
                    declarations.incrementAndGet();
                    String answer = refusal != null ? refusal : full ? refusedAtLimit((String) args[1], (String) args[2]) : null;
                    if (answer != null) {
                        return cString(answer);
                    }
                }
                break;
            case "infino_drop":
                if (failsDrops && args[0].equals(account)) {
                    return 1;
                }
                break;
            default:
                break;
        }
        return call(method, args);
    }

    private Object call(Method method, Object[] args) throws Throwable {
        try {
            return method.invoke(real, args);
        } catch (InvocationTargetException e) {
            throw e.getCause();
        }
    }

    private static Pointer cString(String s) {
        byte[] bytes = s.getBytes(StandardCharsets.UTF_8);
        Memory m = new Memory(bytes.length + 1);
        m.write(0, bytes, 0, bytes.length);
        m.setByte(bytes.length, (byte) 0);
        return m;
    }
}
