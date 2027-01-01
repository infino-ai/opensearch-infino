/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.infino;

import org.apache.lucene.document.InetAddressPoint;
import org.apache.lucene.util.BytesRef;
import org.opensearch.common.collect.Tuple;
import org.opensearch.common.network.InetAddresses;
import org.opensearch.common.network.NetworkAddress;

import java.net.Inet4Address;
import java.net.InetAddress;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.function.IntPredicate;
import java.util.stream.Collectors;

/**
 * An {@code ip} field's addresses, compared as stock compares them. Stock
 * reads every spelling of an address ({@code 2001:db8::2},
 * {@code 2001:DB8:0:0:0:0:0:2}, {@code 2001:0db8::0002}; an IPv4 address or
 * its IPv4-mapped form {@code ::ffff:a.b.c.d}) as the same 16 bytes, so a
 * term in any spelling finds the document written in another.
 *
 * <p>The table keeps each address in the one spelling stock prints it in
 * ({@link #canonical}), so a term or terms compares that spelling. A CIDR
 * block is a pattern of its addresses' text ({@link #blockPattern}), or, too
 * narrow for one, a range of the keys the statement computes from the text
 * ({@link #key}): the 16 bytes as 32 lowercase hex digits, which compare as
 * text in the order the bytes compare as numbers.
 *
 * <p>Every range, sort and key order on the field compares that key, so
 * addresses order as stock orders them: as numbers, an IPv4 address as its
 * IPv4-mapped IPv6 address, where text would put {@code 1.0.179.100} before
 * {@code 1.0.6.192}. A query's address becomes the same digits
 * ({@link #keyLiteral}), and a key read back becomes the address as stock
 * prints it ({@link #shown}).
 */
final class InfinoIp {
    private InfinoIp() {}

    /** What an IPv4 address's key starts with: the IPv4-mapped prefix {@code ::ffff:0:0/96}. */
    private static final String MAPPED_PREFIX = "00000000000000000000ffff";

    /** The groups of an IPv6 address written in full. */
    private static final int GROUPS = 8;

    /** The bits of an IPv4 address's 16-byte form before its own 32: its prefix length there is 96 more. */
    private static final int MAPPED_BITS = 96;

    /** An address of the IPv4-mapped range, which a block of no more bits than that range's holds all of or none. */
    private static final String MAPPED_ADDRESS = "0.0.0.0";

    private static final int GROUP_BITS = 16;
    private static final int NIBBLE_BITS = 4;
    private static final int GROUP_DIGITS = GROUP_BITS / NIBBLE_BITS;
    private static final String HEX_DIGIT = "[0-9a-f]";

    /** The hex digits of one address's 16 bytes. */
    private static final int KEY_DIGITS = 32;

    private static final HexFormat HEX = HexFormat.of();

    /**
     * The address {@code value} (text, as a query writes it) in the spelling
     * stock prints it in and the table keeps it in: an IPv4 address,
     * IPv4-mapped ones included, in dotted decimal, any other IPv6 address
     * in lowercase hex with its longest run of zero groups compressed. Null
     * for text that is not an address.
     */
    static String canonical(Object value) {
        InetAddress address = address(value);
        return address == null ? null : NetworkAddress.format(address);
    }

    /** Whether the texts {@code a} and {@code b} spell one address; false when either is no address. */
    static boolean sameAddress(Object a, Object b) {
        InetAddress x = address(a);
        InetAddress y = address(b);
        return x != null && y != null && Arrays.equals(InetAddressPoint.encode(x), InetAddressPoint.encode(y));
    }

    /**
     * Whether the address text {@code address} lies in the CIDR block
     * {@code block}, compared by their 16-byte forms as stock compares them,
     * so an IPv4 address is in an IPv6 block over the IPv4-mapped range;
     * false for text that is not an address.
     */
    static boolean inBlock(Object address, String block) {
        InetAddress a = address(address);
        if (a == null) {
            return false;
        }
        String key = keyOf(a);
        String[] range = blockKeys(block);
        return key.compareTo(range[0]) >= 0 && key.compareTo(range[1]) <= 0;
    }

    /**
     * The least and greatest keys of the addresses the CIDR block
     * {@code block} covers, its host bits ignored, as stock reads the block.
     * A malformed block is refused with stock's message.
     */
    static String[] blockKeys(String block) {
        Tuple<InetAddress, Integer> parsed = InetAddresses.parseCidr(block);
        byte[] low = InetAddressPoint.encode(parsed.v1());
        byte[] high = low.clone();
        int bits = blockBits(parsed);
        for (int i = 0; i < low.length; i++, bits -= Byte.SIZE) {
            int keep = bits >= Byte.SIZE ? 0xff : bits <= 0 ? 0 : 0xff << (Byte.SIZE - bits) & 0xff;
            low[i] = (byte) (low[i] & keep);
            high[i] = (byte) (high[i] | ~keep);
        }
        return new String[] { HEX.formatHex(low), HEX.formatHex(high) };
    }

    /** How many bits of an address's 16-byte form the parsed block fixes. */
    private static int blockBits(Tuple<InetAddress, Integer> parsed) {
        return parsed.v2() + (parsed.v1() instanceof Inet4Address ? MAPPED_BITS : 0);
    }

    /**
     * A regular expression the text of an address matches when the address
     * lies in the IPv6 CIDR block {@code block}, in any spelling the table
     * holds one in ({@link #key}). Null for a block of more than
     * {@link #MAPPED_BITS} bits: an IPv4 tail may spell the groups it fixes.
     *
     * <p>A block fixes the first groups of an address. A text spells them
     * all before any {@code ::}, or some of them before it, the rest being
     * zeros it stands for and then groups written after it, which their
     * number places. An IPv4 address, whose groups are the mapped prefix's,
     * is in a block over that prefix whatever it is.
     */
    static String blockPattern(String block) {
        int bits = blockBits(InetAddresses.parseCidr(block));
        if (bits > MAPPED_BITS) {
            return null;
        }
        String low = blockKeys(block)[0];
        List<String> fixed = new ArrayList<>();
        for (int bit = 0; bit < bits; bit += GROUP_BITS) {
            int at = bit / NIBBLE_BITS;
            fixed.add(groupPattern(low.substring(at, at + GROUP_DIGITS), Math.min(GROUP_BITS, bits - bit)));
        }
        IntPredicate mayBeZero = group -> low.startsWith("0".repeat(GROUP_DIGITS), group * GROUP_DIGITS);
        int free = GROUPS - fixed.size();
        List<String> spellings = new ArrayList<>();
        spellings.add(fixed.stream().map(group -> group + ":").collect(Collectors.joining()));
        for (int before = 0; before < fixed.size(); before++) {
            String head = before == 0 ? "::" : String.join(":", fixed.subList(0, before)) + "::";
            int after = before;
            while (after < fixed.size() && mayBeZero.test(after)) {
                after++;
                if (after < fixed.size()) {
                    // The zeros end inside the fixed groups: the groups after them are the rest, to the last.
                    spellings.add(head + String.join(":", fixed.subList(after, fixed.size())) + ":" + groupsPattern(free, free) + "$");
                }
            }
            if (after == fixed.size()) {
                spellings.add(head + "(?:" + groupsPattern(1, free) + ")?$");
            }
        }
        if (inBlock(MAPPED_ADDRESS, block)) {
            spellings.add("[0-9.]+$");
        }
        return "(?i)^(?:" + String.join("|", spellings) + ")";
    }

    /** The texts of one group whose first {@code bits} are those of the four hex digits {@code low}: any number of its leading zeros left out. */
    private static String groupPattern(String low, int bits) {
        List<String> digits = new ArrayList<>(GROUP_DIGITS);
        for (int i = 0; i < GROUP_DIGITS; i++) {
            int free = NIBBLE_BITS - Math.max(0, Math.min(NIBBLE_BITS, bits - i * NIBBLE_BITS));
            int first = Character.digit(low.charAt(i), 1 << NIBBLE_BITS);
            StringBuilder values = new StringBuilder();
            for (int value = first; value < first + (1 << free); value++) {
                values.append(Character.forDigit(value, 1 << NIBBLE_BITS));
            }
            digits.add(free == 0 ? values.toString() : free == NIBBLE_BITS ? HEX_DIGIT : "[" + values + "]");
        }
        List<String> texts = new ArrayList<>(GROUP_DIGITS);
        texts.add(String.join("", digits));
        for (int left = 1; left < GROUP_DIGITS && low.charAt(left - 1) == '0'; left++) {
            texts.add(String.join("", digits.subList(left, GROUP_DIGITS)));
        }
        return texts.size() == 1 ? texts.get(0) : "(?:" + String.join("|", texts) + ")";
    }

    /** The texts of {@code least} to {@code most} whole groups, the last two of which an IPv4 tail may spell. */
    private static String groupsPattern(int least, int most) {
        String group = HEX_DIGIT + "{1," + GROUP_DIGITS + "}";
        String tail = "(?:" + group + ":){" + Math.max(0, least - 2) + "," + (most - 2) + "}[0-9]+\\.[0-9.]+";
        return "(?:(?:" + group + ":){" + (least - 1) + "," + (most - 1) + "}" + group + "|" + tail + ")";
    }

    /**
     * The key of the address text {@code v} (an SQL expression), as an SQL
     * expression: 32 hex digits, or null where {@code v} is null. The text is
     * any form the table holds an address in, so a row written before the
     * table kept one spelling is keyed too: IPv4 dotted decimal, or IPv6 in
     * any case, with or without leading zeros, {@code ::} or an IPv4 tail.
     */
    static String key(String v) {
        return "CASE WHEN strpos(" + v + ", ':') = 0 THEN " + v4Key(v) + " ELSE " + v6Key("lower(" + v + ")") + " END";
    }

    /** The key of IPv4 text {@code t}: the mapped prefix, then the address as 8 hex digits. */
    private static String v4Key(String t) {
        String number = "(" + octet(t, 1) + " * 16777216 + " + octet(t, 2) + " * 65536 + " + octet(t, 3) + " * 256 + " + octet(t, 4) + ")";
        return "('" + MAPPED_PREFIX + "' || lpad(to_hex(" + number + "), 8, '0'))";
    }

    /**
     * Octet {@code i} (from 1) of the dotted-decimal text {@code t}, as a
     * number. A try: the engine may evaluate a CASE arm over rows the arm
     * does not answer for, where the text has no such octet.
     */
    private static String octet(String t, int i) {
        return "TRY_CAST(split_part(" + t + ", '.', " + i + ") AS BIGINT)";
    }

    /**
     * The key of lowercase IPv6 text {@code a}, in four steps: an IPv4 tail
     * becomes two hex groups; a leading or trailing {@code ::} gets a zero
     * group beside it, so {@code ::} always sits between two groups; the
     * {@code ::} becomes as many zero groups as the address lacks; and each
     * of the eight groups is padded to four digits and the colons dropped.
     * Text is joined with {@code ||}, which keeps a null address null, where
     * {@code concat} would read it as empty text.
     */
    private static String v6Key(String a) {
        String tail = "regexp_replace(" + a + ", '^.*:', '')";
        String high = "(" + octet(tail, 1) + " * 256 + " + octet(tail, 2) + ")";
        String low = "(" + octet(tail, 3) + " * 256 + " + octet(tail, 4) + ")";
        String hexTail = "CASE WHEN strpos(" + a + ", '.') = 0 THEN " + a + " ELSE (regexp_replace(" + a + ", '[0-9.]+$', '') || to_hex(" + high
            + ") || ':' || to_hex(" + low + ")) END";
        String inner = "regexp_replace(regexp_replace(" + hexTail + ", '^::', '0::'), '::$', '::0')";
        String colons = "(length(" + inner + ") - length(replace(" + inner + ", ':', '')))";
        String full = "CASE WHEN strpos(" + inner + ", '::') = 0 THEN " + inner + " ELSE replace(" + inner + ", '::', (':' || repeat('0:', " + GROUPS
            + " - " + colons + "))) END";
        return "regexp_replace(regexp_replace((':' || " + full + "), ':', ':000', 'g'), ':[0-9a-f]*([0-9a-f]{4})', '\\1', 'g')";
    }

    /**
     * The key of the address {@code value} as an SQL literal, read as stock
     * reads an address in a query; one that is not an address is refused
     * with stock's message.
     */
    static String keyLiteral(Object value) {
        return "'" + keyOf(value) + "'";
    }

    /** The key of the address {@code value}: the hex digits of its 16-byte form. */
    static String keyOf(Object value) {
        return HEX.formatHex(bytesOf(value));
    }

    /**
     * The key of the least address a range's lower bound {@code value}
     * admits, as stock reads the bound: the address itself when
     * {@code inclusive}, else the one after it; null when it admits none
     * (past the greatest address).
     */
    static String lowerKey(Object value, boolean inclusive) {
        InetAddress address = InetAddresses.forString(text(value));
        if (inclusive) {
            return keyOf(address);
        }
        return address.equals(InetAddressPoint.MAX_VALUE) ? null : keyOf(InetAddressPoint.nextUp(address));
    }

    /** As {@link #lowerKey}, the greatest address a range's upper bound admits; null before the least address. */
    static String upperKey(Object value, boolean inclusive) {
        InetAddress address = InetAddresses.forString(text(value));
        if (inclusive) {
            return keyOf(address);
        }
        return address.equals(InetAddressPoint.MIN_VALUE) ? null : keyOf(InetAddressPoint.nextDown(address));
    }

    private static String keyOf(InetAddress address) {
        return HEX.formatHex(InetAddressPoint.encode(address));
    }

    /**
     * The 16-byte form of the address {@code value} (text, as a query or a
     * hit writes it), the bytes stock sorts and buckets an ip field by.
     */
    static BytesRef encoded(Object value) {
        return new BytesRef(bytesOf(value));
    }

    /** The 16-byte form of the address a key holds. */
    static BytesRef encodedKey(Object key) {
        return new BytesRef(HEX.parseHex(checked(key)));
    }

    /** The address a key holds, as stock prints it ({@code 1.2.3.4}, or IPv6 compressed). */
    static String shown(Object key) {
        return NetworkAddress.format(InetAddressPoint.decode(HEX.parseHex(checked(key))));
    }

    /** The address in {@code encoded}, an address's 16-byte form, as stock prints it. */
    static String shownEncoded(BytesRef encoded) {
        return NetworkAddress.format(InetAddressPoint.decode(BytesRef.deepCopyOf(encoded).bytes));
    }

    private static byte[] bytesOf(Object value) {
        String text = text(value);
        byte[] plain = ipv4(text);
        return plain != null ? plain : InetAddressPoint.encode(InetAddresses.forString(text));
    }

    /** The 16-byte form of four plain decimal numbers with dots between; null for any other text, valid address or not. */
    private static byte[] ipv4(String text) {
        byte[] out = new byte[InetAddressPoint.BYTES];
        out[10] = out[11] = (byte) 0xff;
        int part = 12;
        int number = 0;
        int digits = 0;
        for (int i = 0; i <= text.length(); i++) {
            char c = i == text.length() ? '.' : text.charAt(i);
            if (c == '.' && digits > 0 && part < out.length) {
                out[part++] = (byte) number;
                number = 0;
                digits = 0;
            } else if (c >= '0' && c <= '9' && (digits == 0 || number > 0) && number * 10 + c - '0' <= 255) {
                number = number * 10 + c - '0';
                digits++;
            } else {
                return null;
            }
        }
        return part == out.length ? out : null;
    }

    private static String text(Object value) {
        return value instanceof BytesRef b ? b.utf8ToString() : value.toString();
    }

    private static String checked(Object key) {
        String text = key.toString().toLowerCase(Locale.ROOT);
        if (text.length() != KEY_DIGITS) {
            throw new IllegalStateException("[infino] [" + key + "] is not an address key");
        }
        return text;
    }

    /** The address {@code value} spells, as stock reads one in a query; null for text that is not one. */
    private static InetAddress address(Object value) {
        if (value == null) {
            return null;
        }
        try {
            return InetAddresses.forString(value.toString());
        } catch (IllegalArgumentException e) {
            return null;
        }
    }
}
