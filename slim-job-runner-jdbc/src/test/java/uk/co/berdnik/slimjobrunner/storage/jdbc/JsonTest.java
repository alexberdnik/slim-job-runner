package uk.co.berdnik.slimjobrunner.storage.jdbc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;

/** Round trips through {@link Json}. Numbers keep their value, not their boxed type. */
final class JsonTest {

    @Test
    void roundTripsScalars() {
        assertNull(roundTrip(null));
        assertEquals("value", roundTrip("value"));
        assertEquals("", roundTrip(""));
        assertEquals(true, roundTrip(true));
        assertEquals(false, roundTrip(false));
    }

    @Test
    void roundTripsNumbersByValue() {
        assertEquals(42, roundTrip(42));
        assertEquals(Integer.MIN_VALUE, roundTrip(Integer.MIN_VALUE));
        assertEquals(Integer.MAX_VALUE, roundTrip(Integer.MAX_VALUE));
        assertEquals(42L, assertInstanceOf(Number.class, roundTrip(42L)).longValue());
        assertEquals(Long.MIN_VALUE, roundTrip(Long.MIN_VALUE));
        assertEquals(Long.MAX_VALUE, roundTrip(Long.MAX_VALUE));
        assertEquals(4.2, roundTrip(4.2));
        assertEquals(Double.MAX_VALUE, roundTrip(Double.MAX_VALUE));
        assertEquals(Double.MIN_VALUE, roundTrip(Double.MIN_VALUE));
        assertEquals(-0.0, roundTrip(-0.0));
    }

    @Test
    void narrowsWholeNumbersThatFitIntoAnInt() {
        assertInstanceOf(Integer.class, roundTrip(42L));
        assertInstanceOf(Long.class, roundTrip(Long.MAX_VALUE));
        assertInstanceOf(Long.class, roundTrip(((long) Integer.MAX_VALUE) + 1));
    }

    @Test
    void writesPlainReadableJson() {
        assertEquals("{\"a\":[1,2],\"b\":1.5,\"c\":null}", Json.encode(params()));

        assertEquals(List.of("i", 1), roundTrip(List.of("i", 1)));
    }

    @Test
    void roundTripsNestedContainers() {
        final var address = new LinkedHashMap<String, Object>();
        address.put("city", "London");
        address.put("zip", null);

        final var params = new LinkedHashMap<String, Object>();
        params.put("address", address);
        params.put("items", List.of(Map.of("sku", "A-1"), List.of(1, 2, 3.5)));
        params.put("empty-map", Map.of());
        params.put("empty-list", List.of());
        params.put("nulls", Arrays.asList(null, null));

        assertEquals(params, roundTrip(params));
    }

    @Test
    void roundTripsStringsThatNeedEscaping() {
        final var params = new LinkedHashMap<String, Object>();
        params.put("unicode", "привет 🚀 日本語");
        params.put("escaped", "quotes \" ' backslash \\ newline \n tab \t");
        params.put("control", "\u0000\u001f");
        params.put("ключ с пробелом", "dotted.key");

        assertEquals(params, roundTrip(params));
    }

    @Test
    void rejectsUnsupportedValues() {
        assertThrows(IllegalArgumentException.class, () -> Json.encode(new Object()));
        assertThrows(IllegalArgumentException.class, () -> Json.encode(Map.of(1, "value")));
        assertThrows(IllegalArgumentException.class, () -> Json.encode(Double.NaN));
        assertThrows(IllegalArgumentException.class, () -> Json.encode(Double.POSITIVE_INFINITY));
    }

    @Test
    void roundTripsRemainingControlCharacters() {
        assertEquals(
                "backspace \b formfeed \f carriage \r",
                roundTrip("backspace \b formfeed \f carriage \r"));
    }

    @Test
    void decodesAllStringEscapes() {
        assertEquals("a/b\b\f\n\r\t\"\\", Json.decode("\"a\\/b\\b\\f\\n\\r\\t\\\"\\\\\""));
        assertEquals("A", Json.decode("\"\\u0041\""));
    }

    @Test
    void readsExponentNumbersAsDoubles() {
        assertEquals(1000.0, assertInstanceOf(Double.class, Json.decode("1e3")));
        assertEquals(1000.0, assertInstanceOf(Double.class, Json.decode("1E3")));
    }

    @Test
    void rejectsMalformedJson() {
        assertThrows(IllegalArgumentException.class, () -> Json.decode("["));
        assertThrows(IllegalArgumentException.class, () -> Json.decode("{\"key\" 1}"));
        assertThrows(IllegalArgumentException.class, () -> Json.decode("[1] extra"));
        assertThrows(IllegalArgumentException.class, () -> Json.decode("\"unterminated"));
        assertThrows(IllegalArgumentException.class, () -> Json.decode("[1 2]"));
        assertThrows(IllegalArgumentException.class, () -> Json.decode("{\"a\":1 \"b\":2}"));
        assertThrows(IllegalArgumentException.class, () -> Json.decode("\"\\x\""));
        assertThrows(IllegalArgumentException.class, () -> Json.decode("\"\\u12\""));
        assertThrows(IllegalArgumentException.class, () -> Json.decode("tru"));
    }

    private static Map<String, Object> params() {
        final var params = new LinkedHashMap<String, Object>();
        params.put("a", List.of(1, 2));
        params.put("b", 1.5);
        params.put("c", null);
        return params;
    }

    private static @Nullable Object roundTrip(final @Nullable Object value) {
        return Json.decode(Json.encode(value));
    }
}
