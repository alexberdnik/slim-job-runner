package uk.co.berdnik.slimjobrunner.storage.jdbc;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import org.jspecify.annotations.Nullable;

/**
 * JSON codec for job params.
 *
 * <p>The format is plain JSON, so the stored params stay readable. It does not keep the Java type
 * of numbers: an integral number is read back as an {@link Integer} when it fits and as a {@link
 * Long} otherwise, a fractional one as a {@link Double}.
 */
final class Json {

    private Json() {}

    static String encode(final @Nullable Object value) {
        final var json = new StringBuilder();
        write(json, value);
        return json.toString();
    }

    static @Nullable Object decode(final String json) {
        final var parser = new Parser(json);
        final var value = parser.value();
        parser.end();
        return value;
    }

    private static void write(final StringBuilder json, final @Nullable Object value) {
        switch (value) {
            case null -> json.append("null");
            case String string -> writeString(json, string);
            case Boolean bool -> json.append(bool);
            case Integer integer -> json.append(integer);
            case Long number -> json.append(number);
            case Double number -> {
                if (!Double.isFinite(number)) {
                    throw new IllegalArgumentException(
                            "job param is not a finite double: " + number);
                }
                json.append(number);
            }
            case Map<?, ?> map -> writeMap(json, map);
            case List<?> list -> writeList(json, list);
            default ->
                    throw new IllegalArgumentException(
                            "unsupported job param type: " + value.getClass().getName());
        }
    }

    private static void writeMap(final StringBuilder json, final Map<?, ?> map) {
        json.append('{');
        var first = true;
        for (final var entry : map.entrySet()) {
            if (!(entry.getKey() instanceof String key)) {
                throw new IllegalArgumentException(
                        "job param keys must be strings: " + entry.getKey());
            }
            if (!first) {
                json.append(',');
            }
            first = false;
            writeString(json, key);
            json.append(':');
            write(json, entry.getValue());
        }
        json.append('}');
    }

    private static void writeList(final StringBuilder json, final List<?> list) {
        json.append('[');
        var first = true;
        for (final var element : list) {
            if (!first) {
                json.append(',');
            }
            first = false;
            write(json, element);
        }
        json.append(']');
    }

    private static void writeString(final StringBuilder json, final String value) {
        json.append('"');
        for (var i = 0; i < value.length(); i++) {
            final var character = value.charAt(i);
            switch (character) {
                case '"' -> json.append("\\\"");
                case '\\' -> json.append("\\\\");
                case '\b' -> json.append("\\b");
                case '\f' -> json.append("\\f");
                case '\n' -> json.append("\\n");
                case '\r' -> json.append("\\r");
                case '\t' -> json.append("\\t");
                default -> {
                    if (character < 0x20) {
                        json.append(String.format(Locale.ROOT, "\\u%04x", (int) character));
                    } else {
                        json.append(character);
                    }
                }
            }
        }
        json.append('"');
    }

    private static final class Parser {
        private final String json;
        private int position;

        Parser(final String json) {
            this.json = json;
        }

        @Nullable Object value() {
            skipWhitespace();
            return switch (next()) {
                case '[' -> array();
                case '{' -> object();
                case '"' -> string();
                case 't' -> literal("rue", true);
                case 'f' -> literal("alse", false);
                case 'n' -> literal("ull", null);
                default -> number();
            };
        }

        void end() {
            skipWhitespace();
            if (position != json.length()) {
                throw error("unexpected trailing content");
            }
        }

        private List<@Nullable Object> array() {
            final var values = new ArrayList<@Nullable Object>();
            skipWhitespace();
            if (next() == ']') {
                return values;
            }
            position--;
            while (true) {
                values.add(value());
                skipWhitespace();
                final var delimiter = next();
                if (delimiter == ']') {
                    return values;
                }
                if (delimiter != ',') {
                    throw error("expected ',' or ']'");
                }
            }
        }

        private Map<String, @Nullable Object> object() {
            final var map = new LinkedHashMap<String, @Nullable Object>();
            skipWhitespace();
            if (next() == '}') {
                return map;
            }
            position--;
            while (true) {
                skipWhitespace();
                expect('"');
                final var key = string();
                skipWhitespace();
                expect(':');
                map.put(key, value());
                skipWhitespace();
                final var delimiter = next();
                if (delimiter == '}') {
                    return map;
                }
                if (delimiter != ',') {
                    throw error("expected ',' or '}'");
                }
            }
        }

        private String string() {
            final var string = new StringBuilder();
            while (true) {
                final var character = next();
                if (character == '"') {
                    return string.toString();
                }
                if (character != '\\') {
                    string.append(character);
                    continue;
                }
                appendEscape(string);
            }
        }

        private void appendEscape(final StringBuilder string) {
            final var escape = next();
            switch (escape) {
                case '"' -> string.append('"');
                case '\\' -> string.append('\\');
                case '/' -> string.append('/');
                case 'b' -> string.append('\b');
                case 'f' -> string.append('\f');
                case 'n' -> string.append('\n');
                case 'r' -> string.append('\r');
                case 't' -> string.append('\t');
                case 'u' -> appendUnicodeEscape(string);
                default -> throw error("invalid escape '\\" + escape + "'");
            }
        }

        private void appendUnicodeEscape(final StringBuilder string) {
            if (position + 4 > json.length()) {
                throw error("truncated unicode escape");
            }
            final var hex = json.substring(position, position + 4);
            string.append((char) Integer.parseInt(hex, 16));
            position += 4;
        }

        private Number number() {
            final var start = position - 1;
            while (position < json.length()
                    && "+-0123456789.eE".indexOf(json.charAt(position)) >= 0) {
                position++;
            }
            final var text = json.substring(start, position);
            if (text.indexOf('.') >= 0 || text.indexOf('e') >= 0 || text.indexOf('E') >= 0) {
                return Double.valueOf(text);
            }
            final var number = Long.parseLong(text);
            if (number >= Integer.MIN_VALUE && number <= Integer.MAX_VALUE) {
                return (int) number;
            }
            return number;
        }

        private @Nullable Object literal(final String remainder, final @Nullable Object value) {
            if (!json.startsWith(remainder, position)) {
                throw error("expected '" + remainder.charAt(0) + remainder + "'");
            }
            position += remainder.length();
            return value;
        }

        private void skipWhitespace() {
            while (position < json.length() && Character.isWhitespace(json.charAt(position))) {
                position++;
            }
        }

        private char next() {
            if (position >= json.length()) {
                throw error("unexpected end of json");
            }
            return json.charAt(position++);
        }

        private void expect(final char expected) {
            final var actual = next();
            if (actual != expected) {
                throw error("expected '" + expected + "' but found '" + actual + "'");
            }
        }

        private IllegalArgumentException error(final String message) {
            return new IllegalArgumentException(
                    message + " at position " + (position - 1) + ": " + json);
        }
    }
}
