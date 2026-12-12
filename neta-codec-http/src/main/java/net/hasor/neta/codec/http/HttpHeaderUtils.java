/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.function.Supplier;
import net.hasor.cobble.CharUtils;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.codec.http.headers.HttpDate;
import net.hasor.neta.codec.http.headers.HttpFieldSyntax;
import net.hasor.neta.codec.http.headers.HttpMediaType;

/** Reads, normalizes, and validates HTTP header fields independently of codec state. */
public final class HttpHeaderUtils implements HttpHeaderNames {
    private static final String[] SINGLETONS             = {//
            CONTENT_TYPE, CONTENT_LOCATION, CONTENT_RANGE, DATE, ETAG, LAST_MODIFIED, AUTHORIZATION,//
            PROXY_AUTHORIZATION, FROM, REFERER, USER_AGENT, SERVER, LOCATION, RETRY_AFTER, MAX_FORWARDS,//
            IF_MODIFIED_SINCE, IF_UNMODIFIED_SINCE, IF_RANGE, RANGE, AGE, EXPIRES, COOKIE };
    private static final long[]   BY_LENGTH              = indexByLength();
    private static final int      LETTERS                = 26;
    private static final long[]   BY_LENGTH_AND_INITIAL  = indexByInitial();
    private static final String   WEAK_ENTITY_TAG_PREFIX = "W/";

    private HttpHeaderUtils() {
    }

    // Field names and multiplicity

    /** Checks sender-side header-only restrictions. Extension fields follow their own field definitions. */
    public static boolean isHeaderOnlyField(String name) {
        switch (StringUtils.lowerCase(name, Locale.ROOT)) {
            case CONTENT_LENGTH:
            case TRANSFER_ENCODING:
            case HOST:
            case CONNECTION:
            case KEEP_ALIVE:
            case PROXY_CONNECTION:
            case UPGRADE:
            case TE:
            case TRAILER:
            case CONTENT_TYPE:
            case CONTENT_LANGUAGE:
            case CONTENT_LOCATION:
            case CONTENT_ENCODING:
            case CONTENT_RANGE:
            case COOKIE:
            case SET_COOKIE:
            case AUTHORIZATION:
            case PROXY_AUTHORIZATION:
            case WWW_AUTHENTICATE:
            case PROXY_AUTHENTICATE:
            case EXPECT:
            case RANGE:
            case IF_RANGE:
            case IF_MATCH:
            case IF_NONE_MATCH:
            case IF_MODIFIED_SINCE:
            case IF_UNMODIFIED_SINCE:
            case ACCEPT:
            case ACCEPT_CHARSET:
            case ACCEPT_ENCODING:
            case ACCEPT_LANGUAGE:
            case FROM:
            case REFERER:
            case USER_AGENT:
            case SERVER:
            case VIA:
            case LAST_MODIFIED:
            case MAX_FORWARDS:
            case CACHE_CONTROL:
            case PRAGMA:
            case AGE:
            case EXPIRES:
            case DATE:
            case LOCATION:
            case ALLOW:
            case RETRY_AFTER:
            case VARY:
                return true;
            default:
                return false;
        }
    }

    private static long[] indexByLength() {
        int longest = 0;
        for (String name : SINGLETONS) {
            longest = Math.max(longest, name.length());
        }

        // Each set bit identifies a singleton field with this name length.
        long[] mask = new long[longest + 1];
        for (int i = 0; i < SINGLETONS.length; i++) {
            mask[SINGLETONS[i].length()] |= 1L << i;
        }

        return mask;
    }

    private static long[] indexByInitial() {
        long[] masks = new long[BY_LENGTH.length * LETTERS];
        for (int i = 0; i < SINGLETONS.length; i++) {
            String name = SINGLETONS[i];
            int index = name.length() * LETTERS + name.charAt(0) - 'a';
            masks[index] |= 1L << i;
        }
        return masks;
    }

    /** Keeps per-message tracking in a scalar, without allocating a name set or lowercase strings. */
    public static long addSingletonField(long seen, String name, boolean http2) {
        int length = name.length();
        if (length == 0 || length >= BY_LENGTH.length) {
            return seen;
        }

        char first = name.charAt(0);
        int letter = (first | 0x20) - 'a';
        // Use the full comparison for non-ASCII characters, even though wire field names are ASCII.
        long candidates = first > 127 ? BY_LENGTH[length] : letter >= 0 && letter < LETTERS ? BY_LENGTH_AND_INITIAL[length * LETTERS + letter] : 0;
        while (candidates != 0) {
            int index = Long.numberOfTrailingZeros(candidates);
            String field = SINGLETONS[index];
            if (StringUtils.equalsIgnoreCase(field, name)) {
                if (http2 && StringUtils.equals(COOKIE, field)) {
                    return seen;
                }

                long bit = 1L << index;
                if ((seen & bit) != 0) {
                    throw new HttpProtocolStateException("duplicate singleton field: " + name);
                }

                return seen | bit;
            }

            candidates &= candidates - 1;
        }

        return seen;
    }

    /** Adds a field block to the caller's outgoing singleton-field mask. */
    public static long addSingletonFields(long seen, HttpHeaders headers, boolean http2) {
        long[] mask = { seen };
        headers.forEachHeader((name, value, sensitive) -> mask[0] = addSingletonField(mask[0], name, http2));
        return mask[0];
    }

    // Expect field

    /** Tests for a bare {@code 100-continue} expectation in any initial field line. */
    public static boolean hasContinueExpectation(HttpHeaders headers) {
        if (headers == null) {
            return false;
        }

        for (String value : headers.getValues(EXPECT)) {
            if (HttpCharSequences.containsTokenIgnoreCase(value, HttpHeaderValues.CONTINUE)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Evaluates all {@code Expect} field lines, ignoring empty list members.
     * @param headers complete request headers, or {@code null} when absent
     * @return {@link HttpStatus#CONTINUE} for {@code 100-continue},
     *         {@link HttpStatus#EXPECTATION_FAILED} for an unsupported expectation, or {@code null}
     *         when no expectation is expressed
     */
    public static HttpStatus evaluateRequestExpectation(HttpHeaders headers) {
        if (headers == null || !headers.containsHeader(EXPECT)) {
            return null;
        }

        HttpStatus expectation = null;
        for (String value : headers.getValues(EXPECT)) {
            if (StringUtils.isEmpty(value)) {
                continue;
            }

            for (String item : StringUtils.split(value, ',')) {
                String token = StringUtils.strip(item, " \t");
                if (StringUtils.isEmpty(token)) {
                    continue;
                }
                if (!HttpCharSequences.equalsIgnoreCase(HttpHeaderValues.CONTINUE, token)) {
                    return HttpStatus.EXPECTATION_FAILED;
                }

                expectation = HttpStatus.CONTINUE;
            }
        }

        return expectation;
    }

    // Max-Forwards

    /** Returns an ASCII decimal Max-Forwards value without outer whitespace, or null for an invalid value. */
    public static String normalizeMaxForwards(String value) {
        String digits = StringUtils.strip(value, " \t");
        if (StringUtils.isEmpty(digits)) {
            return null;
        }

        for (int i = 0; i < digits.length(); i++) {
            if (!CharUtils.isAsciiNumeric(digits.charAt(i))) {
                return null;
            }
        }
        return digits;
    }

    // Negotiation weights

    /** Whether the named representation preference field accepts negotiation weights. */
    public static boolean usesNegotiationWeights(String name) {
        return switch (name.length()) {
            case 6 -> StringUtils.equalsIgnoreCase(ACCEPT, name);
            case 14 -> StringUtils.equalsIgnoreCase(ACCEPT_CHARSET, name);
            case 15 -> StringUtils.equalsIgnoreCase(ACCEPT_ENCODING, name) || StringUtils.equalsIgnoreCase(ACCEPT_LANGUAGE, name);
            default -> false;
        };
    }

    /** Checks the syntax of any weight parameters in one representation preference field line. */
    public static boolean hasValidNegotiationWeights(String value) {
        int parameter = -1;
        boolean seenWeight = false;
        for (int i = 0; i <= value.length(); i++) {
            char ch = i == value.length() ? ',' : value.charAt(i);
            if (ch == '"') {
                i = negotiationQuotedEnd(value, i + 1);
                if (i == value.length()) {
                    return false;
                }
            } else if (ch == ';' || ch == ',') {
                if (parameter >= 0) {
                    int start = parameter;
                    int end = i;
                    while (start < end && isNegotiationOws(value.charAt(start))) {
                        start++;
                    }
                    while (end > start && isNegotiationOws(value.charAt(end - 1))) {
                        end--;
                    }
                    if (isNegotiationWeightParameter(value, start, end)) {
                        if (seenWeight || start + 1 == end || value.charAt(start + 1) != '=' || !validNegotiationWeight(value, start + 2, end)) {
                            return false;
                        }
                        seenWeight = true;
                    }
                }
                if (ch == ',') {
                    parameter = -1;
                    seenWeight = false;
                } else {
                    parameter = i + 1;
                }
            }
        }
        return true;
    }

    private static int negotiationQuotedEnd(String value, int start) {
        for (int i = start; i < value.length(); i++) {
            char ch = value.charAt(i);
            if (ch == '"') {
                return i;
            }
            if (ch == '\\') {
                i++;
            }
        }
        return value.length();
    }

    private static boolean isNegotiationWeightParameter(String value, int start, int end) {
        if (start == end || (value.charAt(start) != 'q' && value.charAt(start) != 'Q')) {
            return false;
        }
        return start + 1 == end || value.charAt(start + 1) == '=' || isNegotiationOws(value.charAt(start + 1));
    }

    private static boolean validNegotiationWeight(String value, int start, int end) {
        int length = end - start;
        if (length == 0 || length > 5) {
            return false;
        }
        char whole = value.charAt(start);
        if ((whole != '0' && whole != '1') || (length > 1 && value.charAt(start + 1) != '.')) {
            return false;
        }
        char largestDigit = whole == '1' ? '0' : '9';
        for (int i = start + 2; i < end; i++) {
            char digit = value.charAt(i);
            if (digit < '0' || digit > largestDigit) {
                return false;
            }
        }
        return true;
    }

    private static boolean isNegotiationOws(char ch) {
        return ch == ' ' || ch == '\t';
    }

    // Authentication challenges

    /** Returns the required challenge field for a 401 or 407 response, or null otherwise. */
    public static String requiredAuthenticationChallenge(String status) {
        return switch (status) {
            case "401" -> WWW_AUTHENTICATE;
            case "407" -> PROXY_AUTHENTICATE;
            default -> null;
        };
    }

    /** Check a nonempty list of challenges without interpreting individual authentication schemes. */
    public static boolean hasValidAuthenticationChallenges(String value) {
        int position = skipAuthenticationWhitespace(value, 0);
        while (true) {
            int schemeEnd = authenticationTokenEnd(value, position);
            if (schemeEnd == position) {
                return false;
            }
            position = skipAuthenticationWhitespace(value, schemeEnd);
            if (position < value.length() && value.charAt(position) != ',') {
                // Credentials must be separated from the scheme by SP. OWS is used around list commas.
                if (schemeEnd == position) {
                    return false;
                }
                for (int i = schemeEnd; i < position; i++) {
                    if (value.charAt(i) != ' ') {
                        return false;
                    }
                }
                int end = authenticationToken68End(value, position);
                if (end >= 0) {
                    position = end;
                } else {
                    position = authenticationParametersEnd(value, position);
                    if (position < 0) {
                        return false;
                    }
                }
            }
            if (position == value.length()) {
                return true;
            }
            position = skipAuthenticationWhitespace(value, position + 1);
        }
    }

    private static int authenticationParametersEnd(String value, int position) {
        Set<String> names = new HashSet<>();
        while (true) {
            int nameEnd = authenticationTokenEnd(value, position);
            if (nameEnd == position || nameEnd == value.length() || value.charAt(nameEnd) != '=') {
                return -1;
            }

            String name = StringUtils.lowerCase(value.substring(position, nameEnd), Locale.ROOT);
            if (!names.add(name)) {
                return -1;
            }
            int start = nameEnd + 1;
            boolean quoted = start < value.length() && value.charAt(start) == '"';
            if (!quoted && StringUtils.equals("realm", name)) {
                return -1;
            }
            int end = quoted ? authenticationQuotedEnd(value, start) : authenticationTokenEnd(value, start);
            if (end <= start) {
                return -1;
            }
            end = skipAuthenticationWhitespace(value, end);
            if (end == value.length()) {
                return end;
            }
            if (value.charAt(end) != ',') {
                return -1;
            }
            position = skipAuthenticationWhitespace(value, end + 1);
            int nextToken = authenticationTokenEnd(value, position);
            if (nextToken == position || nextToken == value.length() || value.charAt(nextToken) != '=') {
                return end;
            }
        }
    }

    private static int authenticationQuotedEnd(String value, int start) {
        for (int i = start + 1; i < value.length(); i++) {
            char ch = value.charAt(i);
            if (ch == '"') {
                return i + 1;
            }
            if (ch == '\\') {
                if (++i == value.length()) {
                    break;
                }
                ch = value.charAt(i);
            }
            if (ch != '\t' && (ch < ' ' || ch == 0x7f || ch > 0xff)) {
                return -1;
            }
        }
        return -1;
    }

    private static int authenticationToken68End(String value, int start) {
        int end = start;
        while (end < value.length() && (isAuthenticationAlphanumeric(value.charAt(end)) || "-._~+/".indexOf(value.charAt(end)) >= 0)) {
            end++;
        }
        if (end == start) {
            return -1;
        }
        while (end < value.length() && value.charAt(end) == '=') {
            end++;
        }
        end = skipAuthenticationWhitespace(value, end);
        return end == value.length() || value.charAt(end) == ',' ? end : -1;
    }

    private static int authenticationTokenEnd(String value, int start) {
        int end = start;
        while (end < value.length() && (isAuthenticationAlphanumeric(value.charAt(end)) || "!#$%&'*+-.^`_|~".indexOf(value.charAt(end)) >= 0)) {
            end++;
        }
        return end;
    }

    private static int skipAuthenticationWhitespace(String value, int position) {
        while (position < value.length() && (value.charAt(position) == ' ' || value.charAt(position) == '\t')) {
            position++;
        }
        return position;
    }

    private static boolean isAuthenticationAlphanumeric(char ch) {
        return ch >= 'a' && ch <= 'z' || ch >= 'A' && ch <= 'Z' || ch >= '0' && ch <= '9';
    }

    // Media types and multipart boundaries

    /** Checks the syntax of one media type and its parameters. */
    public static boolean validMediaType(String value) {
        return HttpMediaType.isValid(value);
    }

    /** Checks the media type and requires a valid boundary when it is multipart. */
    public static boolean validOptionsContentType(String value) {
        boolean multipart = StringUtils.startsWithIgnoreCase(StringUtils.stripStart(value, " \t"), "multipart/");
        return multipart ? HttpMediaType.multipartBoundary(value) != null : HttpMediaType.isValid(value);
    }

    /** Returns the decoded boundary parameter, or null if absent, malformed or repeated. */
    public static String extractMultipartBoundary(String contentType) {
        return HttpMediaType.multipartBoundary(contentType);
    }

    /** Validates the 206 media type and returns its multipart/byteranges boundary, if any. */
    public static String partialContentBoundary(String contentType, String contentRange) {
        if (contentType != null) {
            if (!validMediaType(contentType)) {
                throw new HttpProtocolStateException("invalid Content-Type in a 206 response");
            }

            String mediaType = HttpMediaType.baseType(contentType);
            if (StringUtils.equalsIgnoreCase("multipart/byteranges", mediaType)) {
                String boundary = extractMultipartBoundary(contentType);
                if (contentRange != null || boundary == null) {
                    throw new HttpProtocolStateException("multipart 206 requires a boundary and forbids a top-level Content-Range");
                }
                return boundary;
            }
        }
        return null;
    }

    /** Checks whether a byte or character may appear in an HTTP token. */
    public static boolean isHeaderTokenCharacter(int value) {
        return HttpFieldSyntax.isTokenCharacter(value);
    }

    /** Checks a decoded multipart boundary value against the MIME length and character rules. */
    public static boolean isValidMultipartBoundary(String boundary) {
        return HttpMediaType.isValidMultipartBoundary(boundary);
    }

    // URI-reference fields

    /** Validates a Referer URI reference and returns its scheme, or null for a relative reference. */
    public static String validateRefererAndGetScheme(String reference) {
        return validateUriReference(reference, REFERER);
    }

    /** Validates a Location URI reference, including a fragment when present. */
    public static void validateLocation(String reference) {
        validateUriReference(reference, LOCATION);
    }

    /** Validates the absolute or partial URI used as Content-Location. */
    public static void validateContentLocation(String reference) {
        validateUriReference(reference, CONTENT_LOCATION);
    }

    private static String validateUriReference(String reference, String field) {
        if (reference == null) {
            throw new HttpBadRequestException("requires a URI reference");
        }
        boolean referer = StringUtils.equals(field, REFERER);
        int fragment = reference.indexOf('#');
        if (fragment >= 0 && !StringUtils.equals(field, LOCATION)) {
            throw new HttpBadRequestException("must not contain a fragment");
        }

        // In a relative reference, the first path segment cannot contain a colon.
        int delimiter = StringUtils.indexOfAny(reference, ":/?#");
        boolean absolute = delimiter >= 0 && reference.charAt(delimiter) == ':';
        String scheme = absolute ? reference.substring(0, delimiter) : null;
        if (absolute && !HttpUriUtils.isUriScheme(scheme)) {
            throw new HttpBadRequestException("has an invalid URI scheme");
        }

        boolean httpScheme = StringUtils.equalsIgnoreCase("http", scheme) || StringUtils.equalsIgnoreCase("https", scheme);
        boolean webSocketScheme = StringUtils.equalsIgnoreCase("ws", scheme) || StringUtils.equalsIgnoreCase("wss", scheme);
        boolean requiresHost = httpScheme || webSocketScheme;

        int targetEnd = fragment < 0 ? reference.length() : fragment;
        int pathStart = absolute ? delimiter + 1 : 0;
        if (reference.startsWith("//", pathStart)) {
            int authorityStart = pathStart + 2;
            pathStart = authorityStart;
            while (pathStart < targetEnd) {
                char ch = reference.charAt(pathStart);
                if (ch == '/' || ch == '?') {
                    break;
                }
                if (referer && ch == '@') {
                    throw new HttpBadRequestException("must not contain userinfo");
                }
                pathStart++;
            }

            String authority = reference.substring(authorityStart, pathStart);
            if (!referer) {
                // A relative authority inherits the HTTP scheme of the request URI.
                HttpUriUtils.validateAuthority(authority, scheme == null || requiresHost, false);
            } else if (HttpUriUtils.validateHost(authority) == 0 && requiresHost) {
                throw new HttpBadRequestException("requires a nonempty host");
            }
        } else if (requiresHost) {
            throw new HttpBadRequestException("requires an authority for " + scheme);
        }

        HttpUriUtils.validatePathAndQuery(reference.substring(pathStart, targetEnd));
        if (fragment >= 0) {
            // RFC 3986 gives query and fragment the same character grammar.
            HttpUriUtils.validatePathAndQuery(reference.substring(fragment + 1));
        }
        return scheme;
    }

    // Connection fields

    /** Resolves HTTP/1 connection persistence, with close taking precedence. */
    static boolean isKeepAlive(HttpVersion version, HttpHeaders headers) {
        if (headers instanceof DefaultHttpHeaders defaults) {
            if (defaults.containsFieldToken(CONNECTION, HttpHeaderValues.CLOSE)) {
                return false;
            }
            return version.isKeepAliveDefault() || defaults.containsFieldToken(CONNECTION, HttpHeaderValues.KEEP_ALIVE);
        }

        boolean keepAlive = false;
        if (headers != null) {
            for (String value : headers.getValues(CONNECTION)) {
                if (HttpCharSequences.containsTokenIgnoreCase(value, HttpHeaderValues.CLOSE)) {
                    return false;
                }
                keepAlive |= HttpCharSequences.containsTokenIgnoreCase(value, HttpHeaderValues.KEEP_ALIVE);
            }
        }
        return keepAlive || version.isKeepAliveDefault();
    }

    /** Reads and validates the Connection options across all field lines. */
    public static Set<String> connectionOptions(HttpHeaders headers) {
        return connectionOptionsFromValues(headers.getValues(CONNECTION));
    }

    /** Reads and validates options from separately supplied Connection field lines. */
    public static Set<String> connectionOptionsFromValues(List<String> fields) {
        Set<String> options = new HashSet<>();
        for (String field : fields) {
            for (String item : StringUtils.split(field, ',')) {
                String option = StringUtils.strip(item, " \t");
                if (StringUtils.isEmpty(option)) {
                    continue;
                }
                for (int index = 0; index < option.length(); index++) {
                    if (!isHeaderTokenCharacter(option.charAt(index))) {
                        throw new HttpBadRequestException("invalid Connection option");
                    }
                }
                options.add(StringUtils.lowerCase(option, Locale.ROOT));
            }
        }
        return options;
    }

    /** Appends Connection: close when no existing field line already requests closure. */
    public static void ensureConnectionClose(HttpHeaders headers) {
        for (String value : headers.getValues(CONNECTION)) {
            for (String option : StringUtils.split(value, ',')) {
                if (StringUtils.equalsIgnoreCase(HttpHeaderValues.CLOSE, StringUtils.trim(option))) {
                    return;
                }
            }
        }
        headers.addHeader(CONNECTION, HttpHeaderValues.CLOSE);
    }

    // Content coding

    static HttpBodyCoding selectContentCoding(HttpHeaders headers) {
        int gzip = -1;
        int deflate = -1;
        int wildcard = -1;
        int identity = -1;
        for (String field : headers.getValues(ACCEPT_ENCODING)) {
            for (String item : StringUtils.split(field, ',')) {
                int semi = item.indexOf(';');
                String token = StringUtils.strip(semi < 0 ? item : item.substring(0, semi), " \t");
                int weight = semi < 0 ? 1000 : contentCodingQuality(StringUtils.strip(item.substring(semi + 1), " \t"));
                HttpBodyCoding coding = HttpBodyCoding.fromToken(token);
                if (coding == HttpBodyCoding.GZIP) {
                    gzip = Math.max(gzip, weight);
                } else if (coding == HttpBodyCoding.DEFLATE) {
                    deflate = Math.max(deflate, weight);
                } else if (StringUtils.equals("*", token)) {
                    wildcard = Math.max(wildcard, weight);
                } else if (StringUtils.equalsIgnoreCase(HttpHeaderValues.IDENTITY, token)) {
                    identity = Math.max(identity, weight);
                }
            }
        }

        gzip = gzip < 0 ? wildcard : gzip;
        deflate = deflate < 0 ? wildcard : deflate;
        int best = Math.max(gzip, deflate);
        return best <= 0 || best < identity ? null : gzip >= deflate ? HttpBodyCoding.GZIP : HttpBodyCoding.DEFLATE;
    }

    private static int contentCodingQuality(String parameter) {
        if (!StringUtils.startsWithIgnoreCase(parameter, "q=")) {
            return 0;
        }

        String value = parameter.substring(2);
        if (value.isEmpty() || value.length() > 5) {
            return 0;
        }
        char first = value.charAt(0);
        if (first != '0' && first != '1' || value.length() > 1 && value.charAt(1) != '.') {
            return 0;
        }

        int weight = (first - '0') * 1000;
        int place = 100;
        for (int i = 2; i < value.length(); i++, place /= 10) {
            int digit = value.charAt(i) - '0';
            if (digit < 0 || digit > 9 || first == '1' && digit != 0) {
                return 0;
            }
            weight += digit * place;
        }
        return weight;
    }

    static long contentCodingInputLength(HttpHeaders headers) {
        String field = StringUtils.strip(headers.getString(CONTENT_LENGTH), " \t");
        if (StringUtils.isEmpty(field)) {
            return -1;
        }
        for (int i = 0; i < field.length(); i++) {
            char octet = field.charAt(i);
            if (octet < '0' || octet > '9') {
                return -1;
            }
        }
        return headers.getLong(CONTENT_LENGTH, -1);
    }

    static List<HttpBodyCoding> contentDecodingOrder(HttpHeaders headers) {
        List<HttpBodyCoding> order = new ArrayList<>();
        for (String field : headers.getValues(CONTENT_ENCODING)) {
            for (String item : StringUtils.split(field, ',')) {
                String token = StringUtils.strip(item, " \t");
                if (StringUtils.equalsIgnoreCase(HttpHeaderValues.IDENTITY, token)) {
                    continue;
                }
                HttpBodyCoding coding = HttpBodyCoding.fromToken(token);
                if (coding == null) {
                    return List.of();
                }
                order.add(coding);
            }
        }
        Collections.reverse(order);
        return order;
    }

    static boolean isContentCodingTransformForbidden(HttpHeaders headers) {
        if (headers.containsHeader(CONTENT_RANGE) || headers.containsHeader("signature") || headers.containsHeader("signature-input")) {
            return true;
        }
        for (String field : headers.getValues(CACHE_CONTROL)) {
            if (HttpCharSequences.containsTokenIgnoreCase(field, HttpHeaderValues.NO_TRANSFORM)) {
                return true;
            }
        }
        return false;
    }

    static void addVaryToken(HttpHeaders headers, String token) {
        for (String field : headers.getValues(VARY)) {
            if (HttpCharSequences.containsTokenIgnoreCase(field, "*") || HttpCharSequences.containsTokenIgnoreCase(field, token)) {
                return;
            }
        }
        headers.addHeader(VARY, token);
    }

    static void rewriteEncodedContentHeaders(HttpHeaders headers, HttpBodyCoding coding, HttpVersion version) {
        headers.setHeader(CONTENT_ENCODING, coding.token());
        headers.removeHeader(CONTENT_LENGTH);
        if (HttpVersion.HTTP_1_1.equals(version)) {
            headers.setHeader(TRANSFER_ENCODING, HttpHeaderValues.CHUNKED);
        } else if (HttpVersion.HTTP_1_0.equals(version)) {
            headers.removeHeader(TRANSFER_ENCODING);
            headers.setHeader(CONNECTION, HttpHeaderValues.CLOSE);
        }
        headers.removeHeader(ACCEPT_RANGES);
        rewriteTransformedRepresentationHeaders(headers);
    }

    static void rewriteDecodedContentHeaders(HttpHeaders headers) {
        headers.removeHeader(CONTENT_ENCODING);
        headers.removeHeader(CONTENT_LENGTH);
        headers.removeHeader(ACCEPT_RANGES);
        rewriteTransformedRepresentationHeaders(headers);
    }

    private static void rewriteTransformedRepresentationHeaders(HttpHeaders headers) {
        removeContentCodingIntegrityFields(headers);
        String tag = headers.getString(ETAG);
        if (tag != null && StringUtils.strip(tag, " \t").startsWith("\"")) {
            headers.setHeader(ETAG, "W/" + StringUtils.strip(tag, " \t"));
        }

        List<String> declarations = headers.getValues(TRAILER);
        if (!declarations.isEmpty()) {
            List<String> fields = new ArrayList<>();
            for (String value : declarations) {
                for (String item : StringUtils.split(value, ',')) {
                    String field = StringUtils.strip(item, " \t");
                    if (!isContentCodingIntegrityField(field)) {
                        fields.add(field);
                    }
                }
            }
            if (fields.isEmpty()) {
                headers.removeHeader(TRAILER);
            } else {
                headers.setHeader(TRAILER, String.join(", ", fields));
            }
        }
    }

    static void removeContentCodingIntegrityFields(HttpHeaders headers) {
        headers.removeHeader(CONTENT_MD5);
        headers.removeHeader("digest");
        headers.removeHeader("content-digest");
        headers.removeHeader("repr-digest");
    }

    private static boolean isContentCodingIntegrityField(String field) {
        return StringUtils.equalsIgnoreCase(CONTENT_MD5, field) || StringUtils.equalsIgnoreCase("digest", field) || StringUtils.equalsIgnoreCase("content-digest", field) || StringUtils.equalsIgnoreCase("repr-digest", field);
    }

    // Transfer coding and trailers

    /** Checks a Transfer-Encoding field line for a coding that remains after dechunking. */
    public static boolean hasTransferCodingOtherThanChunked(String value) {
        if (StringUtils.isEmpty(value)) {
            return false;
        }
        for (String item : StringUtils.split(value, ',')) {
            String coding = StringUtils.strip(item, " \t");
            if (StringUtils.isNotEmpty(coding) && !StringUtils.equalsIgnoreCase(HttpHeaderValues.CHUNKED, coding)) {
                return true;
            }
        }
        return false;
    }

    /** Validates the outgoing HTTP/1 request TE field value. */
    public static void validateRequestTe(ByteBuf line, int offset, int length) {
        int end = offset + length;
        int pos = skipWhitespace(line, offset, end);
        while (pos < end) {
            int codingEnd = tokenEnd(line, pos, end);
            if (codingEnd == pos) {
                throw new HttpProtocolStateException("invalid TE coding");
            }
            if (HttpCharSequences.equalsIgnoreCase(line, pos, codingEnd - pos, HttpHeaderValues.CHUNKED)) {
                throw new HttpProtocolStateException("TE must not advertise chunked");
            }

            boolean trailers = HttpCharSequences.equalsIgnoreCase(line, pos, codingEnd - pos, HttpHeaderValues.TRAILERS);
            pos = skipWhitespace(line, codingEnd, end);
            while (pos < end && line.getUInt8(pos) == ';') {
                if (trailers) {
                    throw new HttpProtocolStateException("TE trailers does not accept parameters");
                }
                int nameStart = skipWhitespace(line, pos + 1, end);
                int nameEnd = tokenEnd(line, nameStart, end);
                int valueEnd = outboundParameterEnd(line, nameStart, nameEnd, end);
                pos = skipWhitespace(line, valueEnd, end);
                if (HttpCharSequences.equalsIgnoreCase(line, nameStart, nameEnd - nameStart, "q")) {
                    validateTeWeight(line, nameEnd, valueEnd);
                    if (pos < end && line.getUInt8(pos) == ';') {
                        throw new HttpProtocolStateException("TE weight must be the last parameter");
                    }
                }
            }
            if (pos == end) {
                break;
            }
            if (line.getUInt8(pos) != ',') {
                throw new HttpProtocolStateException("invalid TE list separator");
            }
            pos = skipWhitespace(line, pos + 1, end);
            if (pos == end) {
                throw new HttpProtocolStateException("empty TE list member");
            }
        }
    }

    private static void validateTeWeight(ByteBuf line, int equals, int end) {
        int length = end - equals;
        if (length < 2 || length > 6 || line.getUInt8(equals) != '=') {
            throw new HttpProtocolStateException("invalid TE quality value");
        }
        int whole = line.getUInt8(equals + 1);
        boolean invalidWholeDigit = (whole != '0' && whole != '1');
        if (invalidWholeDigit || (length > 2 && line.getUInt8(equals + 2) != '.')) {
            throw new HttpProtocolStateException("invalid TE quality value");
        }
        int maximumDigit = whole == '1' ? '0' : '9';
        for (int i = equals + 3; i < end; i++) {
            int digit = line.getUInt8(i);
            if (digit < '0' || digit > maximumDigit) {
                throw new HttpProtocolStateException("invalid TE quality value");
            }
        }
    }

    static boolean isCompressionCoding(ByteBuf line, int offset, int length) {
        boolean gzip = HttpCharSequences.equalsIgnoreCase(line, offset, length, HttpHeaderValues.GZIP) || HttpCharSequences.equalsIgnoreCase(line, offset, length, HttpHeaderValues.X_GZIP);
        boolean deflate = HttpCharSequences.equalsIgnoreCase(line, offset, length, HttpHeaderValues.DEFLATE);
        boolean compress = HttpCharSequences.equalsIgnoreCase(line, offset, length, HttpHeaderValues.COMPRESS) || HttpCharSequences.equalsIgnoreCase(line, offset, length, "x-compress");
        return gzip || deflate || compress;
    }

    static int inboundParameterEnd(ByteBuf line, int pos, int end, boolean valueRequired) {
        pos = skipWhitespace(line, pos, end);
        int start = pos;
        pos = tokenEnd(line, pos, end);
        if (pos == start) {
            throw new HttpBadRequestException("empty parameter name");
        }

        pos = skipWhitespace(line, pos, end);
        if (pos == end || line.getUInt8(pos) != '=') {
            if (valueRequired) {
                throw new HttpBadRequestException("missing transfer parameter value");
            }
            return pos;
        }

        return parameterValueEnd(line, skipWhitespace(line, pos + 1, end), end);
    }

    static int outboundParameterEnd(ByteBuf line, int nameStart, int nameEnd, int end) {
        if (nameEnd == nameStart || nameEnd == end || line.getUInt8(nameEnd) != '=') {
            throw new HttpProtocolStateException("transfer coding parameter requires a name and an immediate '='");
        }

        // RFC 9110 allows BWS around '=' on receipt only.
        return parameterValueEnd(line, nameEnd + 1, end);
    }

    private static int parameterValueEnd(ByteBuf line, int pos, int end) {
        if (pos < end && line.getUInt8(pos) == '"') {
            while (++pos < end) {
                int value = line.getUInt8(pos);
                if (value == '"') {
                    return pos + 1;
                }

                if (value == '\\') {
                    if (++pos == end) {
                        break;
                    }
                    value = line.getUInt8(pos);
                }
                if ((value < 32 && value != '\t') || value == 127) {
                    throw new HttpBadRequestException("invalid quoted parameter value");
                }
            }
            throw new HttpBadRequestException("unterminated quoted parameter value");
        }

        int start = pos;
        pos = tokenEnd(line, pos, end);
        if (pos == start) {
            throw new HttpBadRequestException("empty parameter value");
        }

        return pos;
    }

    static int skipWhitespace(ByteBuf line, int pos, int end) {
        while (pos < end && (line.getUInt8(pos) == ' ' || line.getUInt8(pos) == '\t')) {
            pos++;
        }
        return pos;
    }

    static int tokenEnd(ByteBuf line, int pos, int end) {
        while (pos < end && isHeaderTokenCharacter(line.getUInt8(pos))) {
            pos++;
        }
        return pos;
    }

    /** Checks whether the body carries an HTTP/1 transfer coding other than chunked framing. */
    public static boolean hasAppliedTransferCoding(HttpHeaders headers) {
        if (headers == null || !headers.containsHeader(TRANSFER_ENCODING)) {
            return false;
        }

        for (String field : headers.getValues(TRANSFER_ENCODING)) {
            if (hasTransferCodingOtherThanChunked(field)) {
                return true;
            }
        }
        return false;
    }

    /** Detects a present Transfer-Encoding field that cannot be handled by dechunking alone. */
    public static boolean hasUnsupportedTransferCoding(HttpHeaders headers) {
        if (headers == null || !headers.containsHeader(TRANSFER_ENCODING)) {
            return false;
        }

        // Allow only one bare chunked transfer coding.
        boolean chunked = false;
        for (String value : headers.getValues(TRANSFER_ENCODING)) {
            int offset = 0;
            while (offset < value.length()) {
                while (offset < value.length() && (value.charAt(offset) == ',' || value.charAt(offset) == ' ' || value.charAt(offset) == '\t')) {
                    offset++;
                }
                if (offset == value.length()) {
                    break;
                }

                for (int i = 0; i < HttpHeaderValues.CHUNKED.length(); i++) {
                    if (offset == value.length() || (value.charAt(offset++) | 0x20) != HttpHeaderValues.CHUNKED.charAt(i)) {
                        return true;
                    }
                }
                while (offset < value.length() && (value.charAt(offset) == ' ' || value.charAt(offset) == '\t')) {
                    offset++;
                }
                boolean hasTrailingCharacters = offset < value.length() && value.charAt(offset) != ',';
                if (chunked || hasTrailingCharacters) {
                    return true;
                }

                chunked = true;
            }
        }

        return !chunked;
    }

    /**
     * RFC 9110 Section 6.5: the names declared in the initial Trailer field must be eligible
     * trailer fields; framing and other header-only fields are rejected outright.
     */
    static void validateTrailerDeclarations(ByteBuf value, int offset, int length) {
        int end = offset + length;
        int pos = offset;
        while (pos < end) {
            int start = pos;
            while (pos < end && value.getUInt8(pos) != ',') {
                pos++;
            }

            int nameStart = start;
            int nameLimit = pos;
            while (nameStart < nameLimit && (value.getUInt8(nameStart) == ' ' || value.getUInt8(nameStart) == '\t')) {
                nameStart++;
            }

            while (nameLimit > nameStart && (value.getUInt8(nameLimit - 1) == ' ' || value.getUInt8(nameLimit - 1) == '\t')) {
                nameLimit--;
            }

            if (nameLimit == nameStart) {
                throw new HttpBadRequestException("empty Trailer declaration");
            }

            for (int i = nameStart; i < nameLimit; i++) {
                if (!HttpFieldSyntax.isTokenCharacter(value.getUInt8(i))) {
                    throw new HttpBadRequestException("invalid Trailer field name");
                }
            }

            String declared = value.getString(nameStart, nameLimit - nameStart, StandardCharsets.ISO_8859_1);
            if (isHeaderOnlyField(StringUtils.lowerCase(declared, Locale.ROOT))) {
                throw new HttpBadRequestException("header-only field declared in Trailer: " + declared);
            }
            pos++;
        }
    }

    static void validateInboundFramingTrailers(ByteBuf line, int nameStart, int nameLength) {
        if (HttpCharSequences.equalsIgnoreCase(line, nameStart, nameLength, CONTENT_LENGTH) || HttpCharSequences.equalsIgnoreCase(line, nameStart, nameLength, TRANSFER_ENCODING)) {
            throw new HttpBadRequestException("message framing field in trailer");
        }
    }

    static void validateInboundFramingTrailers(HttpHeaders headers) {
        if (headers.containsHeader(CONTENT_LENGTH) || headers.containsHeader(TRANSFER_ENCODING)) {
            throw new HttpBadRequestException("message framing field in trailer");
        }
    }

    static void validateOutgoingTrailer(HttpHeaders headers) {
        for (String name : headers.headerNames()) {
            if (isHeaderOnlyField(name)) {
                throw new HttpBadRequestException("header-only field in trailer: " + name);
            }
        }
    }

    static void normalizeAggregatedFraming(HttpHeaders headers, int contentLength) {
        String encoding = transferEncodingValue(headers);
        boolean decodedChunked = false;
        if (encoding != null) {
            int chunkedStart = finalChunkedStart(encoding);
            if (chunkedStart >= 0) {
                int remainingEnd = listValueEnd(encoding, chunkedStart);
                if (remainingEnd > 0) {
                    headers.setHeader(TRANSFER_ENCODING, encoding.substring(0, remainingEnd));
                    headers.removeHeader(CONTENT_LENGTH);
                    return;
                }

                headers.removeHeader(TRANSFER_ENCODING);
                decodedChunked = true;
            } else {
                // The content still carries these transfer codings; dechunking did not decode them.
                headers.removeHeader(CONTENT_LENGTH);
                return;
            }
        }

        if (decodedChunked || headers.getLong(CONTENT_LENGTH, -1) != contentLength) {
            headers.setHeader(CONTENT_LENGTH, Integer.toString(contentLength));
        }
    }

    static boolean hasFinalChunkedCoding(HttpHeaders headers) {
        String encoding = transferEncodingValue(headers);
        return encoding != null && finalChunkedStart(encoding) >= 0;
    }

    static void prepareHttp1TrailerHeaders(HttpHeaders headers, HttpVersion version, HttpHeaders trailers) {
        if (!HttpVersion.HTTP_1_1.equals(version)) {
            throw new HttpProtocolStateException("HTTP/1 trailers require HTTP/1.1 chunked framing");
        }

        validateOutgoingTrailer(trailers);
        String encoding = transferEncodingValue(headers);
        if (encoding == null || listValueEnd(encoding, encoding.length()) == 0) {
            headers.setHeader(TRANSFER_ENCODING, HttpHeaderValues.CHUNKED);
        } else if (finalChunkedStart(encoding) < 0) {
            headers.setHeader(TRANSFER_ENCODING, encoding + ", " + HttpHeaderValues.CHUNKED);
        }
        headers.removeHeader(CONTENT_LENGTH);
        headers.setHeader(TRAILER, String.join(", ", trailers.headerNames()));
    }

    private static String transferEncodingValue(HttpHeaders headers) {
        String encoding = headers != null ? headers.getString(TRANSFER_ENCODING) : null;
        if (encoding == null) {
            return null;
        }

        List<String> values = headers.getValues(TRANSFER_ENCODING);
        return values.size() > 1 ? String.join(", ", values) : encoding;
    }

    private static int finalChunkedStart(String value) {
        int end = listValueEnd(value, value.length());
        int start = 0;
        boolean quoted = false;

        for (int i = 0; i < end; i++) {
            char next = value.charAt(i);
            if (quoted && next == '\\') {
                i++;
            } else if (next == '"') {
                quoted = !quoted;
            } else if (!quoted && next == ',') {
                start = i + 1;
            }
        }
        while (start < end && (value.charAt(start) == ' ' || value.charAt(start) == '\t')) {
            start++;
        }

        if (quoted || end - start != HttpHeaderValues.CHUNKED.length()) {
            return -1;
        }

        for (int i = 0; i < HttpHeaderValues.CHUNKED.length(); i++) {
            if ((value.charAt(start + i) | 0x20) != HttpHeaderValues.CHUNKED.charAt(i)) {
                return -1;
            }
        }

        return start;
    }

    private static int listValueEnd(String value, int end) {
        while (end > 0) {
            char last = value.charAt(end - 1);
            if (last != ' ' && last != '\t' && last != ',') {
                break;
            }

            end--;
        }
        return end;
    }

    // Field lists

    /** Validates the Allow field, requiring it for a 405 response. */
    public static void validateAllowHeader(HttpHeaders headers, int statusCode) {
        List<String> allowedMethods = headers == null ? List.of() : headers.getValues(ALLOW);
        if (statusCode == HttpStatus.METHOD_NOT_ALLOWED.code() && allowedMethods.isEmpty()) {
            throw new IllegalArgumentException("A 405 response requires Allow");
        }
        if (!HttpMethod.isValidAllowField(allowedMethods)) {
            throw new IllegalArgumentException("Allow requires a list of HTTP methods");
        }
    }

    /** Combines multiple Cookie fields for HTTP consumers that expect one cookie string. */
    public static void combineCookieFields(HttpHeaders headers) {
        List<String> cookies = headers.getValues(COOKIE);
        if (cookies.size() > 1) {
            headers.setHeader(COOKIE, String.join("; ", cookies));
        }
    }

    /** Adds a Vary field name unless already present or covered by a wildcard. */
    public static void addVaryField(HttpHeaders headers, String fieldName) {
        List<String> fields = headers.getValues(VARY);
        for (String field : fields) {
            for (String member : StringUtils.split(field, ',')) {
                String name = StringUtils.strip(member, " \t");
                if (StringUtils.equals("*", name) || StringUtils.equalsIgnoreCase(fieldName, name)) {
                    return;
                }
            }
        }

        if (fields.size() == 1) {
            String first = fields.get(0);
            headers.setHeader(VARY, StringUtils.isBlank(first) ? fieldName : first + ", " + fieldName);
        } else {
            // Keep the original field lines and their order when extending the list.
            headers.addHeader(VARY, fieldName);
        }
    }

    /** Supplies a default User-Agent and honours an explicitly empty value as suppression. */
    public static void applyDefaultUserAgent(HttpHeaders headers, String defaultValue) {
        List<String> userAgents = headers.getValues(USER_AGENT);
        if (userAgents.isEmpty()) {
            headers.addHeader(USER_AGENT, defaultValue);
        } else if (userAgents.size() == 1 && StringUtils.isEmpty(StringUtils.strip(userAgents.get(0), " \t"))) {
            headers.removeHeader(USER_AGENT);
        }
    }

    // Outbound response fields

    /** Validates and normalizes outgoing Location, Content-Location, ETag, Expires, and Retry-After values. */
    public static String normalizeResponseFieldValue(String name, String value) {
        boolean location = StringUtils.equalsIgnoreCase(LOCATION, name);
        boolean contentLocation = StringUtils.equalsIgnoreCase(CONTENT_LOCATION, name);
        boolean entityTag = StringUtils.equalsIgnoreCase(ETAG, name);
        boolean expires = StringUtils.equalsIgnoreCase(EXPIRES, name);
        boolean retryAfter = StringUtils.equalsIgnoreCase(RETRY_AFTER, name);
        boolean uriField = location || contentLocation;
        boolean validatesField = uriField || entityTag || expires || retryAfter;
        if (!validatesField) {
            return value;
        }

        if (value == null) {
            throw new IllegalArgumentException("value must not be null");
        }

        if (uriField) {
            try {
                if (location) {
                    validateLocation(value);
                } else {
                    validateContentLocation(value);
                }
            } catch (HttpBadRequestException failure) {
                throw new IllegalArgumentException(location ? "Invalid Location URI reference" : "Invalid Content-Location URI reference", failure);
            }
            return value;
        }
        if (entityTag) {
            if (!isValidEntityTag(value)) {
                throw new IllegalArgumentException("Invalid ETag");
            }
            return value;
        }

        String field = StringUtils.strip(value, " \t");
        if (expires && StringUtils.equals(field, "0")) {
            // Preserve the cache meaning of the legacy sentinel without sending an invalid date.
            return "Thu, 01 Jan 1970 00:00:00 GMT";
        }
        if (!expires && StringUtils.isNotEmpty(field) && StringUtils.containsOnly(field, "0123456789")) {
            return field;
        }

        HttpDate date = HttpDate.parse(field);
        if (date == null) {
            throw new IllegalArgumentException(expires ? "Expires requires an HTTP date" : "Retry-After requires delay seconds or an HTTP date");
        }
        return date.formatImfFixdate();
    }

    // Date fields

    /** Normalizes a singleton Date, using a valid IMF-fixdate fallback if it cannot be parsed. */
    public static void normalizeDateHeader(HttpHeaders headers, Supplier<String> currentDate) {
        List<String> dates = headers.getValues(DATE);
        if (dates.size() == 1) {
            normalizeExplicitDate(headers, dates.get(0), currentDate);
        }
    }

    /**
     * Normalizes a singleton Last-Modified and limits it to Date.
     * The supplied fallback provides a valid IMF-fixdate when no usable Date is present.
     * @return whether a malformed singleton must be omitted after validator checks
     */
    public static boolean normalizeLastModified(HttpHeaders headers, Supplier<String> currentDate) {
        String lastModified = headers.getString(LAST_MODIFIED);
        if (lastModified == null || headers.getValues(LAST_MODIFIED).size() != 1) {
            return false;
        }

        HttpDate modified = HttpDate.parse(lastModified);
        if (modified == null) {
            return true;
        }
        List<String> dates = headers.getValues(DATE);
        if (dates.size() > 1) {
            return false;
        }

        String date = dates.isEmpty() ? currentDate.get() : normalizeExplicitDate(headers, dates.get(0), currentDate);
        HttpDate origination = HttpDate.parseImfFixdate(date);

        // Keep the date compared here and the one sent on the wire identical.
        if (dates.isEmpty()) {
            headers.addHeader(DATE, date);
        }
        String normalized = modified.isAfter(origination) ? date : modified.formatImfFixdate();
        if (!StringUtils.equals(lastModified, normalized)) {
            headers.setHeader(LAST_MODIFIED, normalized);
        }
        return false;
    }

    private static String normalizeExplicitDate(HttpHeaders headers, String value, Supplier<String> currentDate) {
        HttpDate parsed = HttpDate.parse(value);
        // The origin still needs a valid Date when the application cannot supply one.
        String date = parsed == null ? currentDate.get() : parsed.formatImfFixdate();
        if (!StringUtils.equals(value, date)) {
            headers.setHeader(DATE, date);
        }
        return date;
    }

    // Entity tags

    /** Checks a field value containing a single strong or weak entity tag. */
    public static boolean isValidEntityTag(String value) {
        return value != null && entityTagEnd(value, 0) == value.length();
    }

    /** Checks the syntax of a strong entity tag. */
    public static boolean isStrongEntityTag(String value) {
        return value != null && opaqueTagEnd(value, 0) == value.length();
    }

    /** Checks all field lines of an outgoing If-Match or If-None-Match condition. */
    public static boolean isValidEntityTagCondition(List<String> fields) {
        for (String field : fields) {
            if (field == null) {
                return false;
            }
            String value = StringUtils.strip(field, " \t");
            if (StringUtils.isEmpty(value) || StringUtils.equals("*", value)) {
                return fields.size() == 1;
            }
            if (!isEntityTagList(value)) {
                return false;
            }
        }
        return true;
    }

    /**
     * Checks whether a received If-Match or If-None-Match condition matches the
     * selected representation. The wildcard matches any current representation,
     * including one that has no entity tag. Invalid conditions do not match.
     *
     * @param fields the received field lines in order
     * @param exists whether there is a current representation
     * @param currentTag the current representation's entity tag, or null
     * @param strong whether to require strong comparison
     */
    public static boolean matchesEntityTagCondition(List<String> fields, boolean exists, String currentTag, boolean strong) {
        if (!exists || fields.isEmpty()) {
            return false;
        }
        if (fields.size() == 1 && StringUtils.equals("*", StringUtils.strip(fields.get(0), " \t"))) {
            return true;
        }
        if (!isValidEntityTag(currentTag) || strong && !isStrongEntityTag(currentTag)) {
            return false;
        }

        String opaque = StringUtils.removeStart(currentTag, WEAK_ENTITY_TAG_PREFIX);
        boolean matched = false;
        for (String value : fields) {
            if (value == null) {
                return false;
            }

            // A recipient ignores empty list members. The quoted opaque tag may contain commas.
            int start = HttpFieldSyntax.skipOptionalWhitespace(value, 0, value.length());
            while (start < value.length()) {
                if (value.charAt(start) == ',') {
                    start = HttpFieldSyntax.skipOptionalWhitespace(value, start + 1, value.length());
                    continue;
                }
                int end = entityTagEnd(value, start);
                if (end < 0) {
                    return false;
                }

                boolean weak = value.startsWith(WEAK_ENTITY_TAG_PREFIX, start);
                int opaqueStart = weak ? start + WEAK_ENTITY_TAG_PREFIX.length() : start;
                if ((!strong || !weak) && end - opaqueStart == opaque.length() && value.startsWith(opaque, opaqueStart)) {
                    matched = true;
                }

                int separator = HttpFieldSyntax.skipOptionalWhitespace(value, end, value.length());
                if (separator == value.length()) {
                    break;
                }
                if (value.charAt(separator) != ',') {
                    return false;
                }
                start = HttpFieldSyntax.skipOptionalWhitespace(value, separator + 1, value.length());
            }
        }
        return matched;
    }

    private static boolean isEntityTagList(String value) {
        int start = 0;
        while (start < value.length()) {
            int end = entityTagEnd(value, start);
            if (end < 0) {
                return false;
            }
            end = HttpFieldSyntax.skipOptionalWhitespace(value, end, value.length());
            if (end == value.length()) {
                return true;
            }
            if (value.charAt(end) != ',') {
                return false;
            }
            start = HttpFieldSyntax.skipOptionalWhitespace(value, end + 1, value.length());
        }
        return false;
    }

    private static int entityTagEnd(String value, int start) {
        if (value.startsWith(WEAK_ENTITY_TAG_PREFIX, start)) {
            start += WEAK_ENTITY_TAG_PREFIX.length();
        }
        return opaqueTagEnd(value, start);
    }

    private static int opaqueTagEnd(String value, int start) {
        if (start >= value.length() || value.charAt(start) != '"') {
            return -1;
        }

        // Backslash is an opaque octet. A quote closes the tag even after a backslash.
        for (int i = start + 1; i < value.length(); i++) {
            char ch = value.charAt(i);
            if (ch == '"') {
                return i + 1;
            }
            if (ch < '!' || ch == 0x7f || ch > 0xff) {
                return -1;
            }
        }
        return -1;
    }

    // Conditional fields

    /** Checks the outgoing If-Range syntax. A date's strength depends on the selected representation. */
    public static boolean isValidIfRange(String value) {
        String validator = StringUtils.strip(value, " \t");
        return isStrongEntityTag(validator) || HttpDate.parseImfFixdate(validator) != null;
    }

    /**
     * Checks an inbound validator and compares it with a validator published in the response.
     * A resource can omit a validator from its partial response after evaluating the condition.
     */
    public static boolean matchesIfRange(String value, HttpHeaders response) {
        String validator = StringUtils.strip(value, " \t");
        if (validator == null) {
            return false;
        }
        if (isStrongEntityTag(validator)) {
            List<String> tags = response.getValues(ETAG);
            boolean matchingTag = tags.size() == 1 && StringUtils.equals(validator, StringUtils.strip(tags.get(0), " \t"));
            return tags.isEmpty() || matchingTag;
        }

        List<String> dates = response.getValues(LAST_MODIFIED);
        if (dates.isEmpty()) {
            return HttpDate.parse(validator) != null;
        }
        return dates.size() == 1 && HttpDate.sameInstant(validator, dates.get(0));
    }
}
