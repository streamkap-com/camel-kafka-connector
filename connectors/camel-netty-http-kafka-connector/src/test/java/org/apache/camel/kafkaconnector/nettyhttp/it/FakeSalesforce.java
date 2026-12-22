package org.apache.camel.kafkaconnector.nettyhttp.it;

import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.Executors;
import java.util.function.Predicate;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

/**
 * Stand-in Salesforce for the connector ITs: the OAuth token, the SOQL the snapshot sends and CometD for CDC channels.
 * Like Salesforce, events waiting on a channel subscribed earlier ride in the next subscribe reply, ahead of its
 * acknowledgement, and a replay id older than the retention floor is refused.
 */
final class FakeSalesforce implements AutoCloseable {

    private static final Pattern SOQL = Pattern.compile("^SELECT (FIELDS\\(ALL\\)|Id|COUNT\\(\\)) FROM (\\w+)"
            + "(?: WHERE (.+?))?(?: ORDER BY Id (ASC|DESC))?(?: LIMIT (\\d+))?$");
    private static final Pattern COMPARE = Pattern.compile("^Id (>=|<=|>|<|=) '([^']*)'$");
    private static final Pattern IN = Pattern.compile("^Id IN \\((.*)\\)$");
    private static final String ALNUM = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";

    private final ObjectMapper mapper = new ObjectMapper();
    private final HttpServer server;
    final String url;

    private final Map<String, TreeMap<String, Map<String, Object>>> objects = new HashMap<>();
    private final List<Event> events = new ArrayList<>();
    private final Map<String, Map<String, Long>> clients = new HashMap<>();
    private final Set<String> validChannels = new HashSet<>();
    private final Map<String, Integer> subscribeCounts = new HashMap<>();
    private long replay = 1000;
    private long floor;
    private long seq;
    private int clientSeq;
    private volatile int queryDelayMs;

    private record Event(long replayId, String channel, Map<String, Object> message) { }

    FakeSalesforce(String... channels) throws IOException {
        validChannels.addAll(List.of(channels));
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.setExecutor(Executors.newCachedThreadPool());
        url = "http://127.0.0.1:" + server.getAddress().getPort();
        server.createContext("/services/oauth2/token", e -> reply(e, 200, Map.of("access_token", "t", "instance_url", url)));
        server.createContext("/services/data/", this::query);
        server.createContext("/cometd/", this::cometd);
        server.start();
    }

    static String channelOf(String object) {
        return "/data/" + object + "ChangeEvent";
    }

    synchronized List<String> seed(String object, int count) {
        TreeMap<String, Map<String, Object>> records = objects.computeIfAbsent(object, o -> new TreeMap<>());
        List<String> ids = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            String id = newId(object);
            Map<String, Object> record = new LinkedHashMap<>();
            record.put("Id", id);
            record.put("Name", object + " " + records.size());
            record.put("Description", "v0");
            records.put(id, record);
            ids.add(id);
        }
        return ids;
    }

    /** One transaction making the same change to every record: one event about all of them if together. */
    synchronized void update(String object, List<String> ids, String description, boolean together) {
        List<String> live = ids.stream().filter(objects.get(object)::containsKey).toList();
        live.forEach(id -> objects.get(object).get(id).put("Description", description));
        if (together) {
            emit(object, "UPDATE", live, Map.of("Description", description));
        } else {
            live.forEach(id -> emit(object, "UPDATE", List.of(id), Map.of("Description", description)));
        }
    }

    synchronized void delete(String object, List<String> ids) {
        for (String id : ids) {
            if (objects.get(object).remove(id) != null) {
                emit(object, "DELETE", List.of(id), Map.of());
            }
        }
    }

    /** Every replay id issued so far falls out of retention. */
    synchronized void expire() {
        floor = replay;
    }

    void queryDelayMs(int millis) {
        queryDelayMs = millis;
    }

    /** The newest change event of the channel, or 0. */
    synchronized long lastReplayId(String channel) {
        return events.stream().filter(e -> e.channel.equals(channel)).mapToLong(Event::replayId).max().orElse(0);
    }

    /** How many times the channel has been subscribed successfully. */
    synchronized int subscribes(String channel) {
        return subscribeCounts.getOrDefault(channel, 0);
    }

    synchronized Map<String, Map<String, Object>> records(String object) {
        Map<String, Map<String, Object>> copy = new TreeMap<>();
        objects.getOrDefault(object, new TreeMap<>()).forEach((id, record) -> copy.put(id, new LinkedHashMap<>(record)));
        return copy;
    }

    @Override
    public void close() {
        server.stop(0);
    }

    private String newId(String object) {
        long n = ++seq;
        StringBuilder digits = new StringBuilder();
        while (n > 0) {
            digits.insert(0, ALNUM.charAt((int) (n % 62)));
            n /= 62;
        }
        String prefix = object.equals("Account") ? "001" : object.equals("Contact") ? "003" : "a0X";
        return prefix + "Wj" + "0".repeat(10 - digits.length()) + digits + "AAA";
    }

    private void emit(String object, String changeType, List<String> ids, Map<String, Object> fields) {
        Map<String, Object> header = new LinkedHashMap<>();
        header.put("entityName", object);
        header.put("recordIds", ids);
        header.put("changeType", changeType);
        header.put("changedFields", new ArrayList<>(fields.keySet()));
        Map<String, Object> payload = new LinkedHashMap<>(fields);
        payload.put("ChangeEventHeader", header);
        long replayId = ++replay;
        Map<String, Object> message = Map.of("channel", channelOf(object),
                "data", Map.of("schema", "fake", "payload", payload, "event", Map.of("replayId", replayId)));
        events.add(new Event(replayId, channelOf(object), message));
        notifyAll();
    }

    // --- SOQL ---

    private void query(HttpExchange exchange) throws IOException {
        String soql = URLDecoder.decode(exchange.getRequestURI().getRawQuery().substring(2), StandardCharsets.UTF_8);
        if (queryDelayMs > 0) {
            try {
                Thread.sleep(queryDelayMs);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        Object result;
        synchronized (this) {
            result = runSoql(soql);
        }
        if (result instanceof String error) {
            reply(exchange, 400, List.of(Map.of("errorCode", "MALFORMED_QUERY", "message", error)));
        } else {
            reply(exchange, 200, result);
        }
    }

    private Object runSoql(String soql) {
        Matcher m = SOQL.matcher(soql.trim());
        if (!m.matches() || !objects.containsKey(m.group(2))) {
            return "unsupported: " + soql;
        }
        List<Map<String, Object>> rows = new ArrayList<>(objects.get(m.group(2)).values());
        if (m.group(3) != null) {
            Predicate<Map<String, Object>> where = predicate(m.group(3));
            rows.removeIf(where.negate());
        }
        if ("COUNT()".equals(m.group(1))) {
            return Map.of("totalSize", rows.size(), "done", true, "records", List.of());
        }
        if ("DESC".equals(m.group(4))) {
            java.util.Collections.reverse(rows);
        }
        int limit = m.group(5) != null ? Integer.parseInt(m.group(5)) : 2000;
        if ("FIELDS(ALL)".equals(m.group(1)) && limit > 200) {
            return "The SOQL FIELDS function must have a LIMIT of at most 200";
        }
        List<Map<String, Object>> out = new ArrayList<>();
        for (Map<String, Object> row : rows.subList(0, Math.min(limit, rows.size()))) {
            Map<String, Object> record = "Id".equals(m.group(1)) ? new LinkedHashMap<>(Map.of("Id", row.get("Id")))
                    : new LinkedHashMap<>(row);
            record.put("attributes", Map.of("type", m.group(2)));
            out.add(record);
        }
        return Map.of("totalSize", out.size(), "done", true, "records", out);
    }

    private static Predicate<Map<String, Object>> predicate(String condition) {
        String c = condition.trim();
        while (c.startsWith("(") && c.endsWith(")")) {
            c = c.substring(1, c.length() - 1).trim();
        }
        List<String> parts = splitAnd(c);
        if (parts.size() > 1) {
            return parts.stream().map(FakeSalesforce::predicate).reduce(r -> true, Predicate::and);
        }
        Matcher in = IN.matcher(c);
        if (in.matches()) {
            Set<String> ids = new HashSet<>();
            Matcher quoted = Pattern.compile("'([^']*)'").matcher(in.group(1));
            while (quoted.find()) {
                ids.add(quoted.group(1));
            }
            return r -> ids.contains(r.get("Id"));
        }
        Matcher cmp = COMPARE.matcher(c);
        if (!cmp.matches()) {
            throw new IllegalArgumentException("unsupported condition: " + c);
        }
        String value = cmp.group(2);
        return switch (cmp.group(1)) {
            case ">" -> r -> ((String) r.get("Id")).compareTo(value) > 0;
            case "<" -> r -> ((String) r.get("Id")).compareTo(value) < 0;
            case ">=" -> r -> ((String) r.get("Id")).compareTo(value) >= 0;
            case "<=" -> r -> ((String) r.get("Id")).compareTo(value) <= 0;
            default -> r -> value.equals(r.get("Id"));
        };
    }

    private static List<String> splitAnd(String where) {
        List<String> parts = new ArrayList<>();
        int depth = 0;
        boolean quoted = false;
        StringBuilder current = new StringBuilder();
        for (int i = 0; i < where.length(); i++) {
            char ch = where.charAt(i);
            if (ch == '\'') {
                quoted = !quoted;
            }
            if (!quoted && ch == '(') {
                depth++;
            } else if (!quoted && ch == ')') {
                depth--;
            } else if (!quoted && depth == 0 && where.startsWith(" AND ", i)) {
                parts.add(current.toString());
                current.setLength(0);
                i += 4;
                continue;
            }
            current.append(ch);
        }
        parts.add(current.toString());
        return parts;
    }

    // --- CometD ---

    @SuppressWarnings("unchecked")
    private void cometd(HttpExchange exchange) throws IOException {
        List<Map<String, Object>> requests;
        try (InputStream body = exchange.getRequestBody()) {
            requests = mapper.readValue(body, List.class);
        }
        List<Map<String, Object>> out = new ArrayList<>();
        for (Map<String, Object> request : requests) {
            String channel = (String) request.get("channel");
            String clientId = (String) request.get("clientId");
            switch (channel) {
                case "/meta/handshake" -> out.add(handshake());
                case "/meta/subscribe" -> out.addAll(subscribe(clientId, (String) request.get("subscription"),
                        ((Number) ((Map<String, Object>) ((Map<String, Object>) request.get("ext")).get("replay"))
                                .get(request.get("subscription"))).longValue()));
                default -> out.addAll(connect(clientId));
            }
        }
        reply(exchange, 200, out);
    }

    private synchronized Map<String, Object> handshake() {
        String clientId = "client" + ++clientSeq;
        clients.put(clientId, new HashMap<>());
        return Map.of("channel", "/meta/handshake", "clientId", clientId, "successful", true, "version", "1.0");
    }

    private synchronized List<Map<String, Object>> subscribe(String clientId, String channel, long replayFrom) {
        Map<String, Long> subscriptions = clients.computeIfAbsent(clientId, c -> new HashMap<>());
        if (!validChannels.contains(channel)) {
            return List.of(refused(channel, "400::The channel specified is not valid: " + channel));
        }
        boolean known = events.stream().anyMatch(e -> e.channel.equals(channel) && e.replayId == replayFrom);
        if (replayFrom >= 0 && (replayFrom <= floor || (!known && replayFrom != replay))) {
            return List.of(refused(channel, "400::The replayId {" + replayFrom + "} you provided was invalid.  "
                    + "Please provide a valid ID, -2 to replay all events, or -1 to replay only new events."));
        }
        List<Map<String, Object>> out = new ArrayList<>();
        for (Event e : events) {
            Long cursor = subscriptions.get(e.channel);
            if (cursor != null && e.replayId > cursor && e.replayId > floor) {
                subscriptions.put(e.channel, e.replayId);
                out.add(e.message);
            }
        }
        subscriptions.put(channel, replayFrom == -1 ? replay : replayFrom == -2 ? floor : replayFrom);
        subscribeCounts.merge(channel, 1, Integer::sum);
        out.add(Map.of("channel", "/meta/subscribe", "clientId", clientId, "subscription", channel, "successful", true));
        return out;
    }

    private synchronized List<Map<String, Object>> connect(String clientId) {
        Map<String, Long> subscriptions = clients.get(clientId);
        if (subscriptions == null) {
            return List.of(Map.of("channel", "/meta/connect", "successful", false, "error", "403::Unknown client"));
        }
        long deadline = System.currentTimeMillis() + 2000;
        List<Map<String, Object>> out = new ArrayList<>();
        while (out.isEmpty() && System.currentTimeMillis() < deadline) {
            for (Event e : events) {
                Long cursor = subscriptions.get(e.channel);
                if (cursor != null && e.replayId > cursor && e.replayId > floor) {
                    subscriptions.put(e.channel, e.replayId);
                    out.add(e.message);
                }
            }
            if (out.isEmpty()) {
                try {
                    wait(Math.max(1, deadline - System.currentTimeMillis()));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }
        out.add(Map.of("channel", "/meta/connect", "clientId", clientId, "successful", true));
        return out;
    }

    private static Map<String, Object> refused(String channel, String error) {
        return Map.of("channel", "/meta/subscribe", "subscription", channel, "successful", false, "error", error);
    }

    private void reply(HttpExchange exchange, int status, Object body) throws IOException {
        byte[] bytes = mapper.writeValueAsBytes(body);
        exchange.getResponseHeaders().add("Content-Type", "application/json");
        exchange.sendResponseHeaders(status, bytes.length);
        exchange.getResponseBody().write(bytes);
        exchange.close();
    }
}
