package org.apache.camel.kafkaconnector.nettyhttp.snapshot.salesforce;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

public class SalesforceChunkReaderTest {

    private final List<String> queries = new CopyOnWriteArrayList<>();
    private HttpServer server;
    private SalesforceChunkReader reader;

    @BeforeEach
    void setUp() throws Exception {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        String url = "http://127.0.0.1:" + server.getAddress().getPort();
        server.createContext("/", exchange -> {
            String query = exchange.getRequestURI().getQuery();
            String body = "{\"access_token\":\"t\",\"instance_url\":\"" + url + "\"}";
            if (query != null) {
                queries.add(query.substring("q=".length()).replace('+', ' '));
                body = query.contains("COUNT()") ? "{\"totalSize\":12000,\"records\":[]}"
                        : query.contains("SELECT+Id") ? "{\"records\":[{\"Id\":\"" + (query.contains("DESC") ? "12000" : "00001") + "\"}]}"
                        : "{\"records\":[]}";
            }
            byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, bytes.length);
            exchange.getResponseBody().write(bytes);
            exchange.close();
        });
        server.start();
        reader = new SalesforceChunkReader(new SalesforceAuthClient(url, "id", "secret", null, null));
    }

    @AfterEach
    void tearDown() {
        server.stop(0);
    }

    @Test
    void segmentBoundariesAreInOrder() throws Exception {
        List<String> boundaries = reader.getSegmentBoundaries("Account", 4, null);

        assertEquals(3, boundaries.size());
        assertEquals(boundaries.stream().sorted().toList(), boundaries);
    }

    @Test
    void segmentsShareNoRowAndChangedRecordsAreSelectedById() throws Exception {
        reader.readChunk("Account", null, "001B", 200, null);
        reader.readChunk("Account", "001B", null, 200, null);
        reader.readChunk("Account", null, null, 200, reader.recordsCondition(List.of("001A", "001C")));

        assertEquals(List.of(
                "SELECT FIELDS(ALL) FROM Account WHERE Id <= '001B' ORDER BY Id ASC LIMIT 200",
                "SELECT FIELDS(ALL) FROM Account WHERE Id > '001B' ORDER BY Id ASC LIMIT 200",
                "SELECT FIELDS(ALL) FROM Account WHERE (Id IN ('001A','001C')) ORDER BY Id ASC LIMIT 200"), queries);
    }
}
