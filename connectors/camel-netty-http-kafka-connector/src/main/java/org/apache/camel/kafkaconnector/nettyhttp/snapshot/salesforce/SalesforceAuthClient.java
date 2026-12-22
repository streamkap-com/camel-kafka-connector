package org.apache.camel.kafkaconnector.nettyhttp.snapshot.salesforce;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Map;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


/**
 * OAuth2 client for Salesforce API authentication.
 * Handles token acquisition and refresh using username-password flow.
 */
public class SalesforceAuthClient {

    private static final Logger LOG = LoggerFactory.getLogger(SalesforceAuthClient.class);

    private final String instanceUrl;
    private final String clientId;
    private final String clientSecret;
    private final String username;
    private final String password;
    private final HttpClient httpClient;
    private final ObjectMapper objectMapper;

    private String accessToken;
    private String tokenInstanceUrl;
    private long tokenExpiresAt;

    public SalesforceAuthClient(String instanceUrl, String clientId, String clientSecret,
                                 String username, String password) {
        this.instanceUrl = instanceUrl;
        this.clientId = clientId;
        this.clientSecret = clientSecret;
        this.username = username;
        this.password = password;
        this.httpClient = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(30))
                .followRedirects(HttpClient.Redirect.NORMAL)
                .build();
        this.objectMapper = new ObjectMapper();
    }

    @SuppressWarnings("unchecked")
    public synchronized String getAccessToken() throws Exception {
        if (accessToken != null && System.currentTimeMillis() < tokenExpiresAt) {
            return accessToken;
        }

        String baseUrl = normalizeUrl(instanceUrl);
        String loginUrl = baseUrl + "/services/oauth2/token";

        // Try client_credentials flow first (recommended, no password needed)
        LOG.info("Attempting Salesforce OAuth2 client_credentials flow: {}", loginUrl);
        HttpResponse<String> response = doAuthRequest(loginUrl,
                "grant_type=client_credentials"
                + "&client_id=" + encode(clientId)
                + "&client_secret=" + encode(clientSecret));

        // Fall back to password flow if client_credentials fails
        if (response.statusCode() != 200 && username != null && !username.isEmpty()
                && password != null && !password.isEmpty()) {
            LOG.info("Client credentials flow failed ({}), falling back to password flow", response.statusCode());
            response = doAuthRequest(loginUrl,
                    "grant_type=password"
                    + "&client_id=" + encode(clientId)
                    + "&client_secret=" + encode(clientSecret)
                    + "&username=" + encode(username)
                    + "&password=" + encode(password));
        }

        if (response.statusCode() != 200) {
            // Salesforce's reason fields only: the message reaches shared logs and the task's status trace
            throw new RuntimeException("Salesforce OAuth2 failed: " + response.statusCode() + " " + oauthError(response.body()));
        }

        Map<String, Object> tokenResponse = objectMapper.readValue(response.body(), Map.class);
        accessToken = (String) tokenResponse.get("access_token");
        tokenInstanceUrl = (String) tokenResponse.get("instance_url");
        // Salesforce tokens don't have explicit expiry — refresh every 90 minutes
        tokenExpiresAt = System.currentTimeMillis() + (90 * 60 * 1000);

        LOG.info("Salesforce OAuth2 token acquired for instance: {}", tokenInstanceUrl);
        return accessToken;
    }

    public String getTokenInstanceUrl() throws Exception {
        getAccessToken(); // Ensure token is valid
        return tokenInstanceUrl != null ? tokenInstanceUrl : instanceUrl;
    }

    public void invalidateToken() {
        accessToken = null;
        tokenExpiresAt = 0;
    }

    @SuppressWarnings("unchecked")
    private String oauthError(String body) {
        try {
            Map<String, Object> error = objectMapper.readValue(body, Map.class);
            String reason = error.get("error") + ": " + error.get("error_description");
            return reason.length() > 200 ? reason.substring(0, 200) + "..." : reason;
        } catch (Exception e) {
            return "(unreadable error body, " + (body == null ? 0 : body.length()) + " chars)";
        }
    }

    private HttpResponse<String> doAuthRequest(String loginUrl, String body) throws Exception {
        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create(loginUrl))
                .header("Content-Type", "application/x-www-form-urlencoded")
                .timeout(Duration.ofSeconds(60))
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();
        return httpClient.send(request, HttpResponse.BodyHandlers.ofString());
    }

    private String normalizeUrl(String url) {
        String normalized = url.replaceAll("/+$", "");
        if (normalized.contains(".lightning.force.com")) {
            normalized = normalized.replace(".lightning.force.com", ".my.salesforce.com");
        }
        return normalized;
    }

    private String encode(String value) {
        return java.net.URLEncoder.encode(value, java.nio.charset.StandardCharsets.UTF_8);
    }
}
