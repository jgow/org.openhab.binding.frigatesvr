/*
 * Copyright (c) 2010-2026 Contributors to the openHAB project
 *
 * See the NOTICE file(s) distributed with this work for additional
 * information.
 *
 * This program and the accompanying materials are made available under the
 * terms of the Eclipse Public License 2.0 which is available at
 * http://www.eclipse.org/legal/epl-2.0
 *
 * SPDX-License-Identifier: EPL-2.0
 */
package org.openhab.binding.mqtt.frigatesvr.internal.helpers;

import java.net.HttpCookie;
import java.net.URI;
import java.util.Base64;
import java.util.Date;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.eclipse.jdt.annotation.NonNull;
import org.eclipse.jdt.annotation.NonNullByDefault;
import org.eclipse.jdt.annotation.Nullable;
import org.eclipse.jetty.client.ContentResponse;
import org.eclipse.jetty.client.HttpClient;
import org.eclipse.jetty.client.Request;
import org.eclipse.jetty.client.Response;
import org.eclipse.jetty.client.StringRequestContent;
import org.eclipse.jetty.http.HttpHeader;
import org.eclipse.jetty.http.HttpMethod;
import org.eclipse.jetty.http.HttpStatus;
import org.eclipse.jetty.http.MimeTypes;
import org.eclipse.jetty.util.ssl.SslContextFactory;
import org.openhab.core.library.types.RawType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * The {@link frigateSVRHTTPHelper} is a helper class providing access to HTTP services
 *
 * @author J Gow - Initial contribution
 */
@NonNullByDefault
public class frigateSVRHTTPHelper {

    private @Nullable HttpClient client = null;
    private String baseurl = "";
    private final Logger logger = LoggerFactory.getLogger(frigateSVRHTTPHelper.class);
    private int timeout = 100;
    private String authtok = "";
    private String username = "";
    private String password = "";
    private boolean authNeeded = false;
    private boolean authTokValid = false; // token is valid
    private Date tokExp = new Date();

    public frigateSVRHTTPHelper() {
    }

    /////////////////////////////////////////////////////////////////////////////
    // configure
    //
    // Configure at initialization

    public void configure(String address, int timeout, boolean requireAuth, String username, String password,
            boolean selfsigned) {

        this.setBaseURL(address);

        // Modifications to support SSL involve no longer using the
        // common client.

        this.authNeeded = requireAuth;
        if (this.authNeeded) {
            this.username = username;
            this.password = password;
        } else {
            this.username = "";
            this.password = "";
        }
        this.tokExp = new Date();
        this.authTokValid = false;
        this.authtok = "";

        logger.debug("configuring: username {} addr {}", username, address);
        logger.debug("auth needed: {}", (this.authNeeded) ? "yes" : "no");

        SslContextFactory.Client sslContextFactory = new SslContextFactory.Client();

        if (selfsigned) {
            // disable host verification; encryption only.
            sslContextFactory.setTrustAll(true);
            sslContextFactory.setEndpointIdentificationAlgorithm(null);
        }

        HttpClient client = new HttpClient();
        client.setSslContextFactory(sslContextFactory);
        this.client = client;

        try {
            this.client.start();
        } catch (Exception e) {
            logger.error("Failed to start HTTP client: {}", e.getMessage());
        }
        // no longer use single client
        // this.client = httpClient;
        if (timeout > 0) {
            this.timeout = timeout;
        }
    }

    /////////////////////////////////////////////////////////////////////////////
    // getBaseURL
    //
    // Return the base URL

    public String getBaseURL() {
        return baseurl;
    }

    /////////////////////////////////////////////////////////////////////////////
    // setBaseURL
    //
    // Set the base URL at the start

    public void setBaseURL(String address) {
        StringBuilder sb = new StringBuilder();
        sb.append(address);
        if (!address.endsWith("/")) {
            sb.append("/");
        }
        this.baseurl = sb.toString();
    }

    /////////////////////////////////////////////////////////////////////////////
    // getHostAndPort
    //
    // Return the host name and port together: Frigate usually operates on
    // port 5000 but this can be changed. These are concatenated without the
    // usual colon as the intention is to use this string to build unique
    // identifiers for each Frigate server instance. To this end, we also
    // replace periods in the URL with dashes.

    public String getHostAndPort() {
        try {
            URI uri = new URI(baseurl);
            String s = uri.getHost() + uri.getPort();
            return s.replace(".", "-");
        } catch (Exception e) {
            return new String("");
        }
    }

    /////////////////////////////////////////////////////////////////////////////
    // getHost
    //
    // Return the Frigate server host

    public String getHost() {
        try {
            URI uri = new URI(baseurl);
            return uri.getHost();
        } catch (Exception e) {
            return new String("");
        }
    }

    /////////////////////////////////////////////////////////////////////////////
    // buildURL
    //
    // Helper to generate URLs from the Frigate server base

    private String buildURL(String request) {
        StringBuilder sb = new StringBuilder();
        return sb.append(baseurl).append(request).toString();
    }

    /////////////////////////////////////////////////////////////////////////////
    // getAuth
    //
    // Obtain an authorization token from the server

    private boolean getAuth() {
        boolean rc = false;
        this.authTokValid = false;
        try {
            Request request = ((@NonNull HttpClient) this.client).POST(buildURL("api/login"));
            request.timeout(timeout, TimeUnit.MILLISECONDS);
            request.headers(h -> h.put(HttpHeader.CONTENT_TYPE, MimeTypes.Type.APPLICATION_JSON.asString()));
            request.headers(h -> h.put(HttpHeader.AUTHORIZATION, "Basic"));
            request.body(new StringRequestContent(MimeTypes.Type.APPLICATION_JSON.asString(),
                    String.format("{\"user\":\"%s\",\"password\":\"%s\"}", this.username, this.password)));
            logger.debug("Content:{}",
                    String.format("{\"user\":\"%s\",\"password\":\"%s\"}", this.username, this.password));
            try {
                ContentResponse response = request.send();
                if (response.getStatus() == HttpStatus.OK_200) {

                    // we need the set-cookie header
                    try {
                        List<HttpCookie> cookies = HttpCookie.parse(response.getHeaders().get("set-cookie"));
                        if (!cookies.isEmpty()) {
                            HttpCookie first = cookies.getFirst();
                            if (first.getName().equals("frigate_token")) {
                                this.authtok = first.getValue();
                                logger.debug("obtained auth token: {}", this.authtok);

                                try {
                                    this.tokExp = decodeTokenExpiry(this.authtok);
                                    logger.debug("auth token is valid (exp {})", this.tokExp.toString());
                                    this.authTokValid = true;
                                    rc = true;
                                } catch (RuntimeException k) {
                                    // we don't have a valid token anyway; return false
                                    logger.error("auth: token can not be decoded");
                                }
                            }
                        }
                    } catch (Exception e) {
                        logger.error("Auth failed - header parse {}", e.getMessage());
                    }
                } else {
                    logger.error("Auth failed; return status {}", response.getStatus());
                }
            } catch (TimeoutException e) {
                logger.error("auth: timeoutException: Call to Frigate Server timed out after {} msec", timeout);
            } catch (ExecutionException e) {
                logger.error("auth: ExecutionException: {}", e.getMessage());
            } catch (InterruptedException e) {
                logger.error("auth: InterruptedException: {}", e.getMessage());
                Thread.currentThread().interrupt();
            }
        } catch (Exception e) {
            logger.error("auth: HTTP helper POST called in unconfigured state (message {})", e.getMessage());
        }
        return rc;
    }

    /////////////////////////////////////////////////////////////////////////////
    // decodeTokenExpiry
    //
    // Decode the expiry ("exp") claim of a JWT token. The token is only used
    // as a bearer token, so no signature verification is performed. This
    // replaces the former com.auth0 JWT.decode() call, whose library required
    // embedding a private copy of Jackson 2 (not available in openHAB 5.3).
    //
    // Throws IllegalArgumentException / Jackson runtime exceptions for
    // malformed tokens, mirroring the old JWTDecodeException handling.

    private Date decodeTokenExpiry(String token) {
        String[] segments = token.split("\\.");
        if (segments.length < 2) {
            throw new IllegalArgumentException("token does not have a payload segment");
        }
        byte[] payload = Base64.getUrlDecoder().decode(segments[1]);
        JsonNode claims = JsonMapper.builder().build().readTree(payload);
        JsonNode exp = claims.get("exp");
        if ((exp == null) || (exp.isNumber() == false)) {
            throw new IllegalArgumentException("token has no valid expiry claim");
        }
        return new Date(exp.asLong() * 1000L);
    }

    /////////////////////////////////////////////////////////////////////////////
    // CheckAuthState
    //
    // Check and verify our auth token. If invalid, or about to expire, trigger
    // the request for a new one. If we can't get one, then return false. If
    // we return true, the auth token in the class is valid.
    // Note: if the password is blank, we assume auth is not needed and
    // proceed anyway

    private boolean CheckAuthState() {

        boolean rc = false;

        // If we don't need auth, we return true. Otherwise, we check
        // for a valid token that has, or is about to, expire and try
        // and renew it.

        if (this.authNeeded) {
            logger.debug("Auth required");
            if (!this.authTokValid || this.tokExp.before(new Date())) {
                rc = this.getAuth();
            } else {
                logger.debug("authtok valid and not expired");
                rc = true; // valid and not expired
            }

        } else {
            logger.debug("auth not required");
            rc = true;
        }
        return rc;
    }

    /////////////////////////////////////////////////////////////////////////////
    // CreateFrigateRequest
    //
    // Used by the API forwarder to generate a specific request to the pre-
    // configured Frigate server client.

    public Request CreateFrigateRequest(String APICall) throws UnsupportedOperationException {
        if (this.client != null) {
            assert this.client != null;
            return ((@NonNull HttpClient) this.client).newRequest(buildURL(APICall));
        } else {
            throw new UnsupportedOperationException("Client not available");
        }
    }

    ////////////////////////////////////////////////////////////////////////////
    // SendFrigateRequest
    //
    // Send a request to Frigate, dealing with authorization where necessary

    public ContentResponse SendFrigateRequest(Request request)
            throws TimeoutException, ExecutionException, InterruptedException {

        // We deal with this slightly differently - if the API can't
        // be authorized, rather than present the caller with a boolean
        // and then have to

        if (this.authNeeded) {
            request.headers(h -> h.put(HttpHeader.AUTHORIZATION, "Bearer " + this.authtok));
        }
        request.timeout(timeout, TimeUnit.MILLISECONDS);
        if (CheckAuthState()) {
            ContentResponse response = request.send();
            for (int idx = 0; idx < 2; idx++) {
                if (response.getStatus() == HttpStatus.OK_200) {
                    break;
                } else {
                    if ((response.getStatus() == HttpStatus.UNAUTHORIZED_401)) {
                        if (this.authNeeded) {
                            // we try again if we can refresh the auth token. Invalidate it first
                            this.authTokValid = false;
                            if (!this.CheckAuthState()) {
                                logger.error("reauth failed");
                                // we still have a 401 in response to send back to a forwarder
                                break;
                            }
                            // if we get here, we have refreshed the auth token and will give it
                            // one more try.
                        } else {
                            logger.error("server returned 401 but credentials not supplied");
                            break;
                        }
                    } else {
                        logger.error("HTTP GET failed: {}, {}", response.getStatus(), response.getReason());
                        break;
                    }
                }
                response = request.send();
            }
            return response;
        } else {
            throw new ExecutionException("Unauthorized", new Error("Unauthorized"));
        }
    }

    public boolean isAuthNeeded() {
        return this.authNeeded;
    }

    ////////////////////////////////////////////////////////////////////////////
    // RenewAuth
    //
    // Invalidate the current token and force a re-login. Used by the API
    // forwarder's asynchronous path when the server returns a 401. This is a
    // blocking call and should be run on a worker thread, never on a Jetty
    // client callback thread.

    public boolean RenewAuth() {
        this.authTokValid = false;
        return CheckAuthState();
    }

    ////////////////////////////////////////////////////////////////////////////
    // SendFrigateRequestAsync
    //
    // Asynchronous counterpart of SendFrigateRequest. The request is sent and
    // the response is streamed to the supplied listener as it arrives, so
    // that arbitrarily large response bodies (recordings, exports, ...) can
    // pass through the proxy with constant memory. Note that we deliberately
    // use the *idle* timeout rather than the total timeout: the idle timer is
    // reset for every chunk received, so a long download is not killed while
    // the total timeout would abort it.

    public void SendFrigateRequestAsync(Request request, Response.Listener listener) throws ExecutionException {

        if (this.authNeeded) {
            request.headers(h -> h.put(HttpHeader.AUTHORIZATION, "Bearer " + this.authtok));
        }
        request.idleTimeout(timeout, TimeUnit.MILLISECONDS);

        // CheckAuthState may perform a blocking re-login; the caller runs on a
        // worker thread (the servlet async executor) so this is acceptable.

        if (!CheckAuthState()) {
            throw new ExecutionException("Unauthorized", new Error("Unauthorized"));
        }
        request.send(listener);
    }

    ////////////////////////////////////////////////////////////////////////////
    // runGet
    //
    // Synchronous GET call to the Frigate API. To date we only use a couple
    // of different GET calls from within the binding

    public ResultStruct runGet(String call) {
        ResultStruct r = new ResultStruct();
        try {
            Request request = ((@NonNull HttpClient) this.client).newRequest(buildURL(call));
            request.method(HttpMethod.GET);
            ContentResponse response = SendFrigateRequest(request);
            if (response.getStatus() == HttpStatus.OK_200) {
                RawType jsonrq = new RawType(response.getContent(), response.getHeaders().get(HttpHeader.CONTENT_TYPE));
                r.rc = true;
                r.raw = jsonrq.getBytes();
                r.message = "ok";
                r.type = response.getHeaders().get(HttpHeader.CONTENT_TYPE);
            } else {
                r.message = String.format("HTTP GET failed: %d, %s", response.getStatus(), response.getReason());
            }
        } catch (TimeoutException e) {
            r.message = String.format("TimeoutException: Call to Frigate Server timed out after %d msec", timeout);
        } catch (ExecutionException e) {
            r.message = String.format("ExecutionException: %s", e.getMessage());
        } catch (InterruptedException e) {
            r.message = String.format("InterruptedException: %s", e.getMessage());
            Thread.currentThread().interrupt();
        }
        if (!r.rc) {
            logger.error("{}", r.message);
        }
        return r;
    }

    ////////////////////////////////////////////////////////////////////////////
    // runPost
    //
    // Synchronous POST call to the Frigate API.import java.net.URL;

    public ResultStruct runPost(String call, @Nullable String payload, @Nullable String bodyType) {
        ResultStruct r = new ResultStruct();
        try {
            Request request = ((@NonNull HttpClient) this.client).POST(buildURL(call));
            request.method(HttpMethod.POST);
            request.headers(h -> h.put(HttpHeader.ACCEPT, "application/json"));
            request.timeout(timeout, TimeUnit.MILLISECONDS);
            if (payload != null) {
                String bt = (bodyType == null) ? "text/plain" : bodyType;
                request.body(new StringRequestContent(bt, payload));
            }
            ContentResponse response = SendFrigateRequest(request);
            if (response.getStatus() == HttpStatus.OK_200) {
                RawType jsonrq = new RawType(response.getContent(), response.getHeaders().get(HttpHeader.CONTENT_TYPE));
                r.rc = true;
                r.raw = jsonrq.getBytes();
                r.message = new String("ok");
                r.type = response.getHeaders().get(HttpHeader.CONTENT_TYPE);
            } else {
                r.message = String.format("HTTP POST failed: %d, %s", response.getStatus(), response.getReason());
            }
        } catch (TimeoutException e) {
            r.message = String.format("TimeoutException: Call to Frigate Server timed out after %d msec", timeout);
            logger.error("timeout in POST: message: {}", e.getMessage());
        } catch (ExecutionException e) {
            r.message = String.format("ExecutionException: %s", e.getMessage());
        } catch (InterruptedException e) {
            r.message = String.format("InterruptedException: %s", e.getMessage());
            Thread.currentThread().interrupt();
        }
        if (!r.rc) {
            logger.error("{}", r.message);
        }
        return r;
    }
}
