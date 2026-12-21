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
package org.openhab.binding.mqtt.frigatesvr.internal.servlet.streams;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Enumeration;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;

import jakarta.servlet.AsyncContext;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;

import org.eclipse.jdt.annotation.NonNullByDefault;
import org.eclipse.jdt.annotation.Nullable;
import org.eclipse.jetty.client.Request;
import org.eclipse.jetty.client.Response;
import org.eclipse.jetty.client.Result;
import org.eclipse.jetty.client.StringRequestContent;
import org.eclipse.jetty.http.HttpField;
import org.eclipse.jetty.http.HttpMethod;
import org.eclipse.jetty.http.HttpStatus;
import org.openhab.binding.mqtt.frigatesvr.internal.helpers.frigateSVRHTTPHelper;
import org.openhab.binding.mqtt.frigatesvr.internal.servlet.HTTPHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The {@link FrigateAPIForwarded} encapsulates a simple forwarder to the
 * Frigate API from the local IP address of the openHAB instance.
 * <p>
 * Requests are forwarded asynchronously: the upstream response is streamed
 * to the client chunk by chunk as it arrives, so arbitrarily large files
 * (recordings, event exports, ...) can be downloaded through the proxy with
 * constant memory, rather than being buffered in full.
 *
 * @author Dr J Gow - initial contribution
 */
@NonNullByDefault
public class FrigateAPIForwarder extends HTTPHandler {

    private final Logger logger = LoggerFactory.getLogger(FrigateAPIForwarder.class);
    private String prefix = "";
    private frigateSVRHTTPHelper helper;

    // Small executor used only to re-dispatch a request after an auth-token
    // refresh (the 401 retry path). The refresh is a blocking call, so it
    // must not run on the Jetty client callback thread; retries are rare, so
    // a lazily-growing cached pool is more than enough.

    private final ExecutorService retryExecutor = Executors.newCachedThreadPool(r -> {
        Thread t = new Thread(r, "frigatesvr-forwarder-retry");
        t.setDaemon(true);
        return t;
    });

    public FrigateAPIForwarder(String prefix, frigateSVRHTTPHelper helper) {
        super();
        this.prefix = prefix;
        this.helper = helper;
    }

    /////////////////////////////////////////////////////////////////////////
    // canPost
    //
    // We can post from anything in our prefix

    @Override
    public boolean canPost(String pathInfo) {
        logger.debug("canPost: pathInfo: {} prefix: {}", pathInfo, this.prefix);
        return pathInfo.startsWith(this.prefix);
    }

    /////////////////////////////////////////////////////////////////////////
    // canAccept
    //
    // We accept anything that starts with our prefix.

    @Override
    public boolean canAccept(String pathInfo) {
        logger.debug("canAccept: pathInfo: {} prefix: {}", pathInfo, this.prefix);
        return pathInfo.startsWith(this.prefix);
    }

    /////////////////////////////////////////////////////////////////////////
    // canDelete
    //
    // We accept anything that starts with our prefix.

    @Override
    public boolean canDelete(String pathInfo) {
        logger.debug("canDelete: pathInfo: {} prefix: {}", pathInfo, this.prefix);
        return pathInfo.startsWith(this.prefix);
    }

    /////////////////////////////////////////////////////////////////////////
    // isAsync
    //
    // The forwarder is fully asynchronous: the servlet dispatches the
    // request to us on its async executor and we stream the upstream
    // response to the client, completing the AsyncContext when done.

    @Override
    public boolean isAsync() {
        return true;
    }

    /////////////////////////////////////////////////////////////////////////
    // PosterAsync
    //
    // Callback in response to a valid POST request sent to this endpoint

    @Override
    public void PosterAsync(AsyncContext ac, HttpServletRequest req, HttpServletResponse resp, String pathInfo) {
        Forward(ac, req, resp, pathInfo, HttpMethod.POST, 502, "Bad gateway");
    }

    /////////////////////////////////////////////////////////////////////////
    // GetterAsync
    //
    // Forward GET requests to server

    @Override
    public void GetterAsync(AsyncContext ac, HttpServletRequest req, HttpServletResponse resp, String pathInfo) {
        Forward(ac, req, resp, pathInfo, HttpMethod.GET, 500, "Operation not supported");
    }

    /////////////////////////////////////////////////////////////////////////
    // DeleterAsync
    //
    // Forward DELETE requests to server

    @Override
    public void DeleterAsync(AsyncContext ac, HttpServletRequest req, HttpServletResponse resp, String pathInfo) {
        Forward(ac, req, resp, pathInfo, HttpMethod.DELETE, 500, "Operation not supported");
    }

    /////////////////////////////////////////////////////////////////////////
    // Forward
    //
    // Common entry point for GET/POST/DELETE. Builds the upstream request
    // and sends it; the response is streamed back by the ForwardListener.
    // Anything that fails before the response starts is reported to the
    // client with the same error the synchronous implementation used to
    // send (502 for POST, 500 for GET and DELETE).

    private void Forward(AsyncContext ac, HttpServletRequest req, HttpServletResponse resp, String pathInfo,
            HttpMethod method, int errStatus, String errMsg) {

        logger.debug("processing API forwarder request - {}", method);

        try {
            AsyncSendAttempt(ac, req, resp, pathInfo, method, errStatus, errMsg, 0);
        } catch (Exception e) {
            AsyncFail(ac, resp, errStatus, errMsg, e);
        }
    }

    /////////////////////////////////////////////////////////////////////////
    // AsyncSendAttempt
    //
    // Build one upstream request and send it asynchronously. A fresh Request
    // is built for every attempt because a Jetty Request cannot be re-sent;
    // attempt 1 is the 401 auth-refresh retry.

    private void AsyncSendAttempt(AsyncContext ac, HttpServletRequest req, HttpServletResponse resp, String pathInfo,
            HttpMethod method, int errStatus, String errMsg, int attempt) throws Exception {

        Request request = this.helper.CreateFrigateRequest(GetAPIPathString(pathInfo, req));
        request.method(method);

        // copy the request headers over

        @Nullable
        Enumeration<String> allHeaders = req.getHeaderNames();
        if (allHeaders != null) {
            while (allHeaders.hasMoreElements() == true) {
                String header = allHeaders.nextElement();
                @Nullable
                Enumeration<String> values = req.getHeaders(header);
                while (values.hasMoreElements()) {
                    String value = values.nextElement();
                    request.headers(h -> h.put(header, value));
                }
            }
        }

        // POST carries a body and DELETE can have a data block; buffer them
        // as before (same behaviour as the synchronous implementation).

        if (method != HttpMethod.GET) {
            ByteArrayOutputStream bs = new ByteArrayOutputStream();
            req.getInputStream().transferTo(bs);
            request.body(new StringRequestContent(bs.toString()));
        }

        this.helper.SendFrigateRequestAsync(request,
                new ForwardListener(ac, req, resp, pathInfo, method, errStatus, errMsg, attempt));
    }

    /////////////////////////////////////////////////////////////////////////
    // AsyncFail
    //
    // Report a failure to the client (only if nothing has been streamed yet)
    // and complete the async context.

    private void AsyncFail(AsyncContext ac, HttpServletResponse resp, int errStatus, String errMsg,
            @Nullable Exception e) {
        logger.warn("forwarder failed: {}", (e != null) ? e.getMessage() : "unknown");
        try {
            if (!resp.isCommitted()) {
                resp.setStatus(errStatus);
                resp.sendError(errStatus, errMsg);
            }
        } catch (IOException | IllegalStateException ex) {
            logger.debug("could not send error to client: {}", ex.getMessage());
        } finally {
            AsyncCompleteQuietly(ac);
        }
    }

    /////////////////////////////////////////////////////////////////////////
    // AsyncCompleteQuietly
    //
    // Async completion - no need to log
    //
    
    private void AsyncCompleteQuietly(AsyncContext ac) {
        try {
            ac.complete();
        } catch (IllegalStateException e) {
            // ignore, already completed
        }
    }

    /////////////////////////////////////////////////////////////////////////
    // GetAPIPathString
    //
    // Attach query string to URL if not present in request

    private String GetAPIPathString(String pathInfo, HttpServletRequest req) {
        String urlString = pathInfo.substring(this.prefix.length());
        if (req.getQueryString() != null) {
            urlString += "?" + req.getQueryString();
        }
        logger.debug("API call {}", urlString);
        return urlString;
    }

    /////////////////////////////////////////////////////////////////////////
    // ForwardListener
    //
    // Streams the upstream response to the client in chunks as they arrive,
    // so memory use is constant regardless of the size of the file being
    // downloaded. Also implements the 401 auth-refresh retry that the
    // synchronous send path used to perform inside the HTTP helper.

    private class ForwardListener implements Response.Listener {

        private final AsyncContext ac;
        private final HttpServletRequest req;
        private final HttpServletResponse resp;
        private final String pathInfo;
        private final HttpMethod method;
        private final int errStatus;
        private final String errMsg;
        private final int attempt;

        // set once the response line and headers have been copied to the client
        private boolean started = false;

        // set when we decide to discard this exchange and retry with a
        // refreshed token; the 401 body must not be forwarded to the client
        private boolean retrying = false;

        ForwardListener(AsyncContext ac, HttpServletRequest req, HttpServletResponse resp, String pathInfo,
                HttpMethod method, int errStatus, String errMsg, int attempt) {
            this.ac = ac;
            this.req = req;
            this.resp = resp;
            this.pathInfo = pathInfo;
            this.method = method;
            this.errStatus = errStatus;
            this.errMsg = errMsg;
            this.attempt = attempt;
        }

        // The Jetty client API carries no null annotations, so its listener
        // parameters are unconstrained. Overriding them from this
        // @NonNullByDefault class requires explicit @Nullable parameters
        // (the same idiom the servlet itself uses for the unconstrained
        // jakarta.servlet API parameters), otherwise ECJ's null-annotation
        // conflict check (escalated to an error by the openHAB build's
        // -err:+nullAnnotConflict option) rejects the override.

        @Override
        public void onBegin(@Nullable Response response) {

            if (response == null) {
                return; // defensive: unconstrained API contract
            }

            // If the server rejects our token and we have not retried yet,
            // drop this exchange; onComplete will refresh the token and send
            // a fresh request. Mirror the sync behaviour of only retrying
            // when authentication is actually in use.

            if ((response.getStatus() == HttpStatus.UNAUTHORIZED_401) && FrigateAPIForwarder.this.helper
                    .isAuthNeeded() && (attempt < 1)) {
                retrying = true;
                logger.debug("received 401; will refresh auth token and retry");
                return;
            }

            // do we need to keep the returned headers? Probably

            started = true;
            resp.setStatus(response.getStatus());
            for (HttpField field : response.getHeaders()) {
                resp.setHeader(field.getName(), field.getValue());
            }
            logger.debug("response: {} {}", response.getStatus(), response.getReason());
        }

        @Override
        public void onContent(@Nullable Response response, @Nullable ByteBuffer content) {
            if (content == null) {
                return; // defensive: unconstrained API contract
            }
            if (retrying) {
                return; // discarding the 401; don't forward its body
            }
            try {
                byte[] data = new byte[content.remaining()];
                content.get(data);
                resp.getOutputStream().write(data);
            } catch (IOException e) {
                // client went away mid-download; the exchange will complete
                // (or fail) shortly and onComplete will tidy up.
                logger.debug("client connection lost during streaming: {}", e.getMessage());
            }
        }

        @Override
        public void onComplete(@Nullable Result result) {

            if (result == null) {
                // defensive: unconstrained API contract; still release the async context so
                // the request can never hang
                AsyncCompleteQuietly(ac);
                return;
            }

            if (retrying) {
                RetryWithFreshToken(result);
                return;
            }

            // terminal: flush whatever we streamed and release the async
            // context so the request can never hang.

            try {
                resp.getOutputStream().flush();
            } catch (IOException | IllegalStateException e) {
                logger.debug("flush failed: {}", e.getMessage());
            }

            if (!started && !result.isSucceeded()) {
                // failed before any response headers arrived; report the same
                // error the synchronous implementation used to send.
                @Nullable
                Throwable failure = result.getFailure();
                AsyncFail(ac, resp, errStatus, errMsg, (failure instanceof Exception e) ? e : null);
            } else {
                AsyncCompleteQuietly(ac);
            }
        }

        /////////////////////////////////////////////////////////////////////////
        // RetryWithFreshToken
        //
        // Runs on the Jetty client callback thread, so hand the (blocking)
        // re-login and re-send to our own executor. One retry only, matching
        // the synchronous send path.

        private void RetryWithFreshToken(Result result) {
            try {
                FrigateAPIForwarder.this.retryExecutor.submit(() -> {
                    if (FrigateAPIForwarder.this.helper.RenewAuth()) {
                        try {
                            AsyncSendAttempt(ac, req, resp, pathInfo, method, errStatus, errMsg, attempt + 1);
                        } catch (Exception e) {
                            AsyncFail(ac, resp, errStatus, errMsg, e);
                        }
                    } else {
                        // reauth failed: mirror the sync behaviour of returning
                        // the 401 response to the client after all.
                        logger.error("reauth failed");
                        @Nullable
                        Response response = result.getResponse();
                        if (response != null) {
                            try {
                                resp.setStatus(response.getStatus());
                                for (HttpField field : response.getHeaders()) {
                                    resp.setHeader(field.getName(), field.getValue());
                                }
                                resp.getOutputStream().flush();
                            } catch (IOException | IllegalStateException e) {
                                logger.debug("could not send 401 to client: {}", e.getMessage());
                            }
                        }
                        AsyncCompleteQuietly(ac);
                    }
                });
            } catch (RejectedExecutionException e) {
                AsyncFail(ac, resp, errStatus, errMsg, null);
            }
        }
    }
}
