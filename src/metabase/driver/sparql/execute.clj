(ns metabase.driver.sparql.execute
  "POST SPARQL queries to the endpoint, decode the JSON response, and classify
   failures so Metabase reports them as query or database errors."
  (:require [metabase.util.log :as log]
            [clj-http.client :as http]
            [clj-http.conn-mgr :as conn]
            [clojure.core.async :as async]
            [metabase.util.json :as json]
            [metabase.driver-api.core :as driver-api]
            [metabase.driver.settings :as driver.settings]
            [metabase.driver.sparql.auth :as auth]
            [metabase.driver.sparql.uri :as uri]
            [metabase.driver.sparql.query-processor :as query-processor])
  (:import [java.net URI]))

(def ^:private user-agent
  "Sent with every query. Wikimedia endpoints (query.wikidata.org) answer 403
   to the HTTP client's default User-Agent."
  "metabase-sparql-driver (https://github.com/jhisse/metabase-sparql-driver)")

(def ^:private accept
  "SPARQL 1.1 JSON results, with plain JSON as a fallback for endpoints that
   only know that media type."
  "application/sparql-results+json, application/json;q=0.9")

(def ^:private connect-timeout-ms
  "How long to wait for the endpoint to accept the connection."
  10000)

(def ^:private probe-timeout-ms
  "Read timeout for the connection test and the feature probes: small queries
   that Metabase runs while the admin or a user waits."
  30000)

(defn probe-options
  "Return the request `options` with the read timeout of a probe
   ([[probe-timeout-ms]]) instead of Metabase's query timeout."
  [options]
  (assoc options :read-timeout-ms probe-timeout-ms))

(defn- ^:private query-timeout-ms
  "Metabase's query timeout (`MB_DB_QUERY_TIMEOUT_MINUTES`), capped to what
   the HTTP client takes: it throws on a timeout above `Integer/MAX_VALUE`."
  []
  (min driver.settings/*query-timeout-ms* Integer/MAX_VALUE))

(def ^:private query-timeout-signal
  "What Metabase puts on the query's canceled channel when its query timeout
   runs out, rather than the user canceling (`schedule-query-timeout-cancel!`
   in `metabase.query-processor.setup`)."
  :metabase.query-processor.setup/timeout)

(defn- ^:private create-http-options
  "Build the clj-http options that POST `query` as a form parameter.

   `options` takes `:insecure?` (skip TLS certificate checks),
   `:default-graph` (sent as `default-graph-uri`), `:auth` (from
   `[[auth/http-options]]`, merged in) and `:read-timeout-ms` (defaults to
   Metabase's query timeout). The read timeout applies to each read, not to
   the whole response.

   Redirects are not followed: the HTTP client would re-send the credentials
   to the new host, and would turn the POST into a GET without the query."
  [query {:keys [insecure? default-graph auth read-timeout-ms]}]
  (cond-> {:cookie-policy :none
           :throw-exceptions false
           :redirect-strategy :none
           :connection-timeout connect-timeout-ms
           :socket-timeout (or read-timeout-ms (query-timeout-ms))
           :form-params {:query query}
           :headers {"User-Agent" user-agent
                     "Accept"     accept}}
    insecure? (assoc :insecure? true)
    default-graph (assoc :query-params {:default-graph-uri default-graph})
    (seq auth) (#(merge-with merge % auth))))

(defn- ^:private parse-json-response
  "Decode the JSON body of `response`, or return nil and log the error when
   it is not valid JSON."
  [response]
  (try
    (json/decode+kw (:body response))
    (catch Exception json-e
      (log/errorf "Error parsing JSON response: %s" (Exception/.getMessage json-e))
      (log/debugf "Full body response: %s" (:body response))
      nil)))

(def ^:private max-error-body-chars
  "Cap on how much of an endpoint error body is embedded in error messages.
   The message becomes an exception rendered in the UI and logged verbatim
   (Metabase does not truncate downstream), so a multi-MB HTML error page
   must not travel whole."
  1000)

(defn- ^:private truncate-body
  "Truncate an error-response body to [[max-error-body-chars]]."
  [body]
  (let [s (str body)]
    (if (> (count s) max-error-body-chars)
      (str (subs s 0 max-error-body-chars) "… (truncated)")
      s)))

(defn- ^:private status->error-kind
  "Classify a non-200 HTTP status: a 4xx is the endpoint rejecting the query
   itself (`:query`, e.g. a 400 SPARQL parse error), unless it is about the
   credentials, the endpoint URL, the protocol or the load. Those and every
   other status are endpoint problems (`:db`)."
  [status]
  (if (and (int? status)
           (<= 400 status 499)
           (not (contains? #{401 403 404 405 406 407 408 410 415 426 429} status)))
    :query
    :db))

(defn- ^:private redirect-target
  "Return the `location` of a redirect resolved against `endpoint`, without
   credentials, query or fragment, which may hold tokens of a login page.
   Nil when `location` is missing or not a URI."
  [endpoint location]
  (when (not-empty location)
    (try
      (let [target (URI/.resolve (URI. (str endpoint)) (str location))]
        (uri/redact-userinfo (str (URI. (URI/.getScheme target) (URI/.getAuthority target) (URI/.getPath target) nil nil))))
      (catch Exception _ nil))))

(defn- ^:private process-response
  "Turn the HTTP `response` of `endpoint` into `[true body]` with the decoded
   JSON, or into `[false message kind]`.

   `kind` is `:db` for a redirect or a 200 whose body is not JSON; any other
   status is classified by [[status->error-kind]]. The error body is
   truncated to [[max-error-body-chars]]."
  [response endpoint]
  (let [status (:status response)]
    (cond
      (= 200 status)
      (if-let [body (parse-json-response response)]
        [true body]
        [false "Invalid JSON response from SPARQL endpoint" :db])

      (and (int? status) (<= 300 status 399))
      [false
       (str "SPARQL endpoint redirected (" status ")"
            (some->> (redirect-target endpoint (get-in response [:headers "location"])) (str " to "))
            ". Redirects are not followed; if that address is the SPARQL endpoint, use it as the endpoint URL.")
       :db]

      :else
      [false
       (str "SPARQL endpoint returned status: " status
            "\nBody: " (truncate-body (:body response)))
       (status->error-kind status)])))

(defn execute-sparql-query
  "POST `query` to `endpoint` and return `[true body]` with the decoded JSON,
   or `[false message kind]`.

   `kind` is `:query` or `:db` as in `[[process-response]]`, or `:transport`
   when no answer came back (connection refused, DNS, TLS, or a timeout, after
   which the endpoint may still be running the query).
   `options` is passed to `[[create-http-options]]`. POST keeps queries of any
   length out of the URL. A message on its `:canceled-chan` closes the
   connection, and the call returns `[false \"Query canceled\" :canceled]`, or a
   `:transport` failure when the message is Metabase's query timeout."
  [endpoint query {:keys [canceled-chan] :as options}]
  (let [signal (atom nil)]
    (try
      (let [http-options (create-http-options query options)
            ;; the manager clj-http would build for this request, kept to close it on a cancel
            conn-mgr (conn/make-regular-conn-manager http-options)
            _ (when canceled-chan
                ;; closing the connection does not stop the query on the endpoint
                (async/go
                  (when-let [msg (async/<! canceled-chan)]
                    (reset! signal msg)
                    (conn/shutdown-manager conn-mgr))))
            start-time (System/currentTimeMillis)
            response (http/post endpoint (assoc http-options :connection-manager conn-mgr))
            end-time (System/currentTimeMillis)
            execution-time (- end-time start-time)]
        (log/debugf "Endpoint: %s" (uri/redact-userinfo endpoint))
        (log/debugf "Ignore SSL validation: %s" (get options :insecure?))
        (log/debugf "SPARQL query: %s" query)
        (log/debugf "SPARQL query execution return status: %s" (:status response))
        (log/debugf "SPARQL query execution time: %d ms" execution-time)
        (log/debugf "--------------------------------")
        (process-response response endpoint))
      (catch Exception e
        (let [s @signal]
          (if (and s (not= query-timeout-signal s))
            (do (log/info "SPARQL query canceled")
                [false "Query canceled" :canceled])
            (let [msg (if s
                        (format "Query exceeded the timeout of %d ms" (query-timeout-ms))
                        (Exception/.getMessage e))]
              (log/errorf "Error executing SPARQL query: %s" msg)
              [false msg :transport])))))))

(defn execute-reducible-query
  "Run the SPARQL in `native-query`'s `[:native :query]` and pass its columns
  and rows to `respond`.

  The endpoint always comes from the database details, never from the query,
  so stored credentials cannot be sent elsewhere. On failure it throws instead
  of returning an empty result: a rejected query (e.g. a SPARQL parse error)
  as `invalid-query`, endpoint and transport problems as `db`. A canceled
  query returns nil without calling `respond`, as the QP expects."
  [native-query _context respond]
  ;; The query itself is logged at debug level: it holds filter values.
  (log/info "Executing SPARQL query")
  (let [database (driver-api/database (driver-api/metadata-provider))
        details  (:details database)
        ;; Always use the admin-configured endpoint. A native query must not be
        ;; able to override it, otherwise stored auth credentials would be sent
        ;; to an arbitrary, query-controlled endpoint.
        endpoint (:endpoint details)
        sparql-query (get-in native-query [:native :query])
        options {:default-graph (:default-graph details)
                 :insecure?     (:use-insecure details)
                 :auth          (auth/http-options details)
                 :canceled-chan (driver-api/canceled-chan)}
        [success result kind] (execute-sparql-query endpoint sparql-query options)]
    (cond
      success
      (query-processor/process-query-results result respond)

      (= kind :canceled)
      nil

      :else
      ;; No log/error here: the low-level catch already logged transport
      ;; failures, and the QP logs every thrown exception.
      (throw (ex-info (str "Error executing SPARQL query: " result)
                      {:type (if (= kind :query)
                               driver-api/qp.error-type.invalid-query
                               driver-api/qp.error-type.db)})))))
