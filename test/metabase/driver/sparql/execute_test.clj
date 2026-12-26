(ns metabase.driver.sparql.execute-test
  "Unit tests for query execution. The HTTP layer and the metadata provider are
   stubbed with `with-redefs`, so no app DB is touched; the cancel test talks to
   a local HTTP server, nothing else to the network."
  (:require [clj-http.client :as http]
            [clojure.core.async :as async]
            [clojure.string :as str]
            [clojure.test :refer :all]
            [metabase.driver-api.core :as driver-api]
            [metabase.driver.settings :as driver.settings]
            [metabase.driver.sparql.execute :as execute])
  (:import [clojure.lang ExceptionInfo]
           [com.sun.net.httpserver HttpExchange HttpHandler HttpServer]
           [java.io IOException OutputStream]
           [java.net InetSocketAddress]))

(def ^:private fake-db
  {:details {:endpoint "http://sparql.invalid/query"}})

(defmacro ^:private with-execution-stubs
  "Run `body` with the metadata provider stubbed to `fake-db` and
   `execute-sparql-query` returning `query-result`."
  [query-result & body]
  `(with-redefs [driver-api/metadata-provider (constantly ::provider)
                 driver-api/database          (fn [_#] fake-db)
                 execute/execute-sparql-query (fn [_# _# _#] ~query-result)]
     (let [res# (do ~@body)] res#)))

(deftest process-response-classifies-errors-test
  (let [process #(@#'execute/process-response % "http://sparql.invalid/query")]
    (testing "a 4xx query rejection is kind :query"
      (doseq [status [400 413 414 422]]
        (is (= :query (nth (process {:status status :body "parse error"}) 2))
            (str "status " status))))
    (testing "credential, endpoint URL, protocol and throttling errors are kind :db"
      (doseq [status [401 403 404 405 406 407 408 410 415 426 429]]
        (is (= :db (nth (process {:status status :body "denied"}) 2))
            (str "status " status))))
    (testing "server-side 5xx is kind :db"
      (doseq [status [500 502 503 504]]
        (is (= :db (nth (process {:status status :body "boom"}) 2))
            (str "status " status))))
    (testing "a redirect is kind :db and names its target"
      (doseq [status [301 303 307]]
        (let [[success msg kind] (process {:status status :headers {"location" "https://moved.example/sparql"}})]
          (is (false? success))
          (is (= :db kind) (str "status " status))
          (is (str/includes? msg (str "redirected (" status ") to https://moved.example/sparql."))))))
    (testing "a relative target is resolved against the endpoint"
      (is (str/includes? (second (process {:status 301 :headers {"location" "/sparql/"}}))
                         "to http://sparql.invalid/sparql/.")))
    (testing "credentials, query and fragment of the target are not shown"
      (let [msg (second (process {:status 302 :headers {"location" "https://u:p@sso.example/authorize?state=s3cret#x"}}))]
        (is (str/includes? msg "to https://sso.example/authorize."))
        (is (not (re-find #"s3cret|u:p" msg)))))
    (testing "a redirect without a usable Location still explains itself"
      (doseq [headers [{} {"location" "http://bad host/"}]]
        (is (str/includes? (second (process {:status 302 :headers headers}))
                           "redirected (302). Redirects are not followed"))))
    (testing "a 200 with an unparseable body is kind :db (endpoint problem, not the query)"
      (let [[success msg kind] (process {:status 200 :body "<html>login page</html>"})]
        (is (false? success))
        (is (str/includes? msg "Invalid JSON response"))
        (is (= :db kind))))
    (testing "a huge error body is truncated before being embedded in the message"
      (let [big (str/join (repeat 100000 "x"))
            [_ msg _] (process {:status 500 :body big})]
        (is (< (count msg) 1200))
        (is (str/includes? msg "(truncated)"))))))

(deftest execute-reducible-query-raises-query-rejections-test
  (testing "a query rejection surfaces as an invalid-query ex-info, not an empty result"
    (with-execution-stubs [false "SPARQL endpoint returned status: 400\nBody: parse error" :query]
      (let [e (is (thrown-with-msg? ExceptionInfo #"parse error"
                                    (execute/execute-reducible-query
                                     {:native {:query "SELECT ?x WHERE {"}} nil
                                     (fn [& _] (is false "respond must not be called on failure")))))]
        (is (= driver-api/qp.error-type.invalid-query (:type (ex-data e))))))))

(deftest execute-reducible-query-raises-endpoint-problems-as-db-test
  (testing "an endpoint problem (auth/5xx/bad body) surfaces as a db-type ex-info"
    (with-execution-stubs [false "SPARQL endpoint returned status: 503\nBody: unavailable" :db]
      (let [e (is (thrown-with-msg? ExceptionInfo #"unavailable"
                                    (execute/execute-reducible-query
                                     {:native {:query "ASK { }"}} nil
                                     (fn [& _] (is false "respond must not be called on failure")))))]
        (is (= driver-api/qp.error-type.db (:type (ex-data e))))))))

(deftest execute-reducible-query-raises-transport-errors-test
  (testing "a transport failure surfaces as a db-type ex-info"
    (with-execution-stubs [false "Connection refused" :transport]
      (let [e (is (thrown-with-msg? ExceptionInfo #"Connection refused"
                                    (execute/execute-reducible-query
                                     {:native {:query "ASK { }"}} nil
                                     (fn [& _] (is false "respond must not be called on failure")))))]
        (is (= driver-api/qp.error-type.db (:type (ex-data e))))))))

(deftest execute-reducible-query-returns-nil-when-canceled-test
  (testing "the query gets Metabase's canceled channel and, canceled, returns nil without responding"
    (with-redefs [driver-api/metadata-provider (constantly ::provider)
                  driver-api/database          (fn [_] fake-db)
                  driver-api/canceled-chan     (constantly ::ch)
                  execute/execute-sparql-query (fn [_ _ options]
                                                 (is (= ::ch (:canceled-chan options)))
                                                 [false "Query canceled" :canceled])]
      (is (nil? (execute/execute-reducible-query
                 {:native {:query "ASK { }"}} nil
                 (fn [& _] (is false "respond must not be called on cancel"))))))))

(defn- post-to-slow-endpoint
  "POST to a local endpoint that answers after 1 s, putting `signal` on the
   canceled channel 300 ms after the request arrives. Returns the result, how
   long it took, and whether the endpoint saw the connection closed."
  [signal]
  (let [received (promise)
        closed   (promise)
        handler  (reify HttpHandler
                   (handle [_ exchange]
                     (deliver received true)
                     (try
                       (Thread/sleep 1000)
                       (HttpExchange/.sendResponseHeaders exchange 200 0)
                       (dotimes [_ 50]
                         (doto (HttpExchange/.getResponseBody exchange)
                           (OutputStream/.write (String/.getBytes "{}\n"))
                           (OutputStream/.flush))
                         (Thread/sleep 100))
                       (catch IOException _ (deliver closed true))
                       (finally (HttpExchange/.close exchange)))))
        server   (HttpServer/create (InetSocketAddress. "127.0.0.1" 0) 0)
        ch       (async/promise-chan)]
    (HttpServer/.createContext server "/" handler)
    (HttpServer/.start server)
    (try
      (future (when (deref received 5000 false) (Thread/sleep 300) (async/>!! ch signal)))
      (let [start  (System/currentTimeMillis)
            port   (InetSocketAddress/.getPort (HttpServer/.getAddress server))
            result (execute/execute-sparql-query (str "http://127.0.0.1:" port "/query") "ASK {}" {:canceled-chan ch})]
        {:result  result
         :ms      (- (System/currentTimeMillis) start)
         :closed? (deref closed 5000 false)})
      (finally (HttpServer/.stop server 0)))))

(deftest execute-sparql-query-cancel-closes-the-connection-test
  (testing "a message on :canceled-chan ends a request the endpoint has not answered"
    (let [{:keys [result ms closed?]} (post-to-slow-endpoint ::cancel)]
      (is (= [false "Query canceled" :canceled] result))
      (is (< ms 1000) "returns before the endpoint answers")
      (is closed? "the endpoint sees the connection closed")))
  (testing "Metabase's query timeout closes it too, and is reported as a failure"
    (binding [driver.settings/*query-timeout-ms* 5000]
      (let [{:keys [result ms closed?]} (post-to-slow-endpoint :metabase.query-processor.setup/timeout)]
        (is (= [false "Query exceeded the timeout of 5000 ms" :transport] result))
        (is (< ms 1000))
        (is closed?)))))

(deftest execute-reducible-query-success-path-still-responds-test
  (testing "a successful query still flows through process-query-results into respond"
    (with-execution-stubs [true {:head    {:vars ["x"]}
                                 :results {:bindings [{:x {:type "literal" :value "1"}}]}}]
      (let [responded (atom nil)]
        (execute/execute-reducible-query
         {:native {:query "SELECT ?x WHERE { ?s ?p ?x }"}} nil
         (fn [metadata rows] (reset! responded {:metadata metadata :rows (mapv vec rows)})))
        (is (some? @responded))
        (is (= [["1"]] (:rows @responded)))
        (testing "columns carry no display name, so Metabase's own names (e.g. \"Count\") win"
          (is (= [{:name "x" :base_type :type/Text}]
                 (vec (:cols (:metadata @responded))))))))))

(deftest execute-reducible-query-rejects-graph-results-test
  (testing "a CONSTRUCT/DESCRIBE graph (a JSON-LD array) fails clearly instead of crashing"
    (with-execution-stubs [true [{(keyword "@id") "https://example.org/a"}]]
      (is (thrown-with-msg? ExceptionInfo #"Only SELECT and ASK queries are supported"
                            (execute/execute-reducible-query
                             {:native {:query "CONSTRUCT WHERE { ?s ?p ?o }"}} nil (fn [_ _])))))))

(def ^:private ok-response {:status 200 :body "{\"boolean\":true}"})

(defn- capture-post
  "Run `f` with http/post stubbed to `respond`; returns {:result … :url … :opts …}
  with the request clj-http would have sent."
  [respond f]
  (let [req (atom nil)]
    (with-redefs [http/post (fn [url opts] (reset! req {:url url :opts opts}) (respond url opts))]
      (let [result (f)]
        (assoc @req :result result)))))

(defn- post-with
  "capture-post for execute-sparql-query called with `options`."
  ([options] (post-with options (constantly ok-response)))
  ([options respond]
   (capture-post respond #(execute/execute-sparql-query "http://sparql.invalid/query" "ASK {}" options))))

(deftest execute-sparql-query-request-shape-test
  (testing "the query goes in a POST form body and JSON results are requested"
    (let [{:keys [url opts result]} (post-with {})]
      (is (= "http://sparql.invalid/query" url))
      (is (= {:query "ASK {}"} (:form-params opts)))
      (is (= "application/sparql-results+json, application/json;q=0.9"
             (get-in opts [:headers "Accept"])))
      (is (false? (:throw-exceptions opts)) "non-200s must reach process-response, not throw")
      (is (= :none (:redirect-strategy opts))
          "a followed redirect re-sends the credentials to the new host")
      (is (= 10000 (:connection-timeout opts)))
      (is (str/starts-with? (get-in opts [:headers "User-Agent"]) "metabase-sparql-driver ")
          "Wikidata rejects the HTTP client's default User-Agent")
      (is (= [true {:boolean true}] result))))
  (testing "no options: no default graph, TLS verification on, no credentials"
    (let [{:keys [opts]} (post-with {})]
      (is (empty? (select-keys opts [:query-params :insecure? :basic-auth])))
      (is (= #{"User-Agent" "Accept"} (set (keys (:headers opts)))))))
  (testing "the read timeout is Metabase's query timeout at call time, unless given"
    (binding [driver.settings/*query-timeout-ms* 1234]
      (is (= 1234 (:socket-timeout (:opts (post-with {})))))
      (is (= 5 (:socket-timeout (:opts (post-with {:read-timeout-ms 5})))))))
  (testing "a query timeout beyond what the HTTP client takes is capped, not an error on every request"
    (binding [driver.settings/*query-timeout-ms* (* 525600 60 1000)]
      (is (= Integer/MAX_VALUE (:socket-timeout (:opts (post-with {})))))))
  (testing "default graph travels as the default-graph-uri protocol parameter"
    (is (= {:default-graph-uri "https://example.org/"}
           (:query-params (:opts (post-with {:default-graph "https://example.org/"}))))))
  (testing "use-insecure disables TLS verification"
    (is (true? (:insecure? (:opts (post-with {:insecure? true}))))))
  (testing "auth fragments from auth/http-options are merged into the request"
    (is (= ["alice" "secret"]
           (:basic-auth (:opts (post-with {:auth {:basic-auth ["alice" "secret"]}})))))
    (let [headers (:headers (:opts (post-with {:auth {:headers {"Authorization" "Bearer t0k"}}})))]
      (is (= "Bearer t0k" (headers "Authorization")))
      (is (contains? headers "User-Agent") "a bearer token does not replace the User-Agent"))))

(deftest execute-sparql-query-transport-failure-test
  (testing "an exception from the HTTP client becomes [false message :transport]"
    (is (= [false "Connection refused" :transport]
           (:result (post-with {} (fn [_ _] (throw (java.net.ConnectException. "Connection refused")))))))))

(deftest execute-reducible-query-uses-configured-endpoint-and-auth-test
  (testing "the endpoint and credentials always come from the database details;
            a native query cannot redirect stored credentials elsewhere"
    (with-redefs [driver-api/metadata-provider (constantly ::provider)
                  driver-api/database          (fn [_] {:details {:endpoint      "http://configured.invalid/query"
                                                                  :default-graph "https://example.org/"
                                                                  :auth-type     "basic"
                                                                  :auth-username "alice"
                                                                  :auth-password "secret"}})]
      (let [{:keys [url opts]} (capture-post (constantly ok-response)
                                             #(execute/execute-reducible-query
                                               {:endpoint "http://attacker.invalid/"
                                                :native   {:query "ASK {}" :endpoint "http://attacker.invalid/"}}
                                               nil
                                               (fn [_ rows] (vec rows))))]
        (is (= "http://configured.invalid/query" url))
        (is (= ["alice" "secret"] (:basic-auth opts)))
        (is (= {:default-graph-uri "https://example.org/"} (:query-params opts)))))))
