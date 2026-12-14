(ns metabase.driver.sparql.shacl-test
  "Unit tests for SHACL-based metadata extraction: the pure parse/extract path
   (`parse-turtle` -> `shacl->metadata`), plus the HTTP fetch and the cache in
   `metadata` with the HTTP client stubbed."
  (:require [clj-http.client :as http]
            [clojure.test :refer :all]
            [metabase.driver.sparql.shacl :as shacl]))

(def ^:private shacl->metadata @#'shacl/shacl->metadata)
(def ^:private pick-localized @#'shacl/pick-localized)
(def ^:private coerce-semantic-type @#'shacl/coerce-semantic-type)
(def ^:private xsd-base-type @#'shacl/xsd-base-type)

(def ^:private base "https://example.org/")

(def ^:private turtle
  (str
   "@prefix sh:  <http://www.w3.org/ns/shacl#> .\n"
   "@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .\n"
   "@prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .\n"
   "@prefix sban: <https://w3id.org/sban/ns#> .\n"
   "@prefix dash: <http://datashapes.org/dash#> .\n"
   "@prefix ex:  <https://example.org/> .\n"
   "\n"
   "ex:EntiteitShape a sh:NodeShape ;\n"
   "  sh:targetClass ex:Entiteit ;\n"
   "  sh:property ex:p_bron .\n"
   "ex:p_bron a sh:PropertyShape ; sh:path ex:bron ; sh:datatype xsd:string .\n"
   "\n"
   "ex:PersoonShape a sh:NodeShape ;\n"
   "  sh:targetClass ex:Persoon ;\n"
   "  sh:description \"Een persoon\"@nl ;\n"
   "  sh:node ex:EntiteitShape ;\n"
   "  sh:property ex:p_naam , ex:p_leeftijd , ex:p_geboorteplaats , ex:p_website , ex:p_secret , ex:p_intern .\n"
   "ex:p_naam a sh:PropertyShape ;\n"
   "  sh:path ex:naam ; sh:datatype rdf:langString ;\n"
   "  sh:name \"Naam\"@nl , \"Name\"@en ; sh:order 1 .\n"
   "ex:p_leeftijd a sh:PropertyShape ;\n"
   "  sh:path ex:leeftijd ; sh:datatype xsd:integer ; sh:minCount 1 ; sh:order 2 .\n"
   "ex:p_geboorteplaats a sh:PropertyShape ;\n"
   "  sh:path ex:geboorteplaats ; sh:class ex:Plaats ; sh:order 3 .\n"
   "ex:p_website a sh:PropertyShape ;\n"
   "  sh:path ex:website ; sh:nodeKind sh:IRI ; sh:order 4 .\n"
   "ex:p_secret a sh:PropertyShape ;\n"
   "  sh:path ex:secret ; sh:datatype xsd:string ; sban:hide true .\n"
   "ex:p_intern a sh:PropertyShape ;\n"
   "  sh:path ex:intern ; sh:datatype xsd:string ; dash:hidden true .\n"
   "\n"
   "ex:PlaatsShape a sh:NodeShape ;\n"
   "  sh:targetClass ex:Plaats ;\n"
   "  sh:property ex:p_label .\n"
   "ex:p_label a sh:PropertyShape ; sh:path ex:label ; sh:datatype xsd:string .\n"))

(defn- props-by-uri [shape]
  (into {} (map (juxt :property-uri identity)) (:properties shape)))

(deftest parse-turtle-test
  (let [triples (shacl/parse-turtle turtle base)]
    (testing "parsing yields a non-empty vector of [s p o] triples"
      (is (vector? triples))
      (is (pos? (count triples)))
      (is (every? #(= 3 (count %)) triples)))
    (testing "three sh:NodeShape declarations are present"
      (let [node-shape-triples (filter (fn [[_ p o]]
                                         (and (= "http://www.w3.org/1999/02/22-rdf-syntax-ns#type"
                                                 (:value p))
                                              (= "http://www.w3.org/ns/shacl#NodeShape"
                                                 (:value o))))
                                       triples)]
        (is (= 3 (count node-shape-triples)))))))

(deftest malformed-min-count-test
  (testing "a non-integer sh:minCount is ignored instead of failing the whole document"
    (let [ttl    (str "@prefix sh: <http://www.w3.org/ns/shacl#> .\n"
                      "@prefix ex: <https://example.org/> .\n"
                      "ex:S a sh:NodeShape ; sh:targetClass ex:C ; sh:property ex:p1 , ex:p2 .\n"
                      "ex:p1 a sh:PropertyShape ; sh:path ex:a ; sh:minCount \"1.0\" .\n"
                      "ex:p2 a sh:PropertyShape ; sh:path ex:b ; sh:minCount \"one\" .\n")
          props  (-> (shacl->metadata (shacl/parse-turtle ttl base) "") first :properties)]
      (is (= 2 (count props)))
      (is (every? (comp false? :database-required) props)))))

(deftest decimal-order-test
  (testing "sh:order is an xsd:decimal: 2.5 and 1.0 are read, not dropped"
    (let [ttl   (str "@prefix sh: <http://www.w3.org/ns/shacl#> .\n"
                     "@prefix ex: <https://example.org/> .\n"
                     "ex:S a sh:NodeShape ; sh:targetClass ex:C ; sh:property ex:p1 , ex:p2 , ex:p3 , ex:p4 .\n"
                     "ex:p1 a sh:PropertyShape ; sh:path ex:a ; sh:order 2.5 .\n"
                     "ex:p2 a sh:PropertyShape ; sh:path ex:b ; sh:order \"1.0\" .\n"
                     "ex:p3 a sh:PropertyShape ; sh:path ex:c ; sh:order \"first\" .\n"
                     "ex:p4 a sh:PropertyShape ; sh:path ex:d ; sh:order 9007199254740993 .\n")
          order (->> (shacl->metadata (shacl/parse-turtle ttl base) "")
                     first :properties
                     (into {} (map (juxt :property-uri :order))))]
      (is (= {"https://example.org/a" 2.5M "https://example.org/b" 1.0M "https://example.org/c" nil
              "https://example.org/d" 9007199254740993M}
             order)
          "exact: a double would turn 9007199254740993 into 9007199254740992"))))

(deftest sban-annotations-test
  (let [ttl    (str "@prefix sh:   <http://www.w3.org/ns/shacl#> .\n"
                    "@prefix sban: <https://w3id.org/sban/ns#> .\n"
                    "@prefix dash: <http://datashapes.org/dash#> .\n"
                    "@prefix ex:   <https://example.org/> .\n"
                    "ex:S a sh:NodeShape ; sh:targetClass ex:C ;\n"
                    "  sh:property ex:url , ex:fk , ex:kept , ex:gone .\n"
                    "ex:url a sh:PropertyShape ; sh:path ex:url ; sban:semanticType \"type/URL\" .\n"
                    "ex:fk a sh:PropertyShape ; sh:path ex:fk ; sh:class ex:T ; sban:displayValueProperty ex:name .\n"
                    "ex:kept a sh:PropertyShape ; sh:path ex:kept ; dash:hidden true ; sban:hide false .\n"
                    "ex:gone a sh:PropertyShape ; sh:path ex:gone ; dash:hidden false ; sban:hide true .\n"
                    "ex:Hidden a sh:NodeShape ; sh:targetClass ex:H ; sban:hide true .\n"
                    "ex:DashHidden a sh:NodeShape ; sh:targetClass ex:D ; dash:hidden true .\n")
        shapes (shacl->metadata (shacl/parse-turtle ttl base) "")
        props  (props-by-uri (first (filter #(= (str base "C") (:class-uri %)) shapes)))]
    (testing "sban:semanticType and sban:displayValueProperty are read"
      (is (= :type/URL (:semantic-type (props (str base "url")))))
      (is (= (str base "name") (:display-value-property (props (str base "fk"))))))
    (testing "sban:hide wins over dash:hidden on a property"
      (is (contains? props (str base "kept")))
      (is (not (contains? props (str base "gone")))))
    (testing "sban:hide hides a node shape; dash:hidden, defined for property shapes only, does not"
      (is (= #{(str base "C") (str base "D")} (set (map :class-uri shapes)))))))

(deftest shacl->metadata-test
  (let [shapes  (shacl->metadata (shacl/parse-turtle turtle base) "nl")
        by-cls  (into {} (map (juxt :class-uri identity)) shapes)
        persoon (by-cls (str base "Persoon"))
        plaats  (by-cls (str base "Plaats"))
        p-props (props-by-uri persoon)]

    (testing "every class-targeted shape becomes a table"
      (is (= 3 (count shapes)))
      (is (contains? by-cls (str base "Persoon")))
      (is (contains? by-cls (str base "Plaats")))
      (is (contains? by-cls (str base "Entiteit"))))

    (testing "the localized sh:description is selected"
      (is (= "Een persoon" (:description persoon)))
      (is (false? (:hidden? persoon))))

    (testing "sban:hide and dash:hidden properties are pruned"
      (is (not (contains? p-props (str base "secret"))))
      (is (not (contains? p-props (str base "intern")))))

    (testing "sh:node inheritance flattens parent properties into the child"
      (is (contains? p-props (str base "bron"))))

    (testing "rdf:langString properties are flagged and typed as text"
      (let [naam (p-props (str base "naam"))]
        (is (true? (:lang-string? naam)))
        (is (= :type/Text (:base-type naam)))
        (is (= "Naam" (:description naam)))))

    (testing "xsd:integer + sh:minCount are mapped"
      (let [leeftijd (p-props (str base "leeftijd"))]
        (is (= :type/Integer (:base-type leeftijd)))
        (is (true? (:database-required leeftijd)))))

    (testing "sh:class declares a foreign key"
      (let [gp (p-props (str base "geboorteplaats"))]
        (is (= :type/FK (:semantic-type gp)))
        (is (= (str base "Plaats") (:fk-target-class gp)))))

    (testing "IRI-node properties are flagged: sh:class targets and sh:nodeKind sh:IRI"
      (is (true? (:iri-kind? (p-props (str base "geboorteplaats")))))
      (is (true? (:iri-kind? (p-props (str base "website")))))
      (is (false? (:iri-kind? (p-props (str base "naam"))))))

    (testing "a leaf shape keeps just its own property"
      (is (= #{(str base "label")}
             (set (map :property-uri (:properties plaats))))))))

(deftest shacl->metadata-blank-node-shape-test
  (testing "a NodeShape written as a blank node keeps its own and inherited properties"
    (let [ttl    (str "@prefix sh:  <http://www.w3.org/ns/shacl#> .\n"
                      "@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .\n"
                      "@prefix ex:  <https://example.org/> .\n"
                      "ex:EntiteitShape a sh:NodeShape ; sh:targetClass ex:Entiteit ;\n"
                      "  sh:property [ sh:path ex:bron ; sh:datatype xsd:string ] .\n"
                      "[] a sh:NodeShape ; sh:targetClass ex:Boek ; sh:node ex:EntiteitShape ;\n"
                      "  sh:property [ sh:path ex:titel ; sh:datatype xsd:string ] .\n")
          boek   (->> (shacl->metadata (shacl/parse-turtle ttl base) "nl")
                      (filter #(= (str base "Boek") (:class-uri %)))
                      first)]
      (is (= #{(str base "titel") (str base "bron")}
             (set (keys (props-by-uri boek))))))))

(def ^:private prefixes
  (str "@prefix sh:  <http://www.w3.org/ns/shacl#> .\n"
       "@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .\n"
       "@prefix ex:  <https://example.org/> .\n"))

(defn- shapes-of [& turtle-lines]
  (shacl->metadata (shacl/parse-turtle (apply str prefixes turtle-lines) base) ""))

(defn- property-uris [shapes class-name]
  (->> shapes
       (filter #(= (str base class-name) (:class-uri %)))
       first :properties (map :property-uri) set))

(deftest same-class-shapes-test
  (let [shape  (fn [node descr datatype]
                 (str node " a sh:NodeShape ; sh:targetClass ex:C ; sh:description \"" descr "\" ;\n"
                      "  sh:property [ sh:path ex:age ; sh:datatype " datatype " ] .\n"))
        winner (fn [earlier later]
                 (let [shapes (shapes-of (shape earlier "earlier" "xsd:integer")
                                         (shape later "later" "xsd:string"))]
                   [(count shapes)
                    (:description (first shapes))
                    (:base-type (first (:properties (first shapes))))]))]
    (testing "the shape that comes later in the document wins a conflict, on every parse, whatever the shapes are named"
      (doseq [[earlier later] [["ex:S1" "ex:S2"] ["ex:S2" "ex:S1"] ["ex:S" "[]"] ["[]" "ex:S"] ["[]" "[]"]]]
        (is (= #{[1 "later" :type/Text]}
               (set (repeatedly 20 #(winner earlier later))))
            (str earlier " then " later)))))
  (testing "columns that only one shape declares are all kept, and so is the only description"
    (let [shapes (shapes-of "ex:S1 a sh:NodeShape ; sh:targetClass ex:C ; sh:description \"only\" ;\n"
                            "  sh:property [ sh:path ex:a ] .\n"
                            "ex:S2 a sh:NodeShape ; sh:targetClass ex:C ; sh:property [ sh:path ex:b ] .\n")]
      (is (= #{(str base "a") (str base "b")} (property-uris shapes "C")))
      (is (= ["only"] (map :description shapes))))))

(deftest several-target-classes-test
  (testing "a shape with several sh:targetClass gives one table per class, each with the shape's columns"
    (let [shapes (shapes-of "ex:S a sh:NodeShape ; sh:targetClass ex:A , ex:B ; sh:description \"Both\" ;\n"
                            "  sh:property [ sh:path ex:name ] .\n")]
      (is (= #{(str base "A") (str base "B")} (set (map :class-uri shapes))))
      (is (= ["Both" "Both"] (map :description shapes)))
      (is (= #{(str base "name")} (property-uris shapes "A") (property-uris shapes "B")))))
  (testing "a target that is not an IRI is skipped, the others are kept"
    (is (= [(str base "B")]
           (map :class-uri (shapes-of "ex:S a sh:NodeShape ; sh:targetClass \"A\" , ex:B .\n")))))
  (testing "inheritance and merging see each class of the shape"
    (let [shapes (shapes-of "ex:P a sh:NodeShape ; sh:targetClass ex:A , ex:B ; sh:property [ sh:path ex:name ] .\n"
                            "ex:X a sh:NodeShape ; sh:targetClass ex:B ; sh:property [ sh:path ex:extra ] .\n"
                            "ex:K a sh:NodeShape ; sh:targetClass ex:Kid ; sh:node ex:P ;\n"
                            "  sh:property [ sh:path ex:own ] .\n")]
      (is (= 3 (count shapes)))
      (is (= #{(str base "name")} (property-uris shapes "A")))
      (is (= #{(str base "name") (str base "extra")} (property-uris shapes "B")))
      (is (= #{(str base "name") (str base "own")} (property-uris shapes "Kid"))))))

(deftest shacl->metadata-language-test
  (testing "switching the language re-picks sh:name literals"
    (let [shapes (shacl->metadata (shacl/parse-turtle turtle base) "en")
          naam   ((props-by-uri (first (filter #(= (str base "Persoon") (:class-uri %)) shapes)))
                  (str base "naam"))]
      (is (= "Name" (:description naam))))))

(deftest pick-localized-test
  (let [nl {:type :literal :value "Naam" :lang "nl"}
        en {:type :literal :value "Name" :lang "en"}
        un {:type :literal :value "Plain" :lang nil}]
    (is (= "Name" (pick-localized [nl en] "en")))
    (is (= "Naam" (pick-localized [nl en] "nl")))
    (testing "untagged literal is preferred when no language matches"
      (is (= "Plain" (pick-localized [nl un] "fr"))))
    (testing "falls back to the first literal when nothing else fits"
      (is (= "Naam" (pick-localized [nl en] ""))))
    (is (nil? (pick-localized [] "nl")))))

(deftest coerce-semantic-type-test
  (let [coerce  #(coerce-semantic-type % (str base "p"))
        literal (fn [v] {:type :literal :value v})]
    (testing "semantic and relation types are kept"
      (is (= :type/URL      (coerce (literal "type/URL"))))
      (is (= :type/Quantity (coerce (literal "type/Quantity"))))
      (is (= :type/FK       (coerce (literal ":type/FK")))))
    (testing "a value Metabase would reject is ignored"
      (doseq [v ["Category" "type/Catgory" "type/category" " type/URL" "type/Integer" "type/Text"]]
        (is (nil? (coerce (literal v))) v))
      (is (nil? (coerce {:type :iri :value (str base "type/URL")}))))
    (testing "nothing to coerce"
      (is (nil? (coerce (literal ""))))
      (is (nil? (coerce {:type :bnode :id "b0"})))
      (is (nil? (coerce nil))))))

(deftest invalid-semantic-type-test
  (let [ttl    (str "@prefix sh:   <http://www.w3.org/ns/shacl#> .\n"
                    "@prefix xsd:  <http://www.w3.org/2001/XMLSchema#> .\n"
                    "@prefix sban: <https://w3id.org/sban/ns#> .\n"
                    "@prefix ex:   <https://example.org/> .\n"
                    "ex:S a sh:NodeShape ; sh:targetClass ex:C ; sh:property\n"
                    "  [ sh:path ex:fk ; sh:class ex:T ; sban:semanticType \"Category\" ] ,\n"
                    "  [ sh:path ex:url ; sh:datatype xsd:anyURI ; sban:semanticType \"type/Integer\" ] ,\n"
                    "  [ sh:path ex:text ; sh:datatype xsd:string ; sban:semanticType \"type/Catgory\" ] ,\n"
                    "  [ sh:path ex:mail ; sh:datatype xsd:string ; sban:semanticType \"type/Email\" ] .\n")
        shapes (shacl->metadata (shacl/parse-turtle ttl base) "")]
    (testing "an invalid sban:semanticType falls back to the property's default"
      (is (= {(str base "fk")   :type/FK
              (str base "url")  :type/URL
              (str base "text") nil
              (str base "mail") :type/Email}
             (update-vals (props-by-uri (first shapes)) :semantic-type))))))

(deftest xsd-base-type-test
  (is (= :type/Integer        (xsd-base-type "http://www.w3.org/2001/XMLSchema#integer")))
  (is (= :type/Decimal        (xsd-base-type "http://www.w3.org/2001/XMLSchema#decimal")))
  (is (= :type/Float          (xsd-base-type "http://www.w3.org/2001/XMLSchema#double")))
  (is (= :type/DateTimeWithTZ (xsd-base-type "http://www.w3.org/2001/XMLSchema#dateTime")))
  (is (= :type/Date           (xsd-base-type "http://www.w3.org/2001/XMLSchema#date")))
  (testing "every bounded integer type is an integer, the signed ones included"
    (doseq [t ["nonNegativeInteger" "positiveInteger" "nonPositiveInteger" "negativeInteger"]]
      (is (= :type/Integer (xsd-base-type (str "http://www.w3.org/2001/XMLSchema#" t))) t)))
  (testing "non-XSD datatypes are not resolved here"
    (is (nil? (xsd-base-type "http://www.w3.org/1999/02/22-rdf-syntax-ns#langString")))))

(defn- stream
  "An InputStream over the UTF-8 bytes of `s`, as clj-http returns with `:as :stream`."
  [^String s]
  (java.io.ByteArrayInputStream. (String/.getBytes s "UTF-8")))

(deftest fetch-shacl-test
  (let [req (atom nil)
        respond-with (fn [resp] (fn [url opts]
                                  (reset! req {:url url :opts opts})
                                  (update resp :body #(if (string? %) (stream %) %))))]
    (testing "a 200 returns the body and asks for Turtle with the default limits"
      (with-redefs [http/get (respond-with {:status 200 :body "ttl"})]
        (is (= "ttl" (shacl/fetch-shacl "https://example.org/shapes.ttl")))
        (is (= "text/turtle" (get-in @req [:opts :headers "Accept"])))
        (is (= 10000 (get-in @req [:opts :connection-timeout])))
        (is (= 30000 (get-in @req [:opts :socket-timeout])))
        (is (= :none (get-in @req [:opts :redirect-strategy]))
            "redirects are followed by hand, each target checked first")))
    (testing "configured timeouts are forwarded"
      (with-redefs [http/get (respond-with {:status 200 :body "ttl"})]
        (shacl/fetch-shacl "https://example.org/shapes.ttl" {:connect-timeout-ms 1 :socket-timeout-ms 2})
        (is (= [1 2] ((juxt :connection-timeout :socket-timeout) (:opts @req))))))
    (testing "a non-200 throws with the status, instead of parsing an error page"
      (with-redefs [http/get (respond-with {:status 404 :body "not found"})]
        (let [e (is (thrown? clojure.lang.ExceptionInfo (shacl/fetch-shacl "https://example.org/x.ttl")))]
          (is (= 404 (:status (ex-data e)))))))
    (testing "credentials in the URL stay out of the error"
      (with-redefs [http/get (respond-with {:status 404 :body "not found"})]
        (let [e (is (thrown? clojure.lang.ExceptionInfo (shacl/fetch-shacl "https://u:secret@example.org/x.ttl")))]
          (is (not (re-find #"secret" (ex-message e))))
          (is (= "https://example.org/x.ttl" (:url (ex-data e)))))))
    (testing "a body over the size cap is rejected (counted in UTF-8 bytes, not chars)"
      (with-redefs [http/get (respond-with {:status 200 :body "ééé"})]
        (is (= "ééé" (shacl/fetch-shacl "https://example.org/x.ttl" {:max-bytes 6})))
        (let [e (is (thrown? clojure.lang.ExceptionInfo
                             (shacl/fetch-shacl "https://example.org/x.ttl" {:max-bytes 5})))]
          (is (= 6 (:bytes (ex-data e)))))))
    (testing "a Content-Length over the cap is rejected before reading the body"
      (let [unread (proxy [java.io.InputStream] []
                     (read [& _] (throw (AssertionError. "body was read"))))]
        (with-redefs [http/get (respond-with {:status 200 :headers {"content-length" "200000000"} :body unread})]
          (let [e (is (thrown? clojure.lang.ExceptionInfo
                               (shacl/fetch-shacl "https://example.org/x.ttl" {:max-bytes 1000})))]
            (is (= 200000000 (:bytes (ex-data e))))))))
    (testing "an abandoned body aborts the request, since clj-http's close would download the rest"
      (let [aborted? (atom false)
            request  (proxy [org.apache.http.client.methods.HttpGet] []
                       (abort [] (reset! aborted? true)))]
        (with-redefs [http/get (respond-with {:status 200 :body "éé" :request {:http-req request}})]
          (is (thrown? clojure.lang.ExceptionInfo (shacl/fetch-shacl "https://example.org/x.ttl" {:max-bytes 3})))
          (is (true? @aborted?))
          (is (true? (get-in @req [:opts :save-request])) "the request object is only kept when asked for"))))
    (testing "a body trickling in past the read timeout is abandoned, not read to the end"
      (let [trickle (proxy [java.io.InputStream] []
                      (read [& [^bytes buf]]
                        (Thread/sleep 20)
                        (if buf (do (aset-byte buf 0 35) 1) 35)))]
        (with-redefs [http/get (respond-with {:status 200 :body trickle})]
          (is (thrown-with-msg? clojure.lang.ExceptionInfo #"took too long"
                                (shacl/fetch-shacl "https://example.org/x.ttl" {:socket-timeout-ms 50}))))))))

(deftest fetch-shacl-redirects-test
  (let [requested (atom [])
        opts      (atom nil)
        serve     (fn [routes]
                    (fn [url o]
                      (swap! requested conj url)
                      (reset! opts o)
                      (let [[status target] (get routes url [404])]
                        (if (= 200 status)
                          {:status 200 :body (stream "ttl")}
                          {:status status :headers (if target {"location" target} {}) :body (stream "")}))))
        fetch     (fn [routes url]
                    (reset! requested [])
                    (with-redefs [http/get (serve routes)]
                      (shacl/fetch-shacl url)))]
    (testing "a redirect to another host is followed (w3id-style), through the guarded resolver"
      (is (= "ttl" (fetch {"https://w3id.example/ns" [303 "https://pages.example/ns.ttl"]
                           "https://pages.example/ns.ttl" [200]}
                          "https://w3id.example/ns")))
      (is (= :none (:redirect-strategy @opts)))
      (is (instance? org.apache.http.conn.DnsResolver (:dns-resolver @opts))))
    (testing "a relative or query-only Location resolves against the current URL"
      (is (= "ttl" (fetch {"https://example.org/a/ns" [302 "../b/ns.ttl"]
                           "https://example.org/b/ns.ttl" [200]}
                          "https://example.org/a/ns")))
      (is (= "ttl" (fetch {"https://example.org/a/ns" [302 "?format=ttl"]
                           "https://example.org/a/ns?format=ttl" [200]}
                          "https://example.org/a/ns"))))
    (testing "only http(s) targets, a usable Location, and at most 5 redirects"
      (is (thrown-with-msg? clojure.lang.ExceptionInfo #"only http and https"
                            (fetch {"https://example.org/ns" [302 "ftp://example.org/ns.ttl"]} "https://example.org/ns")))
      (is (thrown-with-msg? clojure.lang.ExceptionInfo #"no Location"
                            (fetch {"https://example.org/ns" [302]} "https://example.org/ns")))
      (is (thrown-with-msg? clojure.lang.ExceptionInfo #"not a URL"
                            (fetch {"https://example.org/ns" [302 "gopher://example.org/"]} "https://example.org/ns")))
      (let [loop-routes (into {} (for [i (range 7)]
                                   [(str "https://example.org/" i) [302 (str "https://example.org/" (inc i))]]))]
        (is (thrown-with-msg? clojure.lang.ExceptionInfo #"more than 5 redirects"
                              (fetch loop-routes "https://example.org/0")))
        (is (= 6 (count @requested)))))
    (testing "credentials in the URL do not follow a redirect to another host, nor leak in errors"
      (fetch {"https://u:p^ss@example.org/ns" [302 "https://other.example/ns.ttl"]
              "https://other.example/ns.ttl" [200]}
             "https://u:p^ss@example.org/ns")
      (is (= ["https://u:p^ss@example.org/ns" "https://other.example/ns.ttl"] @requested))
      (let [e (is (thrown? clojure.lang.ExceptionInfo
                           (fetch {"https://u:secret@example.org/ns" [302]} "https://u:secret@example.org/ns")))]
        (is (not (re-find #"secret" (ex-message e))))))))

(deftest guarded-resolver-test
  ;; IP literals keep DNS out: 192.0.2.0/24 (RFC 5737) is public.
  (let [resolve (fn [resolver host] (org.apache.http.conn.DnsResolver/.resolve resolver host))]
    (testing "after a public SHACL host, internal addresses are refused"
      (doseq [internal ["127.0.0.1" "10.0.0.1" "172.16.0.1" "192.168.1.1" "169.254.169.254"
                        "100.100.100.200" "100.64.0.1" "0.1.2.3" "::1" "fd00::1" "fe80::1"]]
        (let [r (#'shacl/guarded-resolver)]
          (is (seq (resolve r "192.0.2.1")))
          (is (thrown? java.net.UnknownHostException (resolve r internal)) internal)
          (is (seq (resolve r "192.0.2.2")) "public hosts stay allowed"))))
    (testing "100.128.0.1 is outside carrier-grade NAT, so it stays public"
      (let [r (#'shacl/guarded-resolver)]
        (resolve r "192.0.2.1")
        (is (seq (resolve r "100.128.0.1")))))
    (testing "an internal SHACL host, chosen by the admin, may reach other internal hosts"
      (let [r (#'shacl/guarded-resolver)]
        (is (seq (resolve r "10.0.0.1")))
        (is (seq (resolve r "10.0.0.2")))
        (is (seq (resolve r "192.0.2.1")))))))

(deftest metadata-cache-test
  (let [url     "https://example.org/cache-test.ttl"
        fetches (atom 0)]
    (with-redefs [shacl/fetch-shacl (fn [_ _] (swap! fetches inc) turtle)]
      (shacl/invalidate! url)
      (testing "the first call fetches, a repeat within the TTL is served from cache"
        (is (= 3 (count (shacl/metadata url "nl"))))
        (shacl/metadata url "nl")
        (is (= 1 @fetches)))
      (testing "labels are resolved per language, so a new language is a cache miss"
        (shacl/metadata url "en")
        (is (= 2 @fetches)))
      (testing "an entry older than the TTL is refetched"
        (swap! @#'shacl/cache assoc-in [[url "nl" nil] :at] 0)
        (shacl/metadata url "nl")
        (is (= 3 @fetches)))
      (testing "different fetch options are a cache miss, so each size cap is applied"
        (shacl/metadata url "nl" {:max-bytes 100})
        (shacl/metadata url "nl" {:max-bytes 100})
        (is (= 4 @fetches)))
      (testing "invalidate! drops every language and option set for the URL"
        (shacl/invalidate! url)
        (shacl/metadata url "nl")
        (shacl/metadata url "en")
        (shacl/metadata url "nl" {:max-bytes 100})
        (is (= 7 @fetches)))
      (shacl/invalidate! url))))

(deftest metadata-from-text-test
  (let [parse  shacl/parse-turtle
        parses (atom 0)]
    (with-redefs [shacl/fetch-shacl  (fn [& _] (throw (ex-info "no HTTP allowed" {})))
                  shacl/parse-turtle (fn [text base] (swap! parses inc) (parse text base))]
      (shacl/invalidate! turtle)
      (testing "an inline document is parsed without any HTTP request"
        (is (= 3 (count (shacl/metadata-from-text turtle "nl"))))
        (is (= 1 @parses)))
      (testing "a repeat within the TTL is served from cache; a new language is a miss"
        (shacl/metadata-from-text turtle "nl")
        (is (= 1 @parses))
        (shacl/metadata-from-text turtle "en")
        (is (= 2 @parses)))
      (testing "an entry older than the TTL is parsed again, and storing evicts the expired ones"
        (swap! @#'shacl/cache assoc-in [[turtle "nl" :text] :at] 0)
        (swap! @#'shacl/cache assoc-in [[turtle "en" :text] :at] 0)
        (shacl/metadata-from-text turtle "nl")
        (is (= 3 @parses))
        (is (not (contains? @@#'shacl/cache [turtle "en" :text]))))
      (testing "a malformed document throws and is not cached"
        (is (thrown? Exception (shacl/metadata-from-text "ex:Bad a ." "nl")))
        (is (thrown? Exception (shacl/metadata-from-text "ex:Bad a ." "nl")))
        (is (= 5 @parses)))
      (shacl/invalidate! turtle))))
