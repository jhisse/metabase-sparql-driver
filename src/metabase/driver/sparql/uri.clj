(ns metabase.driver.sparql.uri
  "Shorten IRIs to Metabase table and field names and expand them back (via
   the Default Graph and the `namespace-prefixes` setting), and render values
   as escaped SPARQL string literals and IRIREFs, and strip credentials from
   URLs before they are logged."
  (:require [clojure.string :as str]
            [metabase.util.log :as log]))

;; ---------------------------------------------------------------------------
;; Naming context: Default Graph base + namespace-prefix map
;; ---------------------------------------------------------------------------

(def ^:private prefix-separator
  "Separator between a namespace prefix and the local name in shortened names
   (`foaf__name`). Double underscore instead of the RDF-conventional `:`
   because field names feed SPARQL variable sanitization, which would collapse
   `:` to `_` and lose reversibility."
  "__")

(def ^:private scheme-pattern
  "Matches a name that already carries a URI scheme (RFC-3986 shape; the char
   class covers upper and lower case)."
  #"^[A-Za-z][A-Za-z0-9+.-]*:")

(defn has-scheme?
  "True when `s` is a string that starts with a URI scheme in RFC 3986 shape
   (`http:`, `did:`, `URN:`, …). Broader than [[iri-shaped?]], which decides
   whether a value with no other signal should render as an IRI."
  [s]
  (boolean (and (string? s)
                (re-find scheme-pattern s))))

(def ^:private prefixed-name-pattern
  "Matches a name shaped like `prefix__…` (prefix charset per [[parse-prefix-line]])."
  #"^[A-Za-z][A-Za-z0-9_-]*__")

(defn- prefix-head
  "Return the `prefix__` head a shortened name starts with."
  [prefix]
  (str prefix prefix-separator))

(defonce ^:private warned
  ;; Distinct keys already warned about. parse-prefixes runs on every
  ;; naming-context build (several times per query compile) and absolute-uri
  ;; runs per field per compile, so an unconditional warn would repeat the
  ;; same message forever; one warning per process per offending string is
  ;; diagnostic enough. Capped at [[max-warned]] so a long-lived process cannot
  ;; accumulate an unbounded set (e.g. a large graph with many field names that
  ;; legitimately contain "__").
  (atom #{}))

(def ^:private max-warned
  "Cap on the number of distinct keys [[warn-once!]] tracks. Once reached,
   further distinct warnings are suppressed — well past the point of being
   diagnostic — so the dedup set stays bounded regardless of input volume."
  1000)

(defn- warn-once!
  "Log `msg` at WARN, at most once per process for a given `k`, until
   [[max-warned]] distinct keys have been seen (then silent).

   Sync and query compilation run concurrently, so the claim/log pair has to be
   atomic: [[swap-vals!]] decides membership inside the CAS, and only the caller
   that actually added `k` — the one that saw the set change — logs."
  [k msg]
  (let [[before after] (swap-vals! warned
                                   (fn [seen]
                                     (if (or (contains? seen k)
                                             (>= (count seen) max-warned))
                                       seen
                                       (conj seen k))))]
    (when-not (identical? before after)
      (log/warn msg))))

(defn- parse-prefix-line
  "Parse one non-blank `prefix=uri` line into a `[prefix uri]` pair. Returns
   nil with a logged warning when the line is malformed, the prefix contains
   `__`, or the URI has no scheme: a silently dropped line makes prefixed
   fields vanish from sync with no diagnostic."
  [line]
  (if-let [[_ prefix uri] (re-matches #"([A-Za-z][A-Za-z0-9_-]*)\s*=\s*(\S+)" line)]
    (cond
      (str/includes? prefix prefix-separator)
      (do (warn-once! line (format "[sparql.uri] Ignoring namespace prefix %s: prefixes cannot contain \"__\"" prefix))
          nil)

      (not (re-find scheme-pattern uri))
      (do (warn-once! line (format "[sparql.uri] Ignoring namespace prefix %s: %s is not an absolute URI" prefix uri))
          nil)

      :else [prefix uri])
    (do (warn-once! line (format "[sparql.uri] Ignoring malformed namespace-prefixes line: %s" line))
        nil)))

(defn- names-collide?
  "True when two prefix names map to overlapping `prefix__` heads, i.e. one
   name is the other followed by a single `_`. Since a prefix name cannot
   contain `__`, this is the only way one head can start another, and it makes
   `prefix__local` ambiguous: `a___x` reads as both `a` + `_x` and `a_` + `x`."
  [a b]
  (or (= a (str b "_"))
      (= b (str a "_"))))

(defn parse-prefixes
  "Parse the `namespace-prefixes` connection detail — one `prefix=uri` per
   line — into a vector of `[prefix uri]` pairs ordered by URI length
   descending, so the most specific namespace wins. Ignored WITH a logged
   warning: lines without `=` or with trailing tokens, prefixes that aren't a
   simple name (letter followed by letters/digits/`_`/`-`) or that contain
   `__` (it's the separator), non-absolute URI values, and prefixes whose name
   collides with an already-kept one under the `__` separator (see
   [[names-collide?]]). Blank lines are skipped silently; duplicate prefixes
   keep the first occurrence."
  [s]
  (->> (str/split-lines (or s ""))
       (map str/trim)
       (remove str/blank?)
       (keep parse-prefix-line)
       (reduce (fn [acc [p u]]
                 (condp some acc
                   ;; duplicate prefix name — keep the first occurrence (silent)
                   #(= p (first %)) acc

                   #(names-collide? p (first %))
                   (do (warn-once! (str "prefix-collision:" p)
                                   (format (str "[sparql.uri] Ignoring namespace prefix %s: its name collides with "
                                                "an already-configured prefix under the \"__\" separator (one is the "
                                                "other plus \"_\"), which would make shortened field names ambiguous")
                                           p))
                       acc)

                   (conj acc [p u])))
               [])
       (sort-by (comp - count second))
       vec))

(defn naming-context
  "Build the naming context [[shorten-uri]], [[absolute-uri]] and
   [[foreign-uri?]] take from connection `details`: `{:default-graph …
   :prefixes …}`, the prefixes as the `[prefix uri]` pairs from
   [[parse-prefixes]]."
  [details]
  {:default-graph (:default-graph details)
   :prefixes      (parse-prefixes (:namespace-prefixes details))})

(defn- ->naming
  "Return `base` as a naming context: a [[naming-context]] map passes through,
   and a bare Default-Graph string (or nil) is wrapped as `{:default-graph
   base}`. Only tests pass the string form."
  [base]
  (if (map? base) base {:default-graph base}))

(defn absolute-uri
  "Return the full URI for the (possibly shortened) name `nm`. `base` is a
   [[naming-context]] map or a bare Default-Graph string.

   If `nm` already has a URI scheme it's returned unchanged. A `prefix__local`
   name whose prefix is registered expands to `<prefix-uri>local`; otherwise
   the Default Graph is prepended. Returns `nm` unchanged when `nm` is blank
   or nothing applies.

   A `prefix__`-shaped name that matches NO registered prefix logs a warning
   before falling back to the Default Graph: it usually means the prefix map
   changed after the last sync, and the fallback URI queries nothing."
  [nm base]
  (let [{:keys [default-graph prefixes]} (->naming base)]
    (if (or (str/blank? nm)
            (re-find scheme-pattern nm))
      nm
      (or (some (fn [[prefix uri]]
                  (let [head (prefix-head prefix)]
                    (when (and (str/starts-with? nm head)
                               (not (str/blank? (subs nm (count head)))))
                      (str uri (subs nm (count head))))))
                prefixes)
          (do
            (when (and (seq prefixes)
                       (re-find prefixed-name-pattern nm))
              (warn-once! nm
                          (format (str "[sparql.uri] Name %s looks namespace-prefixed but matches no configured "
                                       "prefix; falling back to the Default Graph. If a prefix was changed or "
                                       "removed, re-sync the database. (A plain Default-Graph name containing "
                                       "\"__\" also triggers this — then it is safe to ignore.)")
                                  nm)))
            (if (str/blank? default-graph)
              nm
              (str default-graph nm)))))))

(defn shorten-uri
  "Return `uri` shortened for use as a Metabase table or field name. `base` is
   a [[naming-context]] map or a bare Default-Graph string; a non-string `uri`
   is returned unchanged.

   The Default Graph wins first: when `uri` starts with it, that part is
   stripped. Otherwise the registered namespace prefixes are tried
   longest-URI-first, producing `prefix__local`.

   Falls back to the full `uri` whenever the short name could not round-trip
   through [[absolute-uri]]: a blank remainder, a Default-Graph tail that
   itself starts with a registered `prefix__` or that looks like it carries a
   URI scheme (a colon is legal in IRI path segments — `has:label` would be
   returned unchanged by [[absolute-uri]]'s scheme check), or a prefix local
   name that contains `__`."
  [uri base]
  (let [{:keys [default-graph prefixes]} (->naming base)
        ambiguous-tail? (fn [tail]
                          (boolean (or (re-find scheme-pattern tail)
                                       (some (fn [[prefix _]]
                                               (str/starts-with? tail (prefix-head prefix)))
                                             prefixes))))]
    (if-not (string? uri)
      uri
      (if (and (not (str/blank? default-graph))
               (str/starts-with? uri default-graph))
        (let [tail (subs uri (count default-graph))]
          (if (or (str/blank? tail) (ambiguous-tail? tail))
            uri
            tail))
        (or (some (fn [[prefix ns-uri]]
                    (when (and (not (str/blank? ns-uri))
                               (str/starts-with? uri ns-uri))
                      (let [local (subs uri (count ns-uri))]
                        (when-not (or (str/blank? local)
                                      (str/includes? local prefix-separator))
                          (str (prefix-head prefix) local)))))
                  prefixes)
            uri)))))

(defn key-column
  "Return the name of every table's synthetic key column, which holds each row's
  subject IRI."
  []
  "subject")

(defn shorten-field-name
  "Return `uri` shortened as a field name, as [[shorten-uri]] does, but keep the
   full URI when the short name would be `subject` ([[key-column]]) in any case: Metabase
   matches field names case-insensitively, so the two would be one field. A
   `uri` given as a bare name (an explicit schema's `subject`) is expanded."
  [uri base]
  (let [short-name (shorten-uri uri base)]
    (if (and (string? short-name) (= (key-column) (str/lower-case short-name)))
      (absolute-uri uri base)
      short-name)))

(defn local-name
  "Return the local name of `iri`: the part after its last `/` or `#`
   (`https://example.org/Persoon` → `Persoon`), or the URI itself when that
   part is blank."
  [iri]
  (let [last-part (re-find #"[^/#]*$" iri)]
    (if (str/blank? last-part)
      iri
      last-part)))

(defn foreign-uri?
  "True when at least one known namespace is configured (the Default Graph or
   a namespace prefix) and `uri` starts with none of them. `base` is a
   [[naming-context]] map or a bare Default-Graph string."
  [uri base]
  (let [{:keys [default-graph prefixes]} (->naming base)
        known (cond-> (mapv second prefixes)
                (not (str/blank? default-graph)) (conj default-graph))]
    (boolean
     (and (string? uri)
          (seq known)
          (not-any? #(str/starts-with? uri %) known)))))

(defn escape-string
  "Return `s` with the characters that would break a SPARQL double-quoted
   string literal escaped (`\\`, `\"`, newline, carriage return, tab). Only the
   body is returned; [[string-literal]] adds the quotes. Backslash is escaped
   first so the other escapes' backslashes are not doubled again."
  [s]
  (-> (str s)
      (str/replace "\\" "\\\\")
      (str/replace "\"" "\\\"")
      (str/replace "\n" "\\n")
      (str/replace "\r" "\\r")
      (str/replace "\t" "\\t")))

(defn string-literal
  "Render `v` as a complete SPARQL double-quoted string literal, escaped with
   [[escape-string]]. The literal counterpart to [[iri-ref]]."
  [v]
  (str "\"" (escape-string v) "\""))

(defn iri-shaped?
  "True when `s` looks like an absolute IRI to render as `<...>` (via
   [[iri-ref]]) rather than a quoted literal. Accepts `http(s)://` and `urn:`
   shapes; anything else stays a literal. Deliberately narrower than
   [[has-scheme?]]: a string such as `note:1` is more likely text than an
   IRI."
  [s]
  (boolean
   (when (string? s)
     (re-find #"^(?:https?://|urn:)" s))))

(defn iri-ref
  "Render `v` as a SPARQL IRIREF `<...>`. Percent-encodes every character the
   IRIREF grammar forbids inside the brackets, so a value cannot close the
   `<...>` early or otherwise break or inject into the query. IRIREF has no
   backslash escaping, so percent-encoding is the only safe transform. A
   well-formed IRI passes through unchanged."
  [v]
  (let [encoded (str/replace (str v)
                             #"[\x00-\x20<>\"{}|^`\\]"
                             (fn [m] (format "%%%02X" (int (first m)))))]
    (str "<" encoded ">")))

(defn redact-userinfo
  "Remove the `user:password@` part from `url`, so it can be logged or shown.
   The password may itself contain `@`, so everything up to the last `@` of
   the authority goes."
  [url]
  (some-> url str (str/replace #"^([^:/?#]+://)[^/?#]*@" "$1")))
