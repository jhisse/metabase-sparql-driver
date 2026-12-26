# Metabase SPARQL Driver

![GitHub Release](https://img.shields.io/github/v/release/jhisse/metabase-sparql-driver)
![Build Status](https://img.shields.io/github/actions/workflow/status/jhisse/metabase-sparql-driver/build-and-release.yml)
![GitHub License](https://img.shields.io/github/license/jhisse/metabase-sparql-driver)
![GitHub Release Date](https://img.shields.io/github/release-date/jhisse/metabase-sparql-driver)

Turn any SPARQL endpoint into Metabase charts, maps and dashboards.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="./images/wikidata/dashboard-dark.webp">
  <img alt="A Metabase dashboard of UNESCO World Heritage Sites and Nobel laureates, queried live from Wikidata" src="./images/wikidata/dashboard-light.webp">
</picture>

<sub>Every card above is a live SPARQL query against Wikidata. The queries are in [`docs/examples/wikidata`](docs/examples/wikidata).</sub>

## :mag: Overview

This driver brings knowledge graphs and linked data into Metabase, the open-source BI tool. Point it at any SPARQL 1.1 endpoint, such as Wikidata, DBpedia or your own triplestore, and build charts, maps and dashboards on top of RDF data.

RDF classes become tables and properties become columns, so people who don't know SPARQL can explore the data with Metabase's visual query builder. People who do can write native SPARQL, with filter widgets. When you control the ontology, a SHACL document can define the schema instead of sampling. On large endpoints, where sampling classes and properties is expensive, you can turn it off in the advanced settings.

> [!TIP]
> If this repository is useful to you, please consider starring it ⭐.

## :zap: Quick Start

**With Docker** (Metabase with the driver already installed):

```bash
docker run -d -p 3000:3000 ghcr.io/jhisse/metabase-sparql-driver:latest
```

Open <http://localhost:3000>, finish the setup wizard, then **Add database** → **SPARQL** → paste an endpoint URL such as `https://query.wikidata.org/sparql`. The image is the official `metabase/metabase` image plus the driver, so the [same options](https://www.metabase.com/docs/latest/installation-and-operation/running-metabase-on-docker) apply; add `-v ~/metabase-data:/metabase-data -e MB_DB_FILE=/metabase-data/metabase.db` to keep your questions across restarts.

**With an existing Metabase:**

1. **Download** `sparql.metabase-driver.jar` from the [releases page](https://github.com/jhisse/metabase-sparql-driver/releases)
2. **Copy** it to your Metabase `plugins/` directory
3. **Restart** Metabase
4. **Add database** → **SPARQL** → enter the endpoint URL

See [Compatibility](#handshake-compatibility) for which Metabase versions each release supports.

## :world_map: A tour with Wikidata

Native SPARQL, maps, variables and dashboards on the largest open knowledge graph.

| Setting                | Value                                                       |
|:-----------------------|:------------------------------------------------------------|
| SPARQL Endpoint        | `https://query.wikidata.org/sparql`                         |
| Default Graph URI      | *(empty)*                                                   |
| Metadata Sync Strategy | `none`                                                      |
| Example queries        | [`docs/examples/wikidata`](docs/examples/wikidata)          |

### 1. Connect

Add a database, pick **SPARQL**, and fill in the settings above. Wikidata is too large to sample, and its items use `wdt:P31` instead of `rdf:type`, so the query builder has no tables to offer there: this tour is written in SPARQL.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="./images/wikidata/connection-dark.webp">
  <img alt="Connection form for Wikidata" src="./images/wikidata/connection-light.webp">
</picture>

### 2. Ask in SPARQL

Wikidata's prefixes (`wd:`, `wdt:`, `p:`…) are predefined by the endpoint. Numeric columns come back typed, so `?latitude` and `?longitude` feed a pin map right away. Query: [`heritage-map.rq`](docs/examples/wikidata/heritage-map.rq).

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="./images/wikidata/native-query-map-dark.webp">
  <img alt="Native SPARQL query with a pin map of World Heritage Sites" src="./images/wikidata/native-query-map-light.webp">
</picture>

### 3. Add a variable

A `{{country}}` tag turns into a filter widget, and the driver renders its value as an escaped SPARQL literal (see [Native Query Parameters](#native-query-parameters)). Here it shows Iceland's three sites. Query: [`heritage-in-country.rq`](docs/examples/wikidata/heritage-in-country.rq).

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="./images/wikidata/native-parameter-dark.webp">
  <img alt="Native SPARQL query with a country variable set to Iceland" src="./images/wikidata/native-parameter-light.webp">
</picture>

### 4. Build a dashboard

Save the questions and put them on a dashboard. A dashboard filter mapped to the `{{country}}` variable drives the country map, as in the dashboard at the top of this page.

## :books: A tour with DBpedia

`PREFIX` declarations, typed dates, `ASK` and charts on the structured side of Wikipedia.

| Setting                | Value                                                       |
|:-----------------------|:------------------------------------------------------------|
| SPARQL Endpoint        | `https://dbpedia.org/sparql`                                |
| Default Graph URI      | `http://dbpedia.org`                                        |
| Metadata Sync Strategy | `none` (or `auto` to sample classes for the query builder)  |
| Example queries        | [`docs/examples/dbpedia`](docs/examples/dbpedia)            |

### 1. Connect

Add a database, pick **SPARQL**, and fill in the settings above. The Default Graph URI names the graph DBpedia keeps its data in.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="./images/dbpedia/connection-dark.webp">
  <img alt="Connection form for DBpedia" src="./images/dbpedia/connection-light.webp">
</picture>

### 2. Ask in SPARQL

`STRDT(…, xsd:date)` turns DBpedia's date strings into dates, which Metabase then formats, sorts and filters as dates. Query: [`brazilian-scientists.rq`](docs/examples/dbpedia/brazilian-scientists.rq).

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="./images/dbpedia/native-query-table-dark.webp">
  <img alt="Native SPARQL query listing Brazilian scientists with birth and death dates" src="./images/dbpedia/native-query-table-light.webp">
</picture>

### 3. Ask a yes/no question

An `ASK` query returns one `boolean` column. Query: [`einstein-is-scientist.rq`](docs/examples/dbpedia/einstein-is-scientist.rq).

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="./images/dbpedia/ask-query-dark.webp">
  <img alt="ASK query answering true" src="./images/dbpedia/ask-query-light.webp">
</picture>

### 4. Chart it

Aggregate in SPARQL and pick a visualization: here, books by literary genre, stacked by country. Query: [`books-by-country-and-genre.rq`](docs/examples/dbpedia/books-by-country-and-genre.rq).

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="./images/dbpedia/chart-dark.webp">
  <img alt="Stacked bar chart of DBpedia books by literary genre and country" src="./images/dbpedia/chart-light.webp">
</picture>

## :microscope: A tour with Cellosaurus

Life-science data from the [SIB Swiss Institute of Bioinformatics](https://sib-swiss.github.io/sparql-examples/), explored with the query builder. A SHACL document describes the schema, so there is no SPARQL to write.

| Setting                | Value                                                                                  |
|:-----------------------|:---------------------------------------------------------------------------------------|
| SPARQL Endpoint        | `https://sparql.cellosaurus.org/sparql`                                                |
| Default Graph URI      | *(empty)*                                                                              |
| Namespace Prefixes     | `cello=https://purl.expasy.org/cellosaurus/rdf/ontology/`                              |
| Metadata Sync Strategy | `shacl`                                                                                |
| SHACL URL              | `https://jhisse.github.io/metabase-sparql-driver/examples/cellosaurus/cell-lines.ttl` |

### 1. Describe the schema in SHACL

[`cell-lines.ttl`](docs/examples/cellosaurus/cell-lines.ttl) declares three tables: cancer cell lines, diseases and sexes. The donor's disease and sex are foreign keys, and `sban:displayValueProperty rdfs:label` shows their labels instead of URIs. Sync reads the shapes and sends no sampling query to the endpoint. Tables and columns sync with prefixed names (`cello__CancerCellLine`, `cello__recommendedName`…), which you can rename in **Admin → Table Metadata**.

### 2. Filter in the query builder

Open the cancer cell lines table and filter on **Disease → Label** is `Melanoma`. The driver compiles the filter to SPARQL, and the **Sex** column shows `Female` rather than the IRI `cello:Female`.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="./images/cellosaurus/melanoma-table-dark.webp">
  <img alt="Query builder table of melanoma cell lines with name, accession, sex, age and date" src="./images/cellosaurus/melanoma-table-light.webp">
</picture>

### 3. Follow two foreign keys in a Sankey

Count rows by **Sex → Label** and **Disease → Label**, keep six common cancers and the donors of known sex, and pick the Sankey visualization. Both labels come through the SHACL foreign keys, so the flows read "Male → Colon carcinoma" instead of two IRIs.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="./images/cellosaurus/sankey-dark.webp">
  <img alt="Sankey diagram of cancer cell lines flowing from donor sex to disease" src="./images/cellosaurus/sankey-light.webp">
</picture>

### 4. Group by year in a waterfall

Count rows by **Created** grouped by year and pick the Waterfall visualization: each step is the cell lines Cellosaurus added that year, and the last bar is the total. The driver groups the `xsd:date` values by year in SPARQL.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="./images/cellosaurus/waterfall-dark.webp">
  <img alt="Waterfall chart of cancer cell lines added to Cellosaurus each year, from 2012 to 2026" src="./images/cellosaurus/waterfall-light.webp">
</picture>

## :gear: How It Works

- **Sync.** Each `rdf:type` becomes a table and each property a column; the subject IRI becomes the table's `subject` primary key. The `auto` strategy discovers classes and properties by sampling the endpoint (configurable limits, 20 properties and 10000 sampled instances per class by default). The `shacl` strategy reads a SHACL document instead: node shapes become tables, `sh:property` becomes columns and `sh:class` becomes a foreign key. `explicit` takes the schema as JSON and `none` syncs nothing, for endpoints too large to sample. Sync lives in `database.clj`, `shacl.clj` and `templates.clj`.
- **Query builder.** Every visual question is compiled from Metabase's query language (MBQL) to SPARQL in `mbql.clj`: projection, filters, custom expressions, ordering, left joins, aggregations with date breakouts, and questions built on a saved question, which become a sub-`SELECT`. Foreign-key display values are `OPTIONAL` patterns, so a row without the link keeps an empty value. `Count` compiles to `COUNT(DISTINCT ?subject)`, so grouping by a multi-valued property counts entities, not fanned-out rows.
- **Types.** Result terms are mapped to Metabase base types per column and parsed per cell in `conversion.clj`; the table in [Automatic Type Conversion](#arrows_counterclockwise-automatic-type-conversion) lists the mapping.
- **Native questions.** A `{{tag}}` is rendered as a typed, escaped SPARQL term in `parameters.clj`. Every string literal goes through one escaper and every IRI through one `<iri>` helper (`uri.clj`), so a `"`, `\` or `>` in a filter value cannot break out of the query.

What does not compile yet is listed under [Limitations and Known Issues](#warning-limitations-and-known-issues).

## :arrows_counterclockwise: Automatic Type Conversion

Query-time mapping (every strategy). SHACL sync reads `sh:datatype` instead — see [SHACL → Metabase mapping](#shacl--metabase-mapping).

| XSD / RDF Datatype                                                 | Metabase Base Type | Notes                                                                |
|:-------------------------------------------------------------------|:-------------------|:---------------------------------------------------------------------|
| `xsd:integer`, `xsd:int`, `xsd:long`, `xsd:short`, `xsd:byte`      | Integer            | `42`, `-100`; values past the 64-bit range are kept whole             |
| `xsd:nonNegativeInteger`, `xsd:positiveInteger`, `xsd:nonPositiveInteger`, `xsd:negativeInteger`, `xsd:unsigned*` | Integer | `0`, `1`, `255`                               |
| `xsd:decimal`                                                      | Decimal            | `3.14`, kept exact (BigDecimal)                                       |
| `xsd:float`, `xsd:double`                                          | Float              | `2.718`; `INF` and `-INF` are the infinities                          |
| `xsd:boolean`                                                      | Boolean            | `true`, `false`, `1`, `0`; any other value is kept as its string      |
| `xsd:dateTime`                                                     | DateTime           | `2024-01-15T10:30:00Z`                                                |
| `xsd:date`                                                         | Date               | `2024-01-15`                                                          |
| `xsd:gYear`, `xsd:gYearMonth`, `xsd:gMonthDay`, `xsd:gDay`, `xsd:gMonth` | Text | `1990`, `--12-25`: partial dates Metabase cannot read as dates |
| `xsd:time`                                                         | Time               | `10:30:00`                                                            |
| URIs (e.g. the subject column)                                     | URL                | `http://dbpedia.org/resource/Berlin`                                  |
| Any other datatype (incl. `xsd:string`, `xsd:anyURI`, `xsd:dateTimeStamp`) | Text       | Value kept as its lexical string                                      |
| Untagged literals                                                  | Text               | `"Hello"`                                                             |
| Language-tagged literals                                           | Text               | `"Hello"@en` comes through as `Hello` (the tag is not part of the value) |

## :handshake: Compatibility

| Driver Version       | Metabase Version  | Notes                                            |
|:---------------------|:------------------|:-------------------------------------------------|
| **v0.0.20+**         | v0.64.x           | Built and tested against Metabase v0.64.6.2.     |
| **v0.0.11 – v0.0.19** | v0.61.x          | Built and tested against Metabase v0.61.2.       |
| **v0.0.10**          | v0.56.3 — v0.56.x | Requires `describe-database*` (added in 0.56.3). |
| **v0.0.1 – v0.0.9**  | < v0.56.3         | Uses legacy `describe-database`.                 |

Every pull request runs the integration tests on Oxigraph, Apache Jena Fuseki, Eclipse RDF4J and OpenLink Virtuoso, the versions pinned in `docker-compose.test.yml`.

> [!IMPORTANT]
> `v0.0.20` needs Metabase v0.64 (Java 25) and does not load on v0.61; stay on `v0.0.19` until you upgrade Metabase.
>
> Upgrading from `v0.0.10` or earlier renames the synthetic primary-key column from `id` to `subject` and shortens class/property names whose URI starts with the **Default Graph** URI. After dropping the new jar in, **re-sync each database** so the renamed metadata lands cleanly.

## :wrench: Configuration

| Field                                 | Required | Description                                                                                                                                                                                                                                              | Example/Options                     |
|:--------------------------------------|:--------:|:---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|:------------------------------------|
| SPARQL Endpoint                       |    ✅    | SPARQL endpoint URL. Redirects are not followed (they would carry the credentials to another host): use the final address. Opening the connection waits at most 10 seconds. While a query runs, each read from the endpoint waits at most Metabase's query timeout (`MB_DB_QUERY_TIMEOUT_MINUTES`, 20 minutes by default). When the query timeout runs out, or the query is cancelled in Metabase, the connection is closed, though the endpoint may keep running the query. The connection test fails after Metabase's connection timeout (`MB_DB_CONNECTION_TIMEOUT_MS`, 10 seconds by default), while its requests keep running in the background, each read waiting at most 30 seconds. | `https://dbpedia.org/sparql`        |
| Ignore SSL Certificate Errors         |    ❌    | Skip TLS/SSL certificate validation. Anyone on the network path can then pose as the endpoint and read the username, password or token sent to it: use it only for testing. | `false`                             |
| Authentication                        |    ❌    | How to authenticate to the endpoint. `basic` reveals **Username** / **Password** (sent as HTTP Basic). `bearer` reveals **Bearer Token** (sent as `Authorization: Bearer <token>` — paste a static JWT or API key issued for this Metabase instance). Over an `http://` endpoint the credentials travel in clear text: use `https://`. | `none` / `basic` / `bearer`         |
| Default Graph URI                     |    ❌    | Default graph URI **and** implicit base prefix. RDF classes and properties whose URI starts with this value are shortened in the Metabase UI — `http://dbpedia.org/ontology/Person` becomes `Person`. The full URI is reconstructed automatically at query time. | `http://dbpedia.org/ontology/`      |
| Default Language                      |    ❌    | BCP-47 language tag. When set, queries against `rdf:langString` columns are filtered to this language (untagged literals are still kept), and SHACL `sh:name` / `sh:description` literals are picked using this language first.                          | `nl`, `en`                          |
| Namespace Prefixes                    |    ❌    | One `prefix=uri` per line. Classes and properties under a listed namespace sync as `prefix__localName` (e.g. `foaf__name`). **Re-sync after changing it** — until then, previously synced prefixed fields query the wrong URIs. | `foaf=http://xmlns.com/foaf/0.1/`   |
| Hide URIs outside known namespaces    |    ❌    | When enabled, RDF classes and properties whose URI does **not** start with the Default Graph URI or a configured Namespace Prefix are skipped during sync (less clutter when external vocabularies are sampled). | `false`                             |
| Metadata Sync Strategy (Advanced)     |    ❌    | How the driver discovers tables/fields.                                                                                                                                                                                                                  | `auto` / `none` / `explicit` / `shacl` |
| Schema Configuration (Advanced)       |    ❌    | JSON schema. Visible when strategy is `explicit`.                                                                                                                                                                                                        | See JSON example below              |
| SHACL Document (Advanced)             |    ❌    | SHACL document in Turtle, pasted into the form. Visible when strategy is `shacl`. Takes precedence over SHACL URL. There is no URL to resolve relative IRIs against: use absolute IRIs or an `@base` directive. | Turtle text                         |
| SHACL URL (Advanced)                  |    ❌    | URL serving a SHACL document in Turtle. Visible when strategy is `shacl`. Fetched on every sync when SHACL Document is blank. HTTPS is recommended; plain HTTP is allowed for local testing. Redirects are followed up to 5 times; a public URL cannot redirect to a loopback, private or link-local address. | `https://example.org/schema.ttl`    |
| SHACL Connect / Read Timeout, Max Document Size (Advanced) | ❌ | Limits for fetching the SHACL document. Visible when strategy is `shacl`. The read timeout also bounds the whole body once the response arrives (up to about twice that), and the size is checked while downloading. A blank, malformed, zero, negative or out-of-range value uses the default. | `10` s / `30` s / `10` MB (defaults) |

> [!WARNING]
> Because the Default Graph URI is also sent as `default-graph-uri`, it must name a graph the endpoint actually holds (or one the endpoint ignores). On DBpedia, for example, `http://dbpedia.org` is the real graph; `http://dbpedia.org/ontology/` gives shorter names but may return empty results.

**Metadata Sync Strategy options:**

- **`auto`** (default): Sample the endpoint with SPARQL queries to discover classes and properties.
  - **Class Discovery Limit**: Maximum number of RDF classes (tables) to discover (default: 100)
  - **Property Discovery Limit**: Maximum number of properties (fields) per class (default: 20)
  - **Discovery Sample Size**: Number of instances to sample when discovering properties (default: 10000)
- **`none`**: Skip metadata sync entirely (useful for very large datasets where discovery is slow).
- **`explicit`**: Use a manually defined JSON schema (see example below).
- **`shacl`**: Use a SHACL document, pasted or fetched from a URL, as the schema. See [SHACL Schema Sync](#shacl-schema-sync) below — this is the recommended path when you control the ontology.

### Default Graph URI as Implicit Base Prefix

The **Default Graph URI** doubles as the implicit base prefix for the database. When it is set, classes and properties under that namespace are shortened to their local name everywhere in the UI:

| Default Graph URI               | Full URI                                          | Shown as       |
|:--------------------------------|:--------------------------------------------------|:---------------|
| `http://dbpedia.org/ontology/`  | `http://dbpedia.org/ontology/Person`              | `Person`       |
| `http://dbpedia.org/ontology/`  | `http://dbpedia.org/ontology/birthPlace`          | `birthPlace`   |
| `http://dbpedia.org/ontology/`  | `http://www.w3.org/1999/02/22-rdf-syntax-ns#type` | *(unchanged — foreign URI)* |
| `http://dbpedia.org/ontology/`  | `http://dbpedia.org/ontology/subject`             | *(unchanged — `subject` is the key column)* |

This mirrors RDF/Turtle "base IRI" semantics: only URIs *under* the configured base get shortened. Foreign-namespace URIs always keep their full form so you can tell them apart. A property whose short name would be `subject`, in any case, keeps its full URI too, apart from the synthetic `subject` key; on a database synced with an earlier driver version it appears as a new column after a re-sync. Enable **Hide URIs outside known namespaces** to drop them from sync entirely. To shorten URIs from other namespaces too, list them under **Namespace Prefixes**.

### Language Handling

If a property is declared as `sh:datatype rdf:langString` in a SHACL document (so the driver knows it is language-tagged) **and** a **Default Language** is configured, the pattern that reads that property filters its values:

```sparql
OPTIONAL { ?subject <property> ?var . FILTER(LANGMATCHES(LANG(?var), "nl") || LANG(?var) = "") }
```

This keeps each value to the configured language, its regional variants such as `nl-BE`, and untagged literals, and avoids the row fan-out that multilingual datasets otherwise produce. An entity without a value in that language keeps its row, with the value empty. Leaving **Default Language** blank disables this entirely.

Equality filters on text compare the text itself: filtering a label on `Paris` matches `"Paris"@en` and typed literals such as `"Paris"^^xsd:anyURI`, which a plain SPARQL `=` does not.

### Native Query Parameters

Native SPARQL questions can use Metabase's `{{tag}}` template parameters. The driver renders each parameter value as a syntactically valid SPARQL term:

| Parameter value                           | Rendered as                  |
|:------------------------------------------|:-----------------------------|
| Text — `Alice`                            | `"Alice"` (quoted, escaped)  |
| IRI-shaped (`http://`, `https://`, `urn:`) — `https://data.example/Item` | `<https://data.example/Item>` (IRI) |
| Number — `25`                             | `25` (bare literal)          |
| Boolean — `true`                          | `true` (bare literal)        |
| Date — `2024-01-15`                       | `"2024-01-15"^^xsd:date` (`xsd:dateTime` when a time is given) |
| Date range                                | `"2024-01-01/2024-01-31"` (quoted string) |
| Multi-value — `[A B C]`                   | `"A", "B", "C"` (each value rendered as above) — wrap with `IN(...)` |
| No value, inside `[[ … ]]`                | the whole `[[ … ]]` clause is dropped |
| No value, anywhere else                   | `{{tag}}` left as written + warning logged (so a tag in a `#` comment is harmless) |

Whitespace inside `{{ tag }}` is tolerated. In a question that has variables, `{{` always starts a tag, so write nested groups with a space: `{ { … } UNION { … } }`. Embedded `"`, `\`, newlines, carriage returns and tabs in values are escaped; characters that cannot appear inside `<...>` are percent-encoded in IRIs. Never write a tag inside quotes: text and date values bring their own. A tag written right inside quotes (`'{{ name }}'`, `"{{ name }}"`) fails with an error when its rendered value contains a quote, as text and date values do, because the value could close them and rewrite the query; a tag further inside a string (`"Hello {{ name }}"`) is not detected. **Field Filters**, **Referenced Card Queries**, **Referenced Query Snippets**, and **Referenced Tables** are SQL-shaped template tag types and are not rendered to SPARQL — a question that uses one fails with an error naming the unsupported variable type.

Example:

```sparql
SELECT ?label WHERE {
  ?s a {{ class }} ;
     rdfs:label ?label .
  FILTER (LANG(?label) = {{ lang }})
}
LIMIT {{ n }}
```

With parameters `class = https://data.example/Item`, `lang = nl`, `n = 100`, the driver emits:

```sparql
SELECT ?label WHERE {
  ?s a <https://data.example/Item> ;
     rdfs:label ?label .
  FILTER (LANG(?label) = "nl")
}
LIMIT 100
```

### Explicit Schema Configuration Example (DBpedia)

If you choose **Explicit** as the Metadata Sync Strategy, you can use the following JSON to define tables for DBpedia:

```json
{
  "tables": [
    {
      "name": "http://dbpedia.org/ontology/Person",
      "description": "Person",
      "fields": [
        "http://www.w3.org/2000/01/rdf-schema#label",
        "http://dbpedia.org/ontology/birthDate",
        "http://dbpedia.org/ontology/birthPlace",
        "http://xmlns.com/foaf/0.1/name"
      ]
    },
    {
      "name": "http://dbpedia.org/ontology/City",
      "description": "City",
      "fields": [
        "http://www.w3.org/2000/01/rdf-schema#label",
        "http://dbpedia.org/ontology/populationTotal",
        "http://dbpedia.org/ontology/country",
        "http://dbpedia.org/ontology/abstract"
      ]
    }
  ]
}
```

The schema is a JSON object with a `tables` key, which is an array of table objects. Each table object has:

- `name` (required): URI of the RDF class
- `description` (optional): Human-readable description of the table
- `fields` (required): Array of property URIs to include as columns

**JSON Schema for validation:**

```json
{
  "$schema": "http://json-schema.org/draft-07/schema#",
  "type": "object",
  "properties": {
    "tables": {
      "type": "array",
      "items": {
        "type": "object",
        "properties": {
          "name": {
            "type": "string",
            "description": "URI of the RDF class"
          },
          "description": {
            "type": "string",
            "description": "Human-readable description of the table"
          },
          "fields": {
            "type": "array",
            "items": {
              "type": "string",
              "description": "URI of the property"
            },
            "minItems": 1
          }
        },
        "required": ["name", "fields"]
      },
      "minItems": 1
    }
  },
  "required": ["tables"]
}
```

<a id="shacl-schema-sync"></a>

## :scroll: SHACL Schema Sync

When you control the ontology behind your SPARQL endpoint, **SHACL** is the cleanest way to tell Metabase about the schema. The driver reads a SHACL document at sync time (pasted into the connection form or fetched over HTTP), parses the shapes, and uses them as the single source of truth for tables, columns, types, and foreign-key relationships — no sampling queries, no JSON to maintain.

To enable it:

1. Set **Metadata Sync Strategy** to `shacl` (under Advanced).
2. Provide the document: paste it into **SHACL Document**, or fill in **SHACL URL** with the URL of a Turtle document the Metabase container can reach (HTTPS recommended; plain HTTP is allowed for local testing). When both are set, the pasted document wins. A pasted document has no URL to resolve relative IRIs against, so use absolute IRIs or an `@base` directive; the connection test parses it and reports syntax errors right away.
3. (Optional) Set **Default Language** so multilingual `sh:name` / `sh:description` labels resolve to the right language.

The driver re-reads the SHACL on every sync (re-fetching it when it comes from a URL). The parsed result is cached for 30 seconds (per document or URL, Default Language and, for a URL, the SHACL fetch limits), so the many lookups within one sync reuse a single fetch.

### SHACL → Metabase mapping

| SHACL construct                                            | Metabase result                                                                                                              |
|:-----------------------------------------------------------|:-----------------------------------------------------------------------------------------------------------------------------|
| `sh:NodeShape` with `sh:targetClass C`                     | One **table**. `:name` is the short form of `C`: the rest of `C` after the Default Graph, `prefix__local` under a configured Namespace Prefix, or the full URI otherwise. A shape with several `sh:targetClass` gives one table per class, each with the shape's columns. |
| Two `sh:NodeShape`s with the same `sh:targetClass`         | **Merged** into one table with the columns of both. If both define the same `sh:path`, or both have an `sh:description`, the shape that comes later in the document wins. A shape's place in the document is that of its first `a sh:NodeShape` or `sh:targetClass` statement. |
| `sh:property [ sh:path P … ]`                              | One **column** on the parent table. `:name` is the short form of `P` (or the full URI for foreign predicates).               |
| `sh:datatype xsd:string` *(or normalizedString, token, language, anyURI)* | `:base-type :type/Text`. `xsd:anyURI` also gets `:semantic-type :type/URL`.                                |
| `sh:datatype xsd:integer` *(and the unsigned/long/short/byte/nonNegative/positive/nonPositive/negative variants)* | `:type/Integer`.                                                                          |
| `sh:datatype xsd:decimal`                                  | `:type/Decimal`.                                                                                                              |
| `sh:datatype xsd:float` / `xsd:double`                     | `:type/Float`.                                                                                                                |
| `sh:datatype xsd:boolean`                                  | `:type/Boolean`.                                                                                                              |
| `sh:datatype xsd:date`                                     | `:type/Date`.                                                                                                                 |
| `sh:datatype xsd:dateTime` / `xsd:dateTimeStamp`           | `:type/DateTimeWithTZ`.                                                                                                       |
| `sh:datatype xsd:time`                                     | `:type/Time`.                                                                                                                 |
| `sh:datatype rdf:langString`                               | `:base-type :type/Text` **and** `:database-type "langString"` — triggers the LANG filter described above when a Default Language is set. |
| `sh:class C2` *(without `sh:datatype`)*                    | `:base-type :type/Text`, `:semantic-type :type/FK`. A `describe-fks` row is emitted pointing at `C2.subject` so Metabase wires the foreign-key relationship automatically. |
| `sh:name "…"` / `sh:description "…"`                       | Combined into the field's description. When multiple language-tagged literals exist, the **Default Language** wins, then untagged, then any. |
| `sh:minCount n` *(n ≥ 1)*                                  | `:database-required true` — marks the column as required.                                                                     |
| `sh:order n`                                               | Drives the column order in Metabase (ascending). Columns without `sh:order` sort to the end.                                  |
| `sh:node OtherShape`                                       | **Inheritance.** Properties from `OtherShape` are merged into this shape (transitively). If both shapes define the same `sh:path`, the *child* wins. Details in [Inheritance](#inheritance-via-shnode). |

A property of every table is added automatically:

- **`subject`** (`pk?`, `database-type: uri`) — the synthetic primary key holding the RDF subject URI of each row. It maps to the SPARQL `?subject` variable in every compiled query.

### The `sban:` vocabulary

The driver reads SBAN, SHACL annotations for BI tools ([`docs/ns.ttl`](docs/ns.ttl)). Add its namespace to your SHACL prefixes:

```turtle
@prefix sban: <https://w3id.org/sban/ns#> .
```

The driver understands three predicates from this namespace. On a PropertyShape, [DASH](https://datashapes.org/dash)'s `dash:hidden true` (`@prefix dash: <http://datashapes.org/dash#> .`) also hides the column, unless the shape sets `sban:hide`, which wins: `dash:hidden true ; sban:hide false` keeps the column.

| Predicate                       | Where             | Effect                                                                                                                                                   |
|:--------------------------------|:------------------|:---------------------------------------------------------------------------------------------------------------------------------------------------------|
| `sban:hide true`            | NodeShape *or* PropertyShape | Skip the shape (table) or the property (column) entirely during sync.                                                                                  |
| `sban:semanticType "type/URL"` | PropertyShape | Override Metabase's semantic type. Accepts any Metabase semantic or relation type, with its `type/` prefix (`type/URL`, `type/Category`, `type/Email`, `type/FK`, …). Any other value, such as `Category` or the data type `type/Integer`, is ignored with a warning in the log, and the column keeps its default: `type/FK` with `sh:class`, `type/URL` with `xsd:anyURI`, otherwise none. |
| `sban:displayValueProperty <P>` | PropertyShape (on a FK property, i.e. one that also has `sh:class`) | Marks the property on the target shape that should display as the FK's human-readable label. After every metadata sync the driver writes (and idempotently updates) the matching external-remap `Dimension` row, so Metabase automatically renders the human label without any click-through in the column-settings panel. |

#### `sban:displayValueProperty` — picking the human-readable label

`sban:displayValueProperty` answers one question: *when a row points at a related entity via a foreign key, which property of the target should Metabase show instead of the raw URI?*

It belongs on the **FK property** (the one with `sh:class`), and its value is the URI of a property defined on the **target shape**. It is not a magic keyword — it's just a regular property URI that exists on the target class.

Example. A `Person` has a `birthPlace` foreign key pointing at `Place`. We want Metabase to display the place's `rdfs:label` (e.g. "Brussels") instead of the raw IRI (`http://dbpedia.org/resource/Brussels`):

```turtle
dbo:PlaceShape a sh:NodeShape ;
  sh:targetClass dbo:Place ;
  sh:property [ sh:path     rdfs:label ;
                sh:datatype rdf:langString ;
                sh:name     "label"@nl, "label"@en ;
                sh:order    1 ] ;
  sh:property [ sh:path     dbo:populationTotal ;
                sh:datatype xsd:integer ;
                sh:order    2 ] .

dbo:PersonShape a sh:NodeShape ;
  sh:targetClass dbo:Person ;
  sh:property [ sh:path  dbo:birthPlace ;
                sh:class dbo:Place ;
                sban:displayValueProperty rdfs:label ] .   # ← points at Place.label
```

Read the FK property out loud: *"`birthPlace` is a foreign key to `Place`. When you display a value, show `rdfs:label`."* The driver writes a `Dimension` row at sync time so Metabase renders `?birthPlace` as the joined `?Place__via__birthPlace__label` value, no manual click in the column-settings panel. The displayed column is headed with the FK column's display name, so a rename in **Admin → Table Metadata** shows up after the next sync.

##### What can go in `sban:displayValueProperty`?

**Any property URI defined on the FK target shape** (or one inherited via `sh:node`). `rdfs:label` is just the most common choice; pick whatever your ontology actually uses for the human-readable form:

| Property                     | When it fits                                                                                                                       |
|:-----------------------------|:-----------------------------------------------------------------------------------------------------------------------------------|
| `rdfs:label`                 | Generic human-readable label (DBpedia-style ontologies).                                                                           |
| `skos:prefLabel`             | SKOS-based vocabularies (thesauri, controlled lists).                                                                              |
| `dc:title` / `dcterms:title` | Bibliographic / document-oriented data.                                                                                            |
| `foaf:name`                  | People / agents.                                                                                                                   |
| `schema:name`                | schema.org data.                                                                                                                   |
| any custom IRI               | Whatever property holds the human-readable form in your data — e.g. `ex:value` for a code-table value, `ex:displayName`, `ex:title`. |

**Two practical requirements:**

1. The property you name must be declared on the target NodeShape (directly, or via `sh:node` inheritance). If the driver can't find a synced field by that name on the target table, no `Dimension` row is written — the next sync resolves it once the field appears.
2. The target property must actually carry triples on the linked instances. If it's declared but empty in the data, the display column will simply come back blank.

**Note on `langString` targets.** When the display property is `rdf:langString` and a **Default Language** is configured, the language filter sits inside the pattern that reads the label, so labels resolve to that language, and an entity without one shows an empty label. It does not apply yet when the question's source is a saved question or a summarized stage.

### Foreign Keys

A property with `sh:class C2` automatically becomes a foreign key. The driver:

1. Emits the column with `:semantic-type :type/FK`.
2. Returns a `describe-fks` row of the form `{fk-table: A, fk-column: P, pk-table: C2, pk-column: subject}`.

Metabase resolves the relationship the same way it would for any SQL FK, so Query Builder picks it up for joins, breakouts, and value lookups. Multi-valued FKs (the same subject linking to several target URIs) are handled naturally — SPARQL OPTIONAL fans them out into one row per target.

### Inheritance via `sh:node`

`sh:node` is used as the inheritance edge. Given:

```turtle
dbo:AgentShape     a sh:NodeShape ; sh:targetClass dbo:Agent .
dbo:PersonShape    a sh:NodeShape ; sh:targetClass dbo:Person    ; sh:node dbo:AgentShape .
dbo:ScientistShape a sh:NodeShape ; sh:targetClass dbo:Scientist ; sh:node dbo:PersonShape .
```

`ScientistShape` ends up with **all** properties from `PersonShape` and `AgentShape`, plus its own. If the child redefines a `sh:path` that a parent already defined, the child's declaration wins (different `sh:description`, different `sh:minCount`, etc.). Cycles are broken with a visited set. `sh:node` references that don't resolve to another visible NodeShape with its own `sh:targetClass` (e.g. an abstract parent shape without `sh:targetClass`, a shape flagged `sban:hide`, or the class IRI itself) are silently ignored — their properties are **not** inherited. A parent NodeShape needs an IRI (not a blank node) so `sh:node` can reference it.

### Worked example

```turtle
@prefix sh:       <http://www.w3.org/ns/shacl#> .
@prefix xsd:      <http://www.w3.org/2001/XMLSchema#> .
@prefix rdf:      <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
@prefix rdfs:     <http://www.w3.org/2000/01/rdf-schema#> .
@prefix sban:     <https://w3id.org/sban/ns#> .
@prefix dbo:      <http://dbpedia.org/ontology/> .

dbo:AgentShape a sh:NodeShape ;
  sh:targetClass dbo:Agent ;
  sh:property [ sh:path dbo:wikiPageID ;
                sh:datatype xsd:string ;
                sh:minCount 1 ;
                sh:maxCount 1 ;
                sh:order 1 ;
                sh:name "wikiPageID"@nl, "wikiPageID"@en ;
                sh:description "Wikipedia-pagina-ID"@nl, "Wikipedia page ID"@en ] .

dbo:PlaceShape a sh:NodeShape ;
  sh:targetClass dbo:Place ;
  sh:property [ sh:path     rdfs:label ;
                sh:datatype rdf:langString ;
                sh:name     "label"@nl, "label"@en ;
                sh:order    1 ] ;
  sh:property [ sh:path     dbo:populationTotal ;
                sh:datatype xsd:integer ;
                sh:order    2 ] .

dbo:PersonShape a sh:NodeShape ;
  sh:targetClass dbo:Person ;
  sh:node        dbo:AgentShape ;
  sh:property [ sh:path dbo:birthName ;
                sh:datatype rdf:langString ;
                sh:name "Naam"@nl, "Name"@en ;
                sh:order 2 ] ;
  sh:property [ sh:path  dbo:birthPlace ;
                sh:class dbo:Place ;
                sban:displayValueProperty rdfs:label ;   # ← Place.label, declared in PlaceShape above
                sh:order 3 ] ;
  sh:property [ sh:path dbo:wikiPageRevisionID ;
                sh:datatype xsd:anyURI ;
                sban:hide true ] .
```

With **Default Graph URI** = `http://dbpedia.org/ontology/` and **Default Language** = `nl`, this produces:

- A table **Place** with columns `subject`, `label`, `populationTotal`.
- A table **Person** with columns `subject`, `wikiPageID` (inherited from Agent), `birthName`, `birthPlace`.
- `birthName` is `langString`, so the pattern that reads it gets `FILTER(LANGMATCHES(LANG(?birthName), "nl") || LANG(?birthName) = "")`.
- `birthPlace` is marked **Foreign Key** pointing to `Place.subject`. After sync the driver writes a `Dimension` row pairing `Person.birthPlace` → `Place.label`, so the FK column renders as the place's Dutch label automatically — no manual "Display values" click in the column-settings panel.
- `wikiPageRevisionID` is absent (`sban:hide`).
- The synced Dutch description ("Wikipedia-pagina-ID") is preferred over the English one.

## :triangular_ruler: Custom Columns (Expressions)

The driver compiles a useful subset of Metabase **custom expressions** ("Custom column" in the notebook editor, and the expression editor) into SPARQL. Each expression becomes a `BIND(... AS ?name)` in the compiled query; fields referenced only inside an expression still get their triples (including across implicit joins).

**Supported functions**

| Category | Functions | Compiles to |
|:---------|:----------|:------------|
| Arithmetic | `+` `-` `*` `/`, `abs`, `ceil`, `floor`, `round` | infix / `ABS` `CEIL` `FLOOR` `ROUND`; `/` always divides as decimals (`30 / 7` is `4.29`, not `4`), and a zero divisor gives an empty value |
| Text | `concat`, `substring`, `length`, `lower`, `upper`, `trim`, `ltrim`, `rtrim`, `replace` | `CONCAT`, `SUBSTR`, `STRLEN`, `LCASE`, `UCASE`, `REPLACE` |
| Regex | `regexextract` (literal pattern only) | first match via `REPLACE`; null when the pattern does not match |
| Conditional | `coalesce`, `case` | `COALESCE`, nested `IF`; `case` conditions accept the same operators as filters |
| Casts | `float`, `integer`, `text` | `xsd:double`, `xsd:integer` (rounded, like Metabase), `STR` |

> **Note:** The expression editor marks functions that need a feature the driver lacks (advanced math such as `sqrt` or `power`, `offset`) as unsupported. Other functions outside the subset above, such as most date/time functions, raise a clear **"Unsupported expression function"** error instead of silently producing a wrong query. If you hit one you need, open an issue.

Each custom column becomes a SPARQL variable named after it: characters a SPARQL variable name cannot hold (spaces, punctuation, `-`) and characters outside the Basic Multilingual Plane become `_`, a name starting with a digit gets a leading `_`, and other letters outside ASCII are kept. Two columns that end up with the same variable (for example a `my-col` property and a `my col` custom column) fail with a "Rename the custom column" error.

Example — extract a number from a string and treat it numerically:

```text
float(regexextract([code], "[0-9]+"))
```

## :warning: Limitations and Known Issues

- **Query forms**: Native questions can be `SELECT` or `ASK`. `CONSTRUCT` and `DESCRIBE` return a graph, not a table, and fail with an error saying so.
- **Aggregations**: Basic aggregations in Query Builder's "Summarize" are supported — **Count**, **Count distinct**, **Sum**, **Average**, **Minimum**, **Maximum** — with an optional group-by (breakout). Sum, Average, Minimum and Maximum skip rows without the value, as SQL does, on every engine, and a group with no value at all, or a query with no rows, comes back empty. Minimum and Maximum read each column in a subquery of its own, which makes those queries slower than the other aggregations. Minimum and Maximum of a column declared `rdf:langString` in SHACL compare the text without the language tag. When the question's source is a saved question or a summarized stage, and in columns not declared so, they still compare the tagged values: engines disagree on their order, and Virtuoso can leave one of the two empty. `Count` compiles to `COUNT(DISTINCT ?subject)`, so grouping by a multi-valued property counts *entities* per group rather than fanned-out solution rows. A date group-by can use year, quarter, month, day, hour or minute, or month of year, quarter of year, day of month, hour of day or minute of hour; each value is bucketed in the timezone it is written in. Week and day-of-week / day-of-year groupings have no SPARQL 1.1 function and fail with a "not supported" error. Cumulative sum/count work (Metabase accumulates the grouped rows), and so does filtering on an aggregation (it becomes an outer stage). Standard deviation, median/percentiles and expression aggregations (`count-where`, `sum-where`, `share`, …) are not supported and fail with an error.
- **Joins**: Implicit foreign-key joins (the "Display values" remap on a FK column) are emitted as `OPTIONAL` patterns that repeat the FK path from the row, so a row without the FK keeps an empty display value. A grouped question reads its rows in a sub-`SELECT` and groups them outside it: Virtuoso otherwise splits the groups of a FK whose table the question also reads, such as its display value. Multi-hop chains (e.g. `Item → Provider → Owner → owner_name`) are supported, and so is the display value of a FK column inside an explicit left join. A column reached through a field that is not a foreign key fails with an error. Explicit inner/right/full joins from Query Builder are not supported — only `:left-join` is enabled. An explicit join must be on one condition, a column equal to the joined table's subject (for example `worksFor = Company.subject`); any other condition fails with an error. Joining a saved question, a model or a summarized or filtered query fails with an error too, and so does grouping or aggregating by a column of a join added on top of a saved question or model. A join that starts from a column of another join (a chained join, such as `Person → Company → City`) works when the question starts from a table, and so does a column reached through a foreign key of a joined table; on top of a saved question, a model or a summarized query both fail with an error when the join is added there (a foreign key the source itself returns, even from a join inside it, works).
- **Saved cards / models as a source**: When a saved card or model is used as the source of another question, the inner query is compiled as a SPARQL sub-`SELECT` and the outer stage's FK display-value remaps wrap it. The outer stage can add its own filter, breakout or aggregation (e.g. drilling into a count). A saved **native** question works as a source too ("Explore results", a model, a pin map in tiles): its SPARQL becomes the sub-`SELECT` and its `PREFIX` / `BASE` lines move to the top of the query. It must be a `SELECT`: Metabase still lists an `ASK` or `CONSTRUCT` question as a source, and using it fails with an error. Metabase hides a native question with a variable ending in `_<number>` (such as `?address_2`) from the sources, taking it for a renamed duplicate column. A later step drops the sort of the step it builds on, since SPARQL does not keep a sub-`SELECT`'s order: sort again in the last step.
- **Auto-mode language tagging**: The Default Language filter only fires for columns whose `rdf:langString` datatype was declared in SHACL. The `auto` sync strategy can't see datatypes by sampling alone, so multilingual fan-out can still happen there.
- **Performance**: Fetching large result sets or performing metadata discovery on extensive endpoints can be resource-intensive. Use **Configurable Limits** (Class/Property/Sample Size) in `auto`, or move to `shacl` / `explicit` / `none` for control.
- **Virtuoso (DBpedia)**:
  - Virtuoso refuses a sorted query whose `LIMIT` is above its `MaxSortedTopRows` setting (10000 by default, 40000 on DBpedia) with error SR353. Metabase sends a row limit with every query-builder question that does not summarize: 2000 for a table shown on screen and 1048575 for exports and subscriptions. A summarized question carries only a `LIMIT` the user sets, and fails the same way when that limit is above the setting. So exporting or subscribing to a sorted question that does not summarize fails there, and on a Virtuoso with a lower setting such a question can fail on screen too.
  - Virtuoso 8, the version DBpedia runs, drops rows for `NOT (… AND …)` when one side has no value, where SQL keeps the row if the other side is false.
- **Filter Support**: Basic filtering works in Query Builder (comparisons, `between`, `contains` / `starts-with` / `ends-with`, empty / not empty, `and` / `or` / `not`, and date filters such as "Previous 30 days" or "Between two dates", resolved in the results timezone and compared as typed `xsd:date` / `xsd:dateTime` literals, for values with or without a timezone; date filters need a SHACL `xsd:date` / `xsd:dateTime` column whose values match that datatype). "Is not" and "does not contain" keep the rows that have no value, as on SQL databases. Date filters that need a grouped unit (e.g. "Exclude months") are not supported. Custom-expression functions in filters (e.g. `lower()`, `integer()`) and other operators are not translated: the query fails with a "not supported" error instead of running without the filter.
- **Authentication**: HTTP Basic (username/password) and Bearer token (`Authorization: Bearer <token>`) are supported via the **Authentication** field. The bearer token is static — paste a long-lived JWT or API key that the SPARQL endpoint accepts. Per-user / per-session token forwarding (e.g. propagating the signed-in user's Google or OIDC `id_token`) is **not** supported: Metabase discards the upstream OIDC tokens after creating its own session, so they are not reachable from the driver. OAuth client-credentials refresh and Metabase's `auth-provider` framework (enterprise) are not wired in yet.

## :building_construction: Build Locally From Source

### Prerequisites

- Git
- Clojure CLI tools
- Java Development Kit (JDK) 25

Run `make check-deps` to check that Git and the Clojure CLI are installed. It does not check the JDK version: `java -version` must report 25 or later.

### Building the Driver JAR

1. Clone this repository:

   ```bash
   git clone https://github.com/jhisse/metabase-sparql-driver.git
   cd metabase-sparql-driver
   ```

2. Initialize the Metabase submodule:

   ```bash
   make init-metabase
   ```

3. Build the driver:

   ```bash
   make build
   ```

4. The compiled driver will be available at:

   ```text
   target/sparql.metabase-driver.jar
   ```

### Other make targets

- `make docker-build-driver`: build the jar inside Docker, without a local JDK or Clojure
- `make docker-build`: build a Metabase image with the driver in `/plugins/`, the same image the CI publishes to `ghcr.io`
- `make lint`, `make splint`, `make coverage`, `make smoke`, `make build`, `make e2e`: the checks the CI runs (`make coverage` runs the unit tests); `make help` lists the rest
- `make smoke SPARQL_ENGINE=fuseki` (or `rdf4j`, `virtuoso`): the integration tests on Apache Jena Fuseki (or Eclipse RDF4J, OpenLink Virtuoso) instead of Oxigraph

## :test_tube: Try It Locally

`make demo` starts Metabase with your locally built driver and an Oxigraph endpoint seeded with the smoke fixture (`test/resources/fixtures/`). Metabase comes already set up with two databases, `SPARQL auto` (auto sync) and `SPARQL SHACL` (SHACL sync, with FK display-value remapping):

```bash
make build   # the demo mounts target/sparql.metabase-driver.jar
make demo    # idempotent; the first start takes a minute or two
```

Open <http://localhost:3000> and log in as `admin@example.org` / `Sparql-demo-2026`. After changing the driver, run `make build && make demo-down && make demo` (a plain container restart keeps loading the old jar). Stop with `make demo-down`.

Requires Docker (Compose v2), curl and python3. The login and database ids are written to `target/demo/env.json` for scripts and tests. `make e2e` runs the Metabase API tests (`metabase_api_test.clj`) against this environment.

## :bug: Run With Debug Logs

To see every SPARQL query the driver sends, plus sync and type-conversion details, run a `metabase.jar` from the repository root with the bundled `log4j2.xml`:

```bash
java --add-opens java.base/java.nio=ALL-UNNAMED -Dlog4j.configurationFile=file:./log4j2.xml -jar metabase.jar
```

## :wave: Contributing

Found a bug? Open an issue. Want to contribute code? Read [CONTRIBUTING.md](CONTRIBUTING.md) first — it covers PR scope and size, branching, the pre-PR checklist, and what is not accepted in contributor PRs. Small, focused PRs are reviewed quickly.

## :page_facing_up: License

This driver is licensed under the AGPLv3 license. See the [LICENSE](LICENSE) file for details.
