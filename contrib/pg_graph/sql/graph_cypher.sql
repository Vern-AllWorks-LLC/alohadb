--
-- pg_graph: read-only OpenCypher subset (graph_cypher / graph_cypher_sql)
--
CREATE EXTENSION IF NOT EXISTS pg_graph;
SET timezone = 'UTC';

CREATE SEQUENCE cy_ids;
CREATE TABLE cy_person (id bigint PRIMARY KEY DEFAULT nextval('cy_ids'),
                        name text NOT NULL, age int, city text);
CREATE TABLE cy_company (id bigint PRIMARY KEY DEFAULT nextval('cy_ids'),
                         name text NOT NULL, founded int);
CREATE TABLE cy_knows (src bigint, dst bigint, since int,
                       vf timestamptz, vt timestamptz);
CREATE TABLE cy_works (person bigint, company bigint, role text);
CREATE TABLE cy_friend (a bigint, b bigint);

INSERT INTO cy_person (id, name, age, city) VALUES
    (1, 'Alice', 34, 'Berlin'),
    (2, 'Bob',   28, 'Paris'),
    (3, 'Carol', 45, 'Berlin'),
    (4, 'Dave',  NULL, 'Rome'),
    (5, 'Eve',   22, NULL);
INSERT INTO cy_company (id, name, founded) VALUES
    (10, 'Acme', 1990),
    (11, 'Globex', 2005);
INSERT INTO cy_knows VALUES
    (1, 2, 2010, '2020-01-01', NULL),
    (2, 3, 2012, '2020-01-01', '2023-01-01'),
    (3, 4, 2015, '2022-06-01', NULL),
    (4, 1, 2018, NULL, NULL),
    (1, 3, 2019, '2024-01-01', NULL);
INSERT INTO cy_works VALUES (1, 10, 'CTO'), (2, 10, 'Engineer'), (3, 11, 'CEO');
INSERT INTO cy_friend VALUES (5, 1);

SELECT graph_create('cy');
SELECT graph_add_vertex_label('cy', 'Person', 'cy_person');
SELECT graph_add_vertex_label('cy', 'Company', 'cy_company');
SELECT graph_add_edge_label('cy', 'KNOWS', 'cy_knows', 'src', 'Person', 'dst', 'Person',
                            valid_from_column => 'vf', valid_to_column => 'vt');
SELECT graph_add_edge_label('cy', 'WORKS_AT', 'cy_works', 'person', 'Person', 'company', 'Company');
SELECT graph_add_edge_label('cy', 'FRIEND', 'cy_friend', 'a', 'Person', 'b', 'Person',
                            directed => false, enforce => false);

-- ---------------- basic MATCH / RETURN ----------------
SELECT * FROM graph_cypher('cy', 'MATCH (p:Person) RETURN p.name AS name ORDER BY name');
-- whole nodes as JSON objects
SELECT * FROM graph_cypher('cy', 'MATCH (c:Company {name: ''Acme''}) RETURN c');
-- implicit column names, id(), labels(), properties()
SELECT * FROM graph_cypher('cy', 'MATCH (c:Company) RETURN id(c), labels(c), properties(c).founded ORDER BY id(c)');
-- unlabeled node: all vertex labels
SELECT * FROM graph_cypher('cy', 'MATCH (n) RETURN labels(n)[0] AS l, count(*) AS n ORDER BY l');
-- parameters (bound, never interpolated)
SELECT * FROM graph_cypher('cy', 'MATCH (p:Person {name: $who}) RETURN p.age AS age', '{"who": "Carol"}');
SELECT * FROM graph_cypher('cy', 'MATCH (p:Person) WHERE p.name = $who RETURN p.name AS n',
                           '{"who": "x'' OR 1=1 --"}');

-- ---------------- relationships ----------------
SELECT * FROM graph_cypher('cy',
  'MATCH (a:Person)-[r:KNOWS]->(b:Person) RETURN a.name AS a, type(r) AS t, r.since AS since, b.name AS b ORDER BY since');
-- incoming
SELECT * FROM graph_cypher('cy', 'MATCH (a:Person {name: ''Alice''})<-[:KNOWS]-(b) RETURN b.name AS b');
-- undirected pattern matches both directions
SELECT * FROM graph_cypher('cy', 'MATCH (a:Person {name: ''Alice''})-[:KNOWS]-(b) RETURN b.name AS b ORDER BY b');
-- multiple types
SELECT * FROM graph_cypher('cy', 'MATCH (a:Person {name: ''Bob''})-[r:KNOWS|WORKS_AT]->(x) RETURN type(r) AS t, x.name AS x ORDER BY t');
-- relationship properties in pattern and as JSON
SELECT * FROM graph_cypher('cy', 'MATCH (a)-[r:KNOWS {since: 2015}]->(b) RETURN a.name AS a, b.name AS b');
SELECT (x->'r') - 'id'::text AS rel FROM graph_cypher('cy', 'MATCH ()-[r:WORKS_AT {role: ''CEO''}]->() RETURN r') AS t(x);
SELECT jsonb_typeof(x->'r'->'id') FROM graph_cypher('cy', 'MATCH ()-[r:WORKS_AT {role: ''CEO''}]->() RETURN r') AS t(x);
-- undirected edge label is traversable both ways, even with a directed arrow
SELECT * FROM graph_cypher('cy', 'MATCH (a:Person {name: ''Alice''})-[:FRIEND]->(b) RETURN b.name AS b');
SELECT * FROM graph_cypher('cy', 'MATCH (a:Person {name: ''Eve''})-[:FRIEND]->(b) RETURN b.name AS b');
-- multi-hop chain with anonymous middle node, comma-separated patterns
SELECT * FROM graph_cypher('cy',
  'MATCH (a:Person {name: ''Alice''})-[:KNOWS]->()-[:KNOWS]->(c) RETURN c.name AS c ORDER BY c');
SELECT * FROM graph_cypher('cy',
  'MATCH (a:Person)-[:WORKS_AT]->(c:Company), (b:Person)-[:WORKS_AT]->(c) WHERE a.name < b.name
   RETURN a.name AS a, b.name AS b, c.name AS company');
-- relationship uniqueness: the same edge is not used twice in one pattern
SELECT * FROM graph_cypher('cy',
  'MATCH (a:Person {name: ''Alice''})-[:KNOWS]-(b)-[:KNOWS]-(c) RETURN b.name AS b, c.name AS c ORDER BY b, c');

-- ---------------- variable length ----------------
SELECT * FROM graph_cypher('cy',
  'MATCH (a:Person {name: ''Alice''})-[:KNOWS*1..2]->(b) RETURN b.name AS b, count(*) AS paths ORDER BY b');
-- relationship list of a variable-length match
SELECT * FROM graph_cypher('cy',
  'MATCH (a:Person {name: ''Bob''})-[r:KNOWS*2]->(b) RETURN b.name AS b, size(r) AS hops, r[0].since AS first');
-- zero-length lower bound includes the start node
SELECT * FROM graph_cypher('cy',
  'MATCH (a:Person {name: ''Dave''})-[:KNOWS*0..1]->(b) RETURN b.name AS b ORDER BY b');
-- unbounded * on a cycle terminates (cycle-safe, capped by pg_graph.cypher_max_hops)
SELECT * FROM graph_cypher('cy',
  'MATCH (a:Person {name: ''Alice''})-[:KNOWS*]->(b) RETURN count(*) AS paths, collect(DISTINCT b.name) AS reach');
SET pg_graph.cypher_max_hops = 2;
SELECT * FROM graph_cypher('cy',
  'MATCH (a:Person {name: ''Alice''})-[:KNOWS*]->(b) RETURN count(*) AS paths');
RESET pg_graph.cypher_max_hops;
-- incoming and undirected variable length
SELECT * FROM graph_cypher('cy',
  'MATCH (a:Person {name: ''Carol''})<-[:KNOWS*1..2]-(b) RETURN DISTINCT b.name AS b ORDER BY b');
SELECT * FROM graph_cypher('cy',
  'MATCH (a:Person {name: ''Eve''})-[:FRIEND|KNOWS*1..2]-(b) RETURN DISTINCT b.name AS b ORDER BY b');
-- variable-length with relationship property filter
SELECT * FROM graph_cypher('cy',
  'MATCH (a:Person {name: ''Bob''})-[:KNOWS*1..3 {since: 2012}]->(b) RETURN b.name AS b');

-- ---------------- WHERE ----------------
SELECT * FROM graph_cypher('cy', 'MATCH (p:Person) WHERE p.age > 25 AND p.age <= 34 RETURN p.name AS n ORDER BY n');
SELECT * FROM graph_cypher('cy', 'MATCH (p:Person) WHERE p.city = ''Berlin'' OR p.age < 25 RETURN p.name AS n ORDER BY n');
SELECT * FROM graph_cypher('cy', 'MATCH (p:Person) WHERE NOT p.city = ''Berlin'' RETURN p.name AS n ORDER BY n');
SELECT * FROM graph_cypher('cy', 'MATCH (p:Person) WHERE p.city = ''Berlin'' XOR p.age > 40 RETURN p.name AS n ORDER BY n');
SELECT * FROM graph_cypher('cy', 'MATCH (p:Person) WHERE p.age IS NULL RETURN p.name AS n');
SELECT * FROM graph_cypher('cy', 'MATCH (p:Person) WHERE p.city IS NOT NULL RETURN count(*) AS c');
SELECT * FROM graph_cypher('cy', 'MATCH (p:Person) WHERE p.name IN [''Bob'', ''Eve'', ''Zed''] RETURN p.name AS n ORDER BY n');
SELECT * FROM graph_cypher('cy', 'MATCH (p:Person) WHERE p.name IN $names RETURN p.name AS n ORDER BY n',
                           '{"names": ["Alice", "Dave"]}');
SELECT * FROM graph_cypher('cy', 'MATCH (p:Person) WHERE p.name STARTS WITH ''A'' OR p.name ENDS WITH ''ve'' RETURN p.name AS n ORDER BY n');
SELECT * FROM graph_cypher('cy', 'MATCH (p:Person) WHERE p.name CONTAINS ''ar'' RETURN p.name AS n');
SELECT * FROM graph_cypher('cy', 'MATCH (p:Person) WHERE p.name =~ ''[A-C].*'' RETURN p.name AS n ORDER BY n');
SELECT * FROM graph_cypher('cy', 'MATCH (p:Person) WHERE p.name =~ ''li'' RETURN p.name AS n');
-- label predicates
SELECT * FROM graph_cypher('cy', 'MATCH (a:Person {name: ''Bob''})-->(x) WHERE x:Company RETURN x.name AS n');
SELECT * FROM graph_cypher('cy', 'MATCH (a:Person {name: ''Bob''})-[r]->(x) WHERE r:KNOWS RETURN x.name AS n');
SELECT * FROM graph_cypher('cy', 'MATCH (a:Person {name: ''Bob''})-->(x) RETURN x.name AS n, (x:Company) AS is_company ORDER BY n');
-- comparisons across types are null (no match), equality is false
SELECT * FROM graph_cypher('cy', 'MATCH (p:Person) WHERE p.name > 5 RETURN count(*) AS c');
SELECT * FROM graph_cypher('cy', 'RETURN 1 = ''1'' AS eq, 1 < ''a'' AS lt, null = null AS nn, 2 = 2.0 AS num');

-- ---------------- expressions ----------------
SELECT * FROM graph_cypher('cy', 'RETURN 7 / 2 AS idiv, 7.0 / 2 AS fdiv, 7 % 3 AS m, 2 ^ 10 AS p, -(3 + 4) * 2 AS e,
  ''a'' + ''b'' AS s, ''n'' + 1 AS sn, [1, 2] + [3] AS l, [1] + 2 AS l2, {k: [1, {x: true}]} AS map');
SELECT * FROM graph_cypher('cy', 'RETURN toUpper(''abc'') AS u, toLower(''ABC'') AS l, toString(12) AS s, toInteger(''42'') AS i,
  toInteger(''x'') AS bad, toFloat(''1.5'') AS f, size(''hello'') AS sz, size([1,2,3]) AS sl, abs(-4) AS a,
  coalesce(null, 3) AS c, head([1,2]) AS h, last([1,2]) AS t, trim(''  x '') AS tr, keys({b: 1, a: 2}) AS k,
  toBoolean(''TRUE'') AS b, [10, 20, 30][1] AS idx, {a: 1}[''a''] AS mi');
SELECT * FROM graph_cypher('cy', 'MATCH (p:Person) RETURN p.name AS n,
  CASE WHEN p.age >= 40 THEN ''senior'' WHEN p.age >= 25 THEN ''adult'' ELSE ''young'' END AS band,
  CASE p.city WHEN ''Berlin'' THEN 1 ELSE 0 END AS berlin ORDER BY n');
SELECT * FROM graph_cypher('cy', 'MATCH (p:Person) WHERE exists(p.age) AND 20 < p.age < 30 RETURN p.name AS n ORDER BY n');

-- ---------------- aggregation, DISTINCT, ORDER/SKIP/LIMIT ----------------
SELECT * FROM graph_cypher('cy', 'MATCH (p:Person) RETURN p.city AS city, count(*) AS n, collect(p.name) AS names,
  min(p.age) AS youngest, max(p.age) AS oldest ORDER BY n DESC, city');
SELECT * FROM graph_cypher('cy', 'MATCH (p:Person) RETURN count(p.age) AS with_age, sum(p.age) AS total, avg(p.age) AS mean,
  count(DISTINCT p.city) AS cities');
SELECT * FROM graph_cypher('cy', 'MATCH (p:Person) WHERE p.age > 100 RETURN count(*) AS c, sum(p.age) AS s, collect(p.name) AS l');
SELECT * FROM graph_cypher('cy', 'MATCH (p:Person) RETURN DISTINCT p.city AS city ORDER BY city');
SELECT * FROM graph_cypher('cy', 'MATCH (p:Person) RETURN p.name AS n ORDER BY p.age DESC SKIP 1 LIMIT 2');
SELECT * FROM graph_cypher('cy', 'MATCH (p:Person) RETURN p.name AS n ORDER BY n SKIP $s LIMIT $l', '{"s": 3, "l": 5}');
-- implicit grouping by a whole node
SELECT * FROM graph_cypher('cy', 'MATCH (c:Company)<-[:WORKS_AT]-(p) RETURN c.name AS company, count(p) AS staff ORDER BY staff DESC');

-- ---------------- WITH pipelines ----------------
SELECT * FROM graph_cypher('cy',
  'MATCH (p:Person)-[:KNOWS]->(q) WITH p, count(q) AS out WHERE out > 1 RETURN p.name AS n, out');
SELECT * FROM graph_cypher('cy',
  'MATCH (p:Person) WITH p ORDER BY p.age DESC LIMIT 2 MATCH (p)-[:KNOWS]->(q) RETURN p.name AS p, q.name AS q ORDER BY p, q');
SELECT * FROM graph_cypher('cy',
  'MATCH (p:Person) WITH p.city AS city, collect(p.name) AS names WITH city, size(names) AS n WHERE n > 1 RETURN city, n');
SELECT * FROM graph_cypher('cy', 'WITH 2 AS x, ''y'' AS y RETURN x * 3 AS r, y');
SELECT * FROM graph_cypher('cy', 'MATCH (p:Person {name: ''Alice''}) WITH * RETURN p.name AS n');
-- UNWIND
SELECT * FROM graph_cypher('cy', 'UNWIND [3, 1, 2] AS x RETURN x ORDER BY x');
SELECT * FROM graph_cypher('cy', 'UNWIND $names AS nm MATCH (p:Person {name: nm}) RETURN p.age AS age ORDER BY age',
                           '{"names": ["Bob", "Carol", "Nobody"]}');
SELECT * FROM graph_cypher('cy', 'MATCH (p:Person) WITH collect(p) AS ps UNWIND ps AS q
  RETURN q.name AS n, labels(q) AS l, id(q) AS i ORDER BY i LIMIT 2');

-- ---------------- OPTIONAL MATCH ----------------
SELECT * FROM graph_cypher('cy',
  'MATCH (p:Person) OPTIONAL MATCH (p)-[w:WORKS_AT]->(c:Company) RETURN p.name AS p, c.name AS c, w.role AS role ORDER BY p');
SELECT * FROM graph_cypher('cy',
  'MATCH (p:Person) OPTIONAL MATCH (p)-[:KNOWS]->(q) WHERE q.age > 30 RETURN p.name AS p, count(q) AS older ORDER BY p');
SELECT * FROM graph_cypher('cy', 'OPTIONAL MATCH (x:Company {name: ''Nope''}) RETURN x');
SELECT * FROM graph_cypher('cy',
  'MATCH (p:Person {name: ''Eve''}) OPTIONAL MATCH (p)-[:KNOWS*1..2]->(q) RETURN p.name AS p, q.name AS q');

-- ---------------- UNION ----------------
SELECT * FROM graph_cypher('cy', 'MATCH (p:Person) WHERE p.age > 40 RETURN p.name AS n
  UNION MATCH (c:Company) RETURN c.name AS n') ORDER BY 1;
SELECT count(*) FROM graph_cypher('cy', 'UNWIND [1, 1] AS x RETURN x UNION ALL UNWIND [1] AS x RETURN x');

-- ---------------- temporal: AS OF ----------------
-- as of 2021: Alice->Bob, Bob->Carol valid; Carol->Dave (2022-06) and Alice->Carol (2024) not yet
SELECT * FROM graph_cypher('cy', 'MATCH (a)-[:KNOWS]->(b) RETURN a.name AS a, b.name AS b ORDER BY a, b',
                           as_of => '2021-01-01');
-- as of 2024-06: Bob->Carol has expired
SELECT * FROM graph_cypher('cy', 'MATCH (a)-[:KNOWS]->(b) RETURN a.name AS a, b.name AS b ORDER BY a, b',
                           as_of => '2024-06-01');
SELECT * FROM graph_cypher('cy', 'MATCH (a:Person {name: ''Alice''})-[:KNOWS*1..3]->(b) RETURN collect(DISTINCT b.name) AS r',
                           '{}', '2021-01-01');

-- ---------------- generated SQL ----------------
SELECT graph_cypher_sql('cy', 'MATCH (c:Company) WHERE c.name = $n RETURN c.founded AS f', '{"n": "Acme"}');
-- injection attempts through identifiers stay identifiers
SELECT * FROM graph_cypher('cy', 'MATCH (p:Person) RETURN p.`name''); DROP TABLE cy_person; --` AS x LIMIT 1');
SELECT count(*) FROM cy_person;

-- ---------------- errors ----------------
SELECT * FROM graph_cypher('cy', 'MATCH (p:Person RETURN p');
SELECT * FROM graph_cypher('cy', 'MATCH (p:Nope) RETURN p');
SELECT * FROM graph_cypher('cy', 'MATCH (p)-[:NOPE]->(q) RETURN p');
SELECT * FROM graph_cypher('cy', 'MATCH (p:Person) RETURN q');
SELECT * FROM graph_cypher('cy', 'MATCH (p:Person) WHERE p.name = $missing RETURN p');
SELECT * FROM graph_cypher('cy', 'CREATE (p:Person {name: ''Mallory''}) RETURN p');
SELECT * FROM graph_cypher('cy', 'MATCH (p:Person) SET p.age = 1 RETURN p');
SELECT * FROM graph_cypher('cy', 'MATCH (p:Person) DETACH DELETE p');
SELECT * FROM graph_cypher('cy', 'MERGE (p:Person {name: ''X''})');
SELECT * FROM graph_cypher('cy', 'MATCH (p:Person) RETURN p.name AS n DELETE p');
SELECT * FROM graph_cypher('cy', 'MATCH (p:Person)');
SELECT * FROM graph_cypher('cy', 'MATCH (p:Person) WITH p.name RETURN 1 AS x');
SELECT * FROM graph_cypher('cy', 'MATCH (p:Person) WHERE count(*) > 1 RETURN p');
SELECT * FROM graph_cypher('cy', 'MATCH (p:Person) RETURN p.name AS a, p.age AS a');
SELECT * FROM graph_cypher('cy', 'MATCH (p:Person) RETURN DISTINCT p.name AS n ORDER BY p.age');
SELECT * FROM graph_cypher('cy', 'MATCH (p:Person) RETURN nosuchfn(p) AS x');
SELECT * FROM graph_cypher('cy', 'MATCH (a)-[r]->(b), (c)-[r]->(d) RETURN a');
SELECT * FROM graph_cypher('cy', 'MATCH (a)-[:KNOWS*3..1]->(b) RETURN a');
-- named paths are supported since 1.2 (see graph_cypher_write)
SELECT * FROM graph_cypher('cy', 'MATCH p = (a)-->(b) RETURN length(p) AS l, size(nodes(p)) AS n, count(*) AS c');
SELECT * FROM graph_cypher('cy', 'MATCH (a) RETURN ''unterminated');
SELECT * FROM graph_cypher('cy', 'MATCH (a) RETURN a UNION MATCH (b) RETURN b');
SELECT * FROM graph_cypher('cy', 'MATCH (a) WHERE (a)-->() RETURN a');
SELECT * FROM graph_cypher('cy', 'RETURN 1 + ''a'' - 1 AS x');
SELECT * FROM graph_cypher('nosuch', 'MATCH (a) RETURN a');
SELECT * FROM graph_cypher('cy', 'MATCH (a) RETURN a', '[1]');
SELECT * FROM graph_cypher('cy', 'MATCH (a)
  RETURN a.name AS n,
         a.x ~ 1');
