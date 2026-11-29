--
-- pg_graph Cypher: operator precedence, list comparison / ordering, and
-- privileges / RLS on anonymous nodes
--
CREATE EXTENSION IF NOT EXISTS pg_graph;
SET timezone = 'UTC';

CREATE TABLE cs_person (id bigint PRIMARY KEY, name text NOT NULL, x int, flag boolean);
CREATE TABLE cs_company (id bigint PRIMARY KEY, name text NOT NULL, secret boolean NOT NULL DEFAULT false);
CREATE TABLE cs_works (person bigint, company bigint);
INSERT INTO cs_person VALUES
    (1, 'Alice', 1, true), (2, 'Bob', 2, false), (3, 'Carol', 3, NULL), (4, 'Dave', NULL, true);
INSERT INTO cs_company VALUES (10, 'Acme', false), (11, 'Hidden Corp', true);
SELECT graph_create('cs');
SELECT graph_add_vertex_label('cs', 'Person', 'cs_person');
SELECT graph_add_vertex_label('cs', 'Company', 'cs_company');
SELECT graph_add_edge_label('cs', 'WORKS_AT', 'cs_works', 'person', 'Person', 'company', 'Company');
INSERT INTO cs_works VALUES (1, 10), (2, 11), (3, 10);

-- ================= precedence =================
-- string/list/null predicates bind tighter than comparisons
SELECT * FROM graph_cypher('cs', 'MATCH (n:Person) WHERE n.x IN [1, 2] = false RETURN n.name AS n ORDER BY n');
SELECT * FROM graph_cypher('cs', 'MATCH (n:Person) WHERE n.name STARTS WITH ''A'' = false RETURN n.name AS n ORDER BY n');
SELECT * FROM graph_cypher('cs', 'MATCH (n:Person) WHERE n.name ENDS WITH ''e'' <> true RETURN n.name AS n ORDER BY n');
SELECT * FROM graph_cypher('cs', 'MATCH (n:Person) WHERE n.name CONTAINS ''o'' = n.flag RETURN n.name AS n ORDER BY n');
SELECT * FROM graph_cypher('cs', 'MATCH (n:Person) WHERE n.name =~ ''[AB].*'' = false RETURN n.name AS n ORDER BY n');
SELECT * FROM graph_cypher('cs', 'MATCH (n:Person) WHERE n.x IS NULL = false RETURN n.name AS n ORDER BY n');
SELECT * FROM graph_cypher('cs', 'MATCH (n:Person) WHERE n.flag = n.x IS NOT NULL RETURN n.name AS n ORDER BY n');
SELECT * FROM graph_cypher('cs', 'RETURN 1 = 2 IN [false] AS a, true = 1 IN [1] AS b, 2 < 1 + 2 IN [3] AS c,
  ''x'' IN [''x''] IS NULL AS d, null IN [1] IS NULL AS e, 1 + 1 IN [2] AS f, ''ab'' + ''c'' ENDS WITH ''bc'' AS g');

-- truth tables: every operator combination against its explicit
-- parenthesization, over all combinations of values (including null)
CREATE TABLE cs_prec (expr text, paren text);
INSERT INTO cs_prec VALUES
    ('x IN [1, 2] = b',              '(x IN [1, 2]) = b'),
    ('b = x IN [1, 2]',              'b = (x IN [1, 2])'),
    ('x IN [1, 2] <> b',             '(x IN [1, 2]) <> b'),
    ('b <> x IN [1, null]',          'b <> (x IN [1, null])'),
    ('s STARTS WITH ''A'' = b',      '(s STARTS WITH ''A'') = b'),
    ('b = s STARTS WITH ''A''',      'b = (s STARTS WITH ''A'')'),
    ('s ENDS WITH ''b'' = b',        '(s ENDS WITH ''b'') = b'),
    ('s CONTAINS ''l'' <> b',        '(s CONTAINS ''l'') <> b'),
    ('s =~ ''A.*'' = b',             '(s =~ ''A.*'') = b'),
    ('b = s =~ ''B.*''',             'b = (s =~ ''B.*'')'),
    ('x IS NULL = b',                '(x IS NULL) = b'),
    ('b = x IS NULL',                'b = (x IS NULL)'),
    ('b <> x IS NOT NULL',           'b <> (x IS NOT NULL)'),
    ('x IN [1, 2] IS NULL',          '(x IN [1, 2]) IS NULL'),
    ('s STARTS WITH ''A'' IS NOT NULL', '(s STARTS WITH ''A'') IS NOT NULL'),
    ('x + 1 IN [2, 3]',              '(x + 1) IN [2, 3]'),
    ('x * 2 IN [2, 4] = b',          '((x * 2) IN [2, 4]) = b'),
    ('s + ''x'' ENDS WITH ''bx''',   '(s + ''x'') ENDS WITH ''bx'''),
    ('x < y < z',                    'x < y AND y < z'),
    ('x < y <= z',                   'x < y AND y <= z'),
    ('x = y = z',                    'x = y AND y = z'),
    ('x <> y < z',                   'x <> y AND y < z'),
    ('x < y > z',                    'x < y AND y > z'),
    ('x >= y >= z',                  'x >= y AND y >= z'),
    ('x < y < z < 3',                'x < y AND y < z AND z < 3'),
    ('x < y IN [1, 2]',              'x < (y IN [1, 2])'),
    ('x IN [1] = y IN [2]',          '(x IN [1]) = (y IN [2])'),
    ('x IN [1] = y IN [2] = b',      '(x IN [1]) = (y IN [2]) AND (y IN [2]) = b'),
    ('NOT x IN [1, 2] = b',          'NOT ((x IN [1, 2]) = b)'),
    ('NOT x = y',                    'NOT (x = y)'),
    ('x IN [1] AND y IN [2] = b',    '(x IN [1]) AND ((y IN [2]) = b)'),
    ('x IN [1] OR y IS NULL = b',    '(x IN [1]) OR ((y IS NULL) = b)'),
    ('x IN [1] XOR b = y IS NULL',   '(x IN [1]) XOR (b = (y IS NULL))'),
    ('x + y = z',                    '(x + y) = z'),
    ('x - y < z * 2',                '(x - y) < (z * 2)');
SELECT p.expr, count(*) AS rows,
       count(*) FILTER (WHERE r.res -> 'e' IS DISTINCT FROM r.res -> 'p') AS mismatches
  FROM cs_prec p,
       LATERAL graph_cypher('cs',
           'UNWIND [1, 2, 3, null] AS x UNWIND [1, 2, null] AS y UNWIND [1, 3, null] AS z
            UNWIND [true, false, null] AS b UNWIND [''Alice'', ''Bob'', null] AS s
            RETURN toString(' || p.expr || ') AS e, toString(' || p.paren || ') AS p') AS r(res)
 GROUP BY p.expr ORDER BY p.expr;
-- chains over computed operands
SELECT * FROM graph_cypher('cs', 'UNWIND [[1, 2, 3], [1, 3, 2], [2, 2, 2], [1, null, 3]] AS t
  RETURN t AS t, t[0] < t[1] < t[2] AS lt, t[0] <= t[1] <= t[2] AS le, t[0] = t[1] = t[2] AS eq');
DROP TABLE cs_prec;

-- ================= list comparison =================
-- lexicographic, element by element; a missing element sorts first
SELECT * FROM graph_cypher('cs', 'RETURN [2] < [1, 5] AS a, [1, 5] < [2] AS b, [1] < [1, 0] AS c, [1, 2] < [1, 3] AS d,
  [1, 2] <= [1, 2] AS e, [1, 2] < [1, 2] AS f, [] < [1] AS g, [1] > [0, 9] AS h, [1, 2] >= [1] AS i, [1.0] <= [1] AS j');
-- incomparable elements before the first difference: null; after it: decided
SELECT * FROM graph_cypher('cs', 'RETURN [1, 2] < [1, null] AS a, [1, 2] < [2, null] AS b, [1, ''a''] < [1, 2] AS c,
  [''a'', 1] < [''b'', ''x''] AS d, [null] < [1] AS e, [] <= [null] AS f');
-- nested lists
SELECT * FROM graph_cypher('cs', 'RETURN [[2]] < [[1, 5]] AS a, [[1, 2]] < [[1, 3]] AS b, [[1], 2] < [[1, 0]] AS c,
  [[1]] < [1] AS d');
-- maps, mixed types and nulls are incomparable
SELECT * FROM graph_cypher('cs', 'RETURN {a: 1} < {a: 2} AS a, [{a: 1}] < [{a: 2}] AS b, [1] < 1 AS c, 1 < [1] AS d,
  null < 1 AS e, [1] < null AS f, ''a'' < ''b'' AS g, false < true AS h, 1 < 1.5 AS i, ''1'' < 2 AS j');
-- nodes are incomparable too
SELECT * FROM graph_cypher('cs', 'MATCH (a:Person {name: ''Alice''}), (b:Person {name: ''Bob''}) RETURN a < b AS lt, a <= a AS le');
-- WHERE with list comparison
SELECT * FROM graph_cypher('cs', 'MATCH (n:Person) WHERE [n.x, 0] < [2] RETURN n.name AS n ORDER BY n');

-- ================= ORDER BY / min / max follow Cypher order =================
SELECT * FROM graph_cypher('cs', 'UNWIND [[2], [1, 5], [1], [], [1, 0], [1, null], [[0]]] AS l RETURN l ORDER BY l');
SELECT * FROM graph_cypher('cs', 'UNWIND [[2], [1, 5], [1], [], [1, 0]] AS l RETURN l ORDER BY l DESC');
-- global order across types: map, node, relationship, list, string, boolean, number, null
SELECT * FROM graph_cypher('cs', 'UNWIND [1, ''a'', true, [1], {k: 1}, null, 2.5, false, ''B'', -3] AS v RETURN v ORDER BY v');
SELECT * FROM graph_cypher('cs', 'UNWIND [1, ''a'', true, [1], {k: 1}, null] AS v RETURN v ORDER BY v DESC');
SELECT * FROM graph_cypher('cs', 'MATCH (p:Person {name: ''Alice''})-[w:WORKS_AT]->(c)
  UNWIND [[0], p, w, {m: 1}] AS v
  RETURN CASE WHEN v = p THEN ''node'' WHEN v = w THEN ''relationship'' WHEN size(v) = 1 THEN ''list'' ELSE ''map'' END AS t
  ORDER BY v');
SELECT * FROM graph_cypher('cs', 'UNWIND [[2], [1, 5], [1]] AS l RETURN min(l) AS mn, max(l) AS mx');
SELECT * FROM graph_cypher('cs', 'UNWIND [3, ''z'', [9]] AS v RETURN min(v) AS mn, max(v) AS mx');
-- WITH ... ORDER BY a list, and ordering by a node still works
SELECT * FROM graph_cypher('cs', 'MATCH (n:Person) WITH n, [n.x, n.name] AS k ORDER BY k DESC LIMIT 2 RETURN n.name AS n');
SELECT * FROM graph_cypher('cs', 'MATCH (n:Person) WITH n ORDER BY n DESC LIMIT 1 RETURN n.name AS n');

-- ================= privileges and RLS on anonymous nodes =================
CREATE ROLE regress_cypher_reader;
GRANT SELECT ON cs_person, cs_company, cs_works TO regress_cypher_reader;
ALTER TABLE cs_company ENABLE ROW LEVEL SECURITY;
CREATE POLICY cs_hide_secret ON cs_company FOR SELECT USING (NOT secret);
SET ROLE regress_cypher_reader;
-- Bob works at the hidden company: invisible whether or not the node is named
SELECT * FROM graph_cypher('cs', 'MATCH (p:Person)-[:WORKS_AT]->() RETURN p.name AS p ORDER BY p');
SELECT * FROM graph_cypher('cs', 'MATCH (p:Person)-[:WORKS_AT]->(c) RETURN p.name AS p ORDER BY p');
SELECT * FROM graph_cypher('cs', 'MATCH (p:Person)-->() RETURN p.name AS p ORDER BY p');
SELECT * FROM graph_cypher('cs', 'MATCH ()<-[:WORKS_AT]-(p:Person) RETURN p.name AS p ORDER BY p');
SELECT * FROM graph_cypher('cs', 'MATCH (p:Person)-[:WORKS_AT]-() RETURN p.name AS p ORDER BY p');
SELECT * FROM graph_cypher('cs', 'MATCH (p:Person)-[:WORKS_AT]->()<-[:WORKS_AT]-(q) RETURN p.name AS p, q.name AS q ORDER BY p, q');
SELECT * FROM graph_cypher('cs', 'MATCH ()-[:WORKS_AT]->(c) RETURN c.name AS c, count(*) AS n');
SELECT * FROM graph_cypher('cs', 'MATCH (p:Person) OPTIONAL MATCH (p)-[w:WORKS_AT]->() RETURN p.name AS p, count(w) AS n ORDER BY p');
RESET ROLE;
-- a role that may not read the vertex table gets an error, not results
REVOKE SELECT ON cs_company FROM regress_cypher_reader;
SET ROLE regress_cypher_reader;
\set VERBOSITY terse
SELECT * FROM graph_cypher('cs', 'MATCH (p:Person)-[:WORKS_AT]->() RETURN p.name AS p ORDER BY p');
SELECT * FROM graph_cypher('cs', 'MATCH ()-[:WORKS_AT]->(c) RETURN c.name AS c');
-- patterns that never touch the company table still work
SELECT * FROM graph_cypher('cs', 'MATCH (p:Person) WHERE p.x = 1 RETURN p.name AS p');
\set VERBOSITY default
RESET ROLE;
DROP POLICY cs_hide_secret ON cs_company;
ALTER TABLE cs_company DISABLE ROW LEVEL SECURITY;
REVOKE ALL ON cs_person, cs_company, cs_works FROM regress_cypher_reader;
DROP ROLE regress_cypher_reader;
-- the elided join is still a probe on the key, not a join over all labels
SELECT graph_cypher_sql('cs', 'MATCH (p:Person)-[:WORKS_AT]->() RETURN p.name AS p') ~ 'EXISTS \(SELECT 1 FROM cs_company t WHERE t.id = ' AS probes;

SELECT graph_drop('cs');
DROP TABLE cs_works, cs_company, cs_person;
