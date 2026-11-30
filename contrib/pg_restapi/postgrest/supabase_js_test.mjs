// End-to-end test of pg_restapi's /rest/v1 with the official supabase-js
// client (postgrest-js), unmodified.  Run by test_postgrest_http.sh after
// postgrest/setup.sql; needs @supabase/supabase-js in NODE_PATH.
//
//   node supabase_js_test.mjs <base-url> <anon-jwt> <alice-jwt> <bob-jwt> <service-jwt>
import { createRequire } from 'node:module';
import assert from 'node:assert/strict';

const require = createRequire(process.env.NODE_PATH ? process.env.NODE_PATH + '/' : import.meta.url);
const { createClient } = require('@supabase/supabase-js');

const [url, anonKey, aliceKey, bobKey, serviceKey] = process.argv.slice(2);
const opts = { auth: { persistSession: false, autoRefreshToken: false, detectSessionInUrl: false } };
const anon = createClient(url, anonKey, opts);
const alice = createClient(url, aliceKey, opts);
const bob = createClient(url, bobKey, opts);
const service = createClient(url, serviceKey, opts);

let passed = 0, failed = 0;
async function test(name, fn) {
  try {
    await fn();
    passed++;
    console.log(`ok   - ${name}`);
  } catch (e) {
    failed++;
    console.log(`FAIL - ${name}: ${e.message}`);
  }
}
function ok(r) {
  if (r.error) throw new Error('unexpected error: ' + JSON.stringify(r.error));
  return r.data;
}
const names = (rows) => rows.map((r) => r.name);

// ---------------------------------------------------------------- select
await test('select *', async () => {
  const d = ok(await anon.from('cities').select('*').order('id'));
  assert.equal(d.length, 6);
  assert.equal(d[0].name, 'Paris');
  assert.deepEqual(d[0].tags, ['capital', 'europe']);
  assert.deepEqual(d[0].meta, { mayor: { name: 'Anne' }, rank: 1 });
});
await test('select columns (whitespace stripped), alias, cast', async () => {
  const d = ok(await anon.from('cities').select('id, city:name, pop:population::text').eq('id', 1));
  assert.deepEqual(d, [{ id: 1, city: 'Paris', pop: '2100000' }]);
});
await test('select JSON path ->/->>', async () => {
  const d = ok(await anon.from('cities').select('name, mayor:meta->mayor->>name, m:meta->mayor').eq('id', 2));
  assert.deepEqual(d, [{ name: 'Lyon', mayor: 'Gregory', m: { name: 'Gregory' } }]);
});
await test('select computed column', async () => {
  const d = ok(await anon.from('cities').select('city_label').eq('id', 2));
  assert.equal(d[0].city_label, 'Lyon (520000)');
});
await test('embed many-to-one', async () => {
  const d = ok(await anon.from('cities').select('name, countries(name)').eq('id', 3));
  assert.deepEqual(d, [{ name: 'Tokyo', countries: { name: 'Japan' } }]);
});
await test('embed many-to-one by FK column, aliased', async () => {
  const d = ok(await anon.from('cities').select('name, country:country_id(code)').eq('id', 5));
  assert.deepEqual(d, [{ name: 'Sao Paulo', country: { code: 'BR' } }]);
});
await test('embed one-to-many with referencedTable order + limit', async () => {
  const d = ok(await anon.from('countries').select('name, cities(name)')
    .order('population', { referencedTable: 'cities', ascending: false })
    .limit(1, { referencedTable: 'cities' }).order('id'));
  assert.deepEqual(d.slice(0, 3), [
    { name: 'France', cities: [{ name: 'Paris' }] },
    { name: 'Japan', cities: [{ name: 'Tokyo' }] },
    { name: 'Brazil', cities: [{ name: 'Sao Paulo' }] }]);
  assert.deepEqual(d[3], { name: 'Nowhere', cities: [] });
});
await test('embed many-to-many through junction', async () => {
  const d = ok(await anon.from('films').select('title, actors(name)').eq('id', 1));
  assert.deepEqual(d, [{ title: 'Rashomon', actors: [{ name: 'Mifune' }, { name: 'Shimura' }] }]);
});
await test('nested embeds', async () => {
  const d = ok(await anon.from('directors').select('name, films(title, roles(character, actors(name)))')
    .eq('id', 1).order('id', { referencedTable: 'films' }));
  assert.equal(d[0].films[0].title, 'Rashomon');
  assert.equal(d[0].films[0].roles.length, 2);
  assert.equal(d[0].films[0].roles[0].actors.name !== undefined, true);
});
await test('!inner embed with embedded filter', async () => {
  const d = ok(await anon.from('countries').select('name, cities!inner(name)')
    .gt('cities.population', 10000000).order('id'));
  assert.deepEqual(names(d), ['Japan', 'Brazil']);
});
await test('embedded filter without !inner keeps parents', async () => {
  const d = ok(await anon.from('countries').select('name, cities(name)').eq('cities.name', 'Lyon').order('id'));
  assert.equal(d.length, 4);
  assert.deepEqual(d[0].cities, [{ name: 'Lyon' }]);
  assert.deepEqual(d[1].cities, []);
});
await test('self-referencing: FK-name hint and column embedding', async () => {
  const d = ok(await anon.from('employees')
    .select('name, manager:manager_id(name), reports:employees!employees_manager_id_fkey(name)').eq('id', 2));
  assert.deepEqual(d, [{ name: 'Ann', manager: { name: 'Boss' }, reports: [{ name: 'Cid' }] }]);
});
await test('one-to-one embeds as an object', async () => {
  const d = ok(await anon.from('users').select('username, profiles(bio)').order('id'));
  assert.deepEqual(d, [{ username: 'alice', profiles: { bio: 'Alice bio' } }, { username: 'bob', profiles: null }]);
});
await test('spread embed ...countries(...)', async () => {
  const d = ok(await anon.from('cities').select('name, ...countries(country:name, code)').eq('id', 1));
  assert.deepEqual(d, [{ name: 'Paris', country: 'France', code: 'FR' }]);
});
await test('computed relationship (function)', async () => {
  const d = ok(await anon.from('films').select('title, film_cast(name)').eq('id', 1));
  assert.deepEqual(d[0].film_cast, [{ name: 'Mifune' }, { name: 'Shimura' }]);
});
await test('embed null filter (not.is.null)', async () => {
  const d = ok(await anon.from('films').select('title, directors(name)').not('directors', 'is', null).order('id'));
  assert.equal(d.length, 3);
});
await test('ambiguous embedding -> PGRST201, resolved with a hint', async () => {
  const r = await anon.from('teams').select('name, matches(id)');
  assert.equal(r.error.code, 'PGRST201');
  assert.equal(r.status, 300);
  assert.equal(r.error.details.length, 2);
  const d = ok(await anon.from('teams').select('name, home:matches!home_team(id), away:matches!matches_away_team_fkey(id)').eq('id', 1));
  assert.deepEqual(d, [{ name: 'Reds', home: [{ id: 1 }, { id: 3 }], away: [{ id: 2 }] }]);
});

// ---------------------------------------------------------------- filters
const cityNames = async (q) => names(ok(await q.order('id')));
await test('eq / neq', async () => {
  assert.deepEqual(await cityNames(anon.from('cities').select('name').eq('country_id', 2)), ['Tokyo', 'Osaka']);
  assert.equal((await cityNames(anon.from('cities').select('name').neq('country_id', 1))).length, 3);
});
await test('gt / gte / lt / lte', async () => {
  assert.deepEqual(await cityNames(anon.from('cities').select('name').gt('population', 12300000)), ['Tokyo']);
  assert.deepEqual(await cityNames(anon.from('cities').select('name').gte('population', 12300000)), ['Tokyo', 'Sao Paulo']);
  assert.deepEqual(await cityNames(anon.from('cities').select('name').lt('population', 600000)), ['Lyon']);
  assert.deepEqual(await cityNames(anon.from('cities').select('name').lte('population', 520000)), ['Lyon']);
});
await test('like / ilike / match / imatch', async () => {
  assert.deepEqual(await cityNames(anon.from('cities').select('name').like('name', '%yo%')), ['Lyon', 'Tokyo']);
  assert.deepEqual(await cityNames(anon.from('cities').select('name').ilike('name', 'p%')), ['Paris']);
  assert.deepEqual(await cityNames(anon.from('cities').select('name').filter('name', 'match', '^O')), ['Osaka', "O'Brien \"Town\""]);
  assert.deepEqual(await cityNames(anon.from('cities').select('name').filter('name', 'imatch', '^o.*a$')), ['Osaka']);
});
await test('like(any) quantifier', async () => {
  assert.deepEqual(await cityNames(anon.from('cities').select('name').likeAnyOf('name', ['P%', 'L%'])), ['Paris', 'Lyon']);
});
await test('in (with quoting) / is null / is true', async () => {
  assert.deepEqual(await cityNames(anon.from('cities').select('name').in('name', ['Paris', 'Sao Paulo', 'O\'Brien "Town"', 'a,b'])),
    ['Paris', 'Sao Paulo', 'O\'Brien "Town"']);
  assert.deepEqual(await cityNames(anon.from('cities').select('name').is('population', null)), ['O\'Brien "Town"']);
  const f = ok(await alice.from('todos').select('task').is('done', true));
  assert.deepEqual(f, [{ task: 'alice task 2' }]);
});
await test('isDistinct', async () => {
  const d = await cityNames(anon.from('cities').select('name').isDistinct('country_id', 1));
  assert.equal(d.length, 4);
});
await test('not', async () => {
  assert.deepEqual(await cityNames(anon.from('cities').select('name').not('population', 'is', null).not('country_id', 'in', '(1,2)')),
    ['Sao Paulo']);
});
await test('or with nested and', async () => {
  assert.deepEqual(await cityNames(anon.from('cities').select('name').or('name.eq.Lyon,and(country_id.eq.2,population.lt.5000000)')),
    ['Lyon', 'Osaka']);
});
await test('or on a referenced table', async () => {
  const d = ok(await anon.from('countries').select('name, cities(name)')
    .or('name.eq.Tokyo,name.eq.Osaka', { referencedTable: 'cities' }).eq('id', 2));
  assert.equal(d[0].cities.length, 2);
});
await test('match()', async () => {
  assert.deepEqual(await cityNames(anon.from('cities').select('name').match({ country_id: 1, name: 'Lyon' })), ['Lyon']);
});
await test('array contains / containedBy / overlaps', async () => {
  assert.deepEqual(await cityNames(anon.from('cities').select('name').contains('tags', ['capital'])), ['Paris', 'Tokyo']);
  assert.deepEqual(await cityNames(anon.from('cities').select('name').containedBy('tags', ['asia', 'capital'])), ['Tokyo', 'Osaka']);
  assert.deepEqual(await cityNames(anon.from('cities').select('name').overlaps('tags', ['americas', 'asia'])), ['Tokyo', 'Osaka', 'Sao Paulo']);
});
await test('jsonb contains', async () => {
  assert.deepEqual(await cityNames(anon.from('cities').select('name').contains('meta', { rank: 1 })), ['Paris', 'Tokyo', 'Sao Paulo']);
});
await test('range operators sl / sr / nxl / nxr / adj / ov', async () => {
  assert.deepEqual(await cityNames(anon.from('cities').select('name').rangeLt('during', '[25,26)')), ['Paris', 'Lyon']);
  assert.deepEqual(await cityNames(anon.from('cities').select('name').rangeGt('during', '[25,26)')), ['Tokyo', 'Sao Paulo']);
  assert.deepEqual(await cityNames(anon.from('cities').select('name').rangeGte('during', '[30,31)')), ['Tokyo', 'Sao Paulo']);
  assert.deepEqual(await cityNames(anon.from('cities').select('name').rangeLte('during', '[1,15)')), ['Paris']);
  assert.deepEqual(await cityNames(anon.from('cities').select('name').rangeAdjacent('during', '[40,50)')), ['Tokyo', 'Sao Paulo']);
  assert.deepEqual(await cityNames(anon.from('cities').select('name').overlaps('during', '[8,12)')), ['Paris', 'Lyon']);
});
await test('textSearch (fts / plain / phrase / websearch, with config)', async () => {
  assert.deepEqual(await cityNames(anon.from('cities').select('name').textSearch('fts', 'paris')), ['Paris']);
  assert.deepEqual(await cityNames(anon.from('cities').select('name').textSearch('fts', 'sao paulo', { type: 'plain', config: 'english' })), ['Sao Paulo']);
  assert.deepEqual(await cityNames(anon.from('cities').select('name').textSearch('fts', 'sao paulo', { type: 'phrase' })), ['Sao Paulo']);
  assert.deepEqual(await cityNames(anon.from('cities').select('name').textSearch('fts', 'tokyo or osaka', { type: 'websearch', config: 'english' })), ['Tokyo', 'Osaka']);
});
await test('JSON path filter', async () => {
  assert.deepEqual(await cityNames(anon.from('cities').select('name').eq('meta->>rank', '1')), ['Paris', 'Tokyo', 'Sao Paulo']);
  assert.deepEqual(await cityNames(anon.from('cities').select('name').eq('meta->mayor->>name', 'Anne')), ['Paris']);
});

// ---------------------------------------------------------------- order, range, count
await test('order with nullsFirst / multiple columns', async () => {
  const d = ok(await anon.from('cities').select('name').order('population', { ascending: false, nullsFirst: true }).limit(2));
  assert.deepEqual(names(d), ['O\'Brien "Town"', 'Tokyo']);
  const e = ok(await anon.from('cities').select('name').order('country_id', { ascending: true }).order('name', { ascending: false }).limit(3));
  assert.deepEqual(names(e), ['Paris', 'Lyon', 'Tokyo']);
});
await test('range()', async () => {
  const d = ok(await anon.from('cities').select('name').order('id').range(1, 2));
  assert.deepEqual(names(d), ['Lyon', 'Tokyo']);
});
await test('count exact with head', async () => {
  const r = await anon.from('cities').select('*', { count: 'exact', head: true });
  assert.equal(r.error, null);
  assert.equal(r.count, 6);
  assert.equal(r.data, null);
});
await test('count exact with range (206)', async () => {
  const r = await anon.from('cities').select('name', { count: 'exact' }).order('id').range(0, 1);
  assert.equal(r.count, 6);
  assert.equal(r.status, 206);
  assert.equal(r.data.length, 2);
});
await test('count planned / estimated', async () => {
  const p = await anon.from('cities').select('name', { count: 'planned' });
  assert.equal(typeof p.count, 'number');
  const e = await anon.from('cities').select('name', { count: 'estimated' });
  assert.equal(e.count, 6);
});
await test('single()', async () => {
  const d = ok(await anon.from('cities').select('name').eq('id', 1).single());
  assert.deepEqual(d, { name: 'Paris' });
  const r = await anon.from('cities').select('name').single();
  assert.equal(r.error.code, 'PGRST116');
  assert.equal(r.status, 406);
});
await test('maybeSingle()', async () => {
  assert.equal(ok(await anon.from('cities').select('name').eq('id', 999).maybeSingle()), null);
  assert.deepEqual(ok(await anon.from('cities').select('name').eq('id', 2).maybeSingle()), { name: 'Lyon' });
});
await test('csv()', async () => {
  const d = ok(await anon.from('countries').select('id,name').lte('id', 2).order('id').csv());
  assert.equal(d, 'id,name\n1,France\n2,Japan');
});
await test('aggregates count() / sum() / avg()', async () => {
  const d = ok(await anon.from('cities').select('country_id, n:count(), total:population.sum()')
    .not('country_id', 'is', null).order('country_id'));
  assert.deepEqual(d[0], { country_id: 1, n: 2, total: 2620000 });
  const a = ok(await anon.from('films').select('rating.avg()'));
  assert.ok(Math.abs(Number(a[0].avg) - 8.1) < 0.01);
});

await test('embedded count: cities(count)', async () => {
  const d = ok(await anon.from('countries').select('name, cities(count)').eq('id', 1));
  assert.deepEqual(d, [{ name: 'France', cities: [{ count: 2 }] }]);
});

// ---------------------------------------------------------------- schemas
await test('schema() / Accept-Profile', async () => {
  const d = ok(await anon.schema('api').from('items').select('label').order('id'));
  assert.deepEqual(d, [{ label: 'api one' }, { label: 'api two' }]);
  const r = await anon.schema('hidden').from('stuff').select('*');
  assert.equal(r.error.code, 'PGRST106');
});
await test('schema() / Content-Profile on insert and rpc', async () => {
  ok(await service.schema('api').from('items').insert({ id: 3, label: 'api three' }));
  assert.equal(ok(await service.schema('api').from('items').select('id')).length, 3);
  assert.equal(ok(await anon.schema('api').rpc('ping')), 'pong');
});

// ---------------------------------------------------------------- mutations
await test('insert (return=minimal)', async () => {
  const r = await service.from('countries').insert({ id: 10, name: 'Ten' });
  assert.equal(r.error, null);
  assert.equal(r.status, 201);
  assert.equal(r.data, null);
});
await test('insert().select() with embed', async () => {
  const d = ok(await service.from('cities').insert({ name: 'Kyoto', country_id: 2 }).select('name, countries(name)'));
  assert.deepEqual(d, [{ name: 'Kyoto', countries: { name: 'Japan' } }]);
});
await test('insert array with differing keys (columns=), defaults to null', async () => {
  const d = ok(await service.from('events').insert([{ kind: 'a' }, { at: 7 }]).select('kind, at').order('id'));
  assert.deepEqual(d, [{ kind: 'a', at: null }, { kind: null, at: 7 }]);
});
await test('insert with defaultToNull: false (missing=default)', async () => {
  const d = ok(await service.from('events').insert([{ kind: 'b' }, { at: 8 }], { defaultToNull: false }).select('kind, at, payload'));
  assert.deepEqual(d, [{ kind: 'b', at: 42, payload: {} }, { kind: 'info', at: 8, payload: {} }]);
});
await test('insert().select().single()', async () => {
  const d = ok(await service.from('countries').insert({ id: 11, name: 'Eleven' }).select().single());
  assert.deepEqual(d, { id: 11, name: 'Eleven', code: null });
});
await test('insert with count', async () => {
  const r = await service.from('countries').insert([{ id: 12, name: 'a' }, { id: 13, name: 'b' }], { count: 'exact' });
  assert.equal(r.count, 2);
});
await test('upsert merge-duplicates', async () => {
  const d = ok(await service.from('countries').upsert([{ id: 10, name: 'Ten!' }, { id: 14, name: 'Fourteen' }]).select('id, name').order('id'));
  assert.deepEqual(d, [{ id: 10, name: 'Ten!' }, { id: 14, name: 'Fourteen' }]);
});
await test('upsert ignoreDuplicates', async () => {
  const d = ok(await service.from('countries').upsert({ id: 10, name: 'ignored' }, { ignoreDuplicates: true }).select());
  assert.deepEqual(d, []);
  assert.equal(ok(await anon.from('countries').select('name').eq('id', 10).single()).name, 'Ten!');
});
await test('upsert onConflict', async () => {
  const d = ok(await service.from('countries').upsert({ id: 3, name: 'Brasil', code: 'BR' }, { onConflict: 'code' }).select('id,name'));
  assert.deepEqual(d, [{ id: 3, name: 'Brasil' }]);
});
await test('update with filters', async () => {
  const d = ok(await service.from('cities').update({ population: 1 }).eq('name', 'Kyoto').select('name, population'));
  assert.deepEqual(d, [{ name: 'Kyoto', population: 1 }]);
  const r = await service.from('cities').update({ population: 2 }).eq('name', 'Kyoto');
  assert.equal(r.status, 204);
});
await test('update with count', async () => {
  const r = await service.from('cities').update({ population: 3 }).eq('name', 'Kyoto', { count: 'exact' });
  assert.equal(r.error, null);
});
await test('delete with filters', async () => {
  const d = ok(await service.from('countries').delete().in('id', [12, 13, 14]).select('id').order('id'));
  assert.deepEqual(d.map((x) => x.id).sort(), [12, 13, 14]);
  const r = await service.from('countries').delete({ count: 'exact' }).eq('id', 11);
  assert.equal(r.count, 1);
});
await test('rollback() leaves no trace', async () => {
  const d = ok(await service.from('countries').insert({ id: 99, name: 'Ghost' }).select().rollback());
  assert.equal(d.length, 1);
  assert.equal(ok(await anon.from('countries').select('id').eq('id', 99)).length, 0);
});
await test('maxAffected()', async () => {
  const r = await service.from('cities').update({ population: 0 }).gt('id', 0).maxAffected(1);
  assert.equal(r.error.code, 'PGRST124');
});

// ---------------------------------------------------------------- errors
await test('unknown table -> PGRST205 / 404', async () => {
  const r = await anon.from('nope').select('*');
  assert.equal(r.error.code, 'PGRST205');
  assert.equal(r.status, 404);
});
await test('unknown column -> 42703 / 400', async () => {
  const r = await anon.from('cities').select('nope');
  assert.equal(r.error.code, '42703');
  assert.equal(r.status, 400);
});
await test('unique violation -> 23505 / 409', async () => {
  const r = await service.from('countries').insert({ id: 1, name: 'dup' });
  assert.equal(r.error.code, '23505');
  assert.equal(r.status, 409);
});
await test('unknown column on insert -> PGRST204', async () => {
  const r = await service.from('countries').insert({ id: 70, nope: 1 });
  assert.equal(r.error.code, 'PGRST204');
});
await test('no privilege: anon 401, authenticated 403', async () => {
  const a = await anon.from('secrets').select('*');
  assert.equal(a.error.code, '42501');
  assert.equal(a.status, 401);
  const b = await alice.from('secrets').select('*');
  assert.equal(b.status, 403);
  assert.deepEqual(ok(await service.from('secrets').select('value')), [{ value: 'top secret' }]);
});
await test('bad filter -> PGRST100', async () => {
  const r = await anon.from('cities').select('name').filter('name', 'bogus', 'x');
  assert.equal(r.error.code, 'PGRST100');
  assert.equal(r.status, 400);
});
await test('unknown relationship -> PGRST200', async () => {
  const r = await anon.from('cities').select('name, films(title)');
  assert.equal(r.error.code, 'PGRST200');
});

// ---------------------------------------------------------------- RLS with JWT sub
await test('RLS: each user sees own todos', async () => {
  assert.deepEqual(ok(await alice.from('todos').select('task').order('id')).map((t) => t.task), ['alice task 1', 'alice task 2']);
  assert.deepEqual(ok(await bob.from('todos').select('task')).map((t) => t.task), ['bob task']);
});
await test('RLS: insert gets owner from the JWT sub', async () => {
  const d = ok(await bob.from('todos').insert({ task: 'bob 2' }).select('owner, task').single());
  assert.deepEqual(d, { owner: 'bob', task: 'bob 2' });
});
await test('RLS: insert for another user -> 42501 (403)', async () => {
  const r = await alice.from('todos').insert({ task: 'evil', owner: 'bob' });
  assert.equal(r.error.code, '42501');
  assert.equal(r.status, 403);
});
await test('RLS: update/delete of other users rows affects nothing', async () => {
  assert.deepEqual(ok(await alice.from('todos').update({ done: true }).eq('owner', 'bob').select()), []);
  assert.deepEqual(ok(await alice.from('todos').delete().eq('owner', 'bob').select()), []);
  assert.equal(ok(await bob.from('todos').select('id')).length, 2);
});
await test('anon cannot read todos', async () => {
  const r = await anon.from('todos').select('*');
  assert.equal(r.status, 401);
});

// ---------------------------------------------------------------- RPC
await test('rpc scalar (POST)', async () => {
  assert.equal(ok(await anon.rpc('add_them', { a: 2, b: 3 })), 5);
  assert.equal(ok(await anon.rpc('add_them', { a: 2 })), 12);
});
await test('rpc scalar (GET)', async () => {
  assert.equal(ok(await anon.rpc('add_them', { a: 1, b: 1 }, { get: true })), 2);
});
await test('rpc set-returning with filters / order / limit', async () => {
  const d = ok(await anon.rpc('search_cities', { q: 'o' }).select('name').gt('population', 1000000).order('name').limit(2));
  assert.deepEqual(names(d), ['Osaka', 'Sao Paulo']);
});
await test('rpc set-returning with embed', async () => {
  const d = ok(await anon.rpc('search_cities', { q: 'tokyo' }).select('name, countries(name)'));
  assert.deepEqual(d, [{ name: 'Tokyo', countries: { name: 'Japan' } }]);
});
await test('rpc RETURNS TABLE + single()', async () => {
  assert.deepEqual(ok(await anon.rpc('stats', { n: 3 })), [{ i: 1, sq: 1 }, { i: 2, sq: 4 }, { i: 3, sq: 9 }]);
  assert.deepEqual(ok(await anon.rpc('stats', { n: 3 }).eq('i', 2).single()), { i: 2, sq: 4 });
});
await test('rpc head with count', async () => {
  const r = await anon.rpc('stats', { n: 5 }, { head: true, count: 'exact' });
  assert.equal(r.count, 5);
});
await test('rpc void', async () => {
  const r = await anon.rpc('do_nothing');
  assert.equal(r.error, null);
  assert.equal(r.data, null);
});
await test('rpc single unnamed json param', async () => {
  assert.deepEqual(ok(await anon.rpc('echo_json', { hello: ['world'] })), { hello: ['world'] });
});
await test('rpc variadic', async () => {
  assert.equal(ok(await anon.rpc('sum_all', { v: [1, 2, 3] })), 6);
  assert.equal(ok(await anon.rpc('sum_all', { v: [4, 5] }, { get: true })), 9);
});
await test('rpc JWT claims visible', async () => {
  assert.deepEqual(ok(await alice.rpc('whoami')), { role: 'authenticated', sub: 'alice', method: 'POST' });
});
await test('rpc errors: unknown function PGRST202, privilege, read-only GET', async () => {
  const a = await anon.rpc('no_such_fn');
  assert.equal(a.error.code, 'PGRST202');
  assert.equal(a.status, 404);
  const b = await anon.rpc('insert_city', { name: 'x' });
  assert.equal(b.error.code, '42501');
  const c = await alice.rpc('insert_city', { name: 'x' }, { get: true });
  assert.equal(c.error.code, '25006');
  assert.equal(c.status, 405);
  assert.equal(typeof ok(await alice.rpc('insert_city', { name: 'RPC City' })), 'number');
});
await test('rpc custom error (RAISE SQLSTATE PGRST)', async () => {
  const r = await anon.rpc('fail_custom');
  assert.equal(r.status, 402);
  assert.equal(r.error.code, '123');
  assert.equal(r.error.message, 'Payment Required');
  assert.equal(r.error.hint, 'Upgrade your plan');
});

console.log(`supabase-js: ${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);
