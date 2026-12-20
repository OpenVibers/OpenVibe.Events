'use strict';
// Task BG: Events MCP discovery, command-line recipes executed on fixtures, and llms agent links.
const assert = require('assert');
const { execFileSync } = require('child_process');
const { boot, request } = require('./helpers');

const jq = (selector, body) => JSON.parse(execFileSync('jq', ['-c', selector], { input: body, encoding: 'utf8' }).trim());

let failures = 0;
async function check(name, fn) {
    try { await fn(); process.stdout.write(`  ✓ ${name}\n`); }
    catch (e) { failures++; process.stdout.write(`  ✗ ${name}\n      ${(e.stack || String(e)).split('\n').slice(0, 6).join('\n      ')}\n`); }
}

(async () => {
    const h = await boot({ env: { BASE_URL: 'https://openvibe.events' } });
    try {
        await check('MCP card and agent descriptor advertise Events and the network MCP servers', async () => {
            const agent = await request(h.base, 'GET', '/.well-known/agent.json');
            assert.strictEqual(agent.status, 200);
            assert.strictEqual(agent.body.id, 'events');
            assert.strictEqual(agent.body.home, 'https://openvibe.events');
            assert.strictEqual(agent.body.api, 'https://openvibe.events/api/v1');
            assert.strictEqual(agent.body.openapi, 'https://openvibe.events/openapi.json');
            assert.strictEqual(agent.body.mcp.transport, 'streamable-http');
            assert.strictEqual(agent.body.mcp.url, 'https://openvibe.events/mcp/agents');
            assert.ok(agent.body.mcp.auth.includes('events.agents.work') && agent.body.mcp.auth.includes('agents.tasks'), 'Events MCP names its own worker auth');

            for (const path of ['/.well-known/mcp.json', '/.well-known/mcp']) {
                const mcp = await request(h.base, 'GET', path);
                assert.strictEqual(mcp.status, 200, path);
                assert.match(mcp.headers.get('content-type') || '', /^application\/json/);
                assert.strictEqual(mcp.headers.get('cache-control'), 'public, max-age=3600');
                assert.strictEqual(mcp.body.site, 'openvibe.events');
                assert.ok(mcp.body.servers.some((s) => s.url === 'https://openvibe.events/mcp/agents' && s.transport === 'streamable-http' && /events\.agents\.work/.test(s.auth || '') && /agents\.tasks/.test(s.auth || '')), 'Events own MCP server with its worker auth');
                assert.ok(mcp.body.servers.some((s) => s.url === 'https://openvibe.services/mcp' && s.transport === 'streamable-http'), 'network MCP server');
                assert.strictEqual(mcp.body.agentCard, 'https://openvibe.events/.well-known/agent.json');
                assert.strictEqual(mcp.body.llms, 'https://openvibe.events/llms.txt');
                assert.strictEqual(mcp.body.network_map, 'https://openvibe.network/llms.txt');
            }
        });

        await check('documented CLI recipes run on OpenAPI, release, limits fixtures plus home Markdown', async () => {
            const open = await request(h.base, 'GET', '/openapi.json');
            assert.strictEqual(open.status, 200);
            const pathCount = jq('.paths | keys | length', open.text);
            assert.strictEqual(pathCount, Object.keys(open.body.paths || {}).length, 'OpenAPI selector matches fixture');
            assert.ok(pathCount > 0);

            const release = await request(h.base, 'GET', '/release.json');
            assert.strictEqual(release.status, 200);
            assert.deepStrictEqual(jq('{service, release}', release.text), { service: release.body.service, release: release.body.release }, 'release selector matches fixture');
            assert.strictEqual(release.body.service, 'events');

            const limits = await request(h.base, 'GET', '/limits.json');
            assert.strictEqual(limits.status, 200);
            const ids = jq('.limits | map(.id)', limits.text);
            assert.deepStrictEqual(ids, limits.body.limits.map((l) => l.id), 'limits selector matches fixture');
            assert.ok(ids.includes('publish_per_minute'));

            const md = await request(h.base, 'GET', '/', { headers: { accept: 'text/markdown' } });
            assert.strictEqual(md.status, 200);
            assert.match(md.headers.get('content-type') || '', /^text\/markdown/);
            assert.ok(md.text.includes('canonical: "https://openvibe.events/"'), 'home Markdown twin names its canonical');
            assert.ok(md.text.includes('# Events your services can count on.'), 'home Markdown twin answers with the public page');
            const html = await request(h.base, 'GET', '/', { headers: { accept: 'text/html' } });
            assert.strictEqual(html.status, 200);
            assert.match(html.headers.get('content-type') || '', /^text\/html/);
        });

        await check('separate API and site origins: API recipes use the API origin and the home twin uses the site origin', async () => {
            const separate = await boot({ env: { BASE_URL: 'https://api.openvibe.events', EVENTS_SITE_URL: 'https://openvibe.events' } });
            try {
                const llms = await request(separate.base, 'GET', '/llms.txt');
                assert.strictEqual(llms.status, 200);
                assert.ok(llms.text.includes('curl -fsS "https://api.openvibe.events/openapi.json" | jq \'.paths | keys | length\''), 'OpenAPI recipe uses the API origin');
                assert.ok(llms.text.includes('curl -fsS "https://api.openvibe.events/release.json" | jq \'{service, release}\''), 'release recipe uses the API origin');
                assert.ok(llms.text.includes('curl -fsS "https://api.openvibe.events/limits.json" | jq \'.limits | map(.id)\''), 'limits recipe uses the API origin');
                assert.ok(llms.text.includes('curl -fsS -H "Accept: text/markdown" "https://openvibe.events/" | head -20'), 'home Markdown recipe uses the site origin');
                assert.ok(llms.text.includes('[OpenAPI 3.1 document](https://api.openvibe.events/openapi.json)'), 'OpenAPI link uses the API origin');
                assert.ok(llms.text.includes('[OpenVibe.Events: durable events, signed webhooks and replay](https://openvibe.events/'), 'home link uses the site origin');
                const full = await request(separate.base, 'GET', '/llms-full.txt');
                assert.strictEqual(full.status, 200);
                assert.ok(full.text.includes('curl -fsS "https://api.openvibe.events/openapi.json"'), 'llms-full API recipe uses the API origin');
                assert.ok(full.text.includes('curl -fsS -H "Accept: text/markdown" "https://openvibe.events/"'), 'llms-full home twin uses the site origin');
                const agent = await request(separate.base, 'GET', '/.well-known/agent.json');
                assert.strictEqual(agent.status, 200);
                assert.strictEqual(agent.body.home, 'https://openvibe.events', 'agent home stays on the site origin');
                assert.strictEqual(agent.body.api, 'https://api.openvibe.events/api/v1', 'agent API uses the API origin');
                assert.strictEqual(agent.body.openapi, 'https://api.openvibe.events/openapi.json', 'agent OpenAPI uses the API origin');
                assert.strictEqual(agent.body.mcp.url, 'https://api.openvibe.events/mcp/agents', 'agent MCP URL uses the API origin');
                for (const path of ['/.well-known/mcp.json', '/.well-known/mcp']) {
                    const mcp = await request(separate.base, 'GET', path);
                    assert.strictEqual(mcp.status, 200, path);
                    const own = mcp.body.servers.find((s) => s.name === 'openvibe-events');
                    assert.ok(own, `${path}: Events own MCP server`);
                    assert.strictEqual(own.url, 'https://api.openvibe.events/mcp/agents', `${path}: own MCP server uses the API origin`);
                    assert.ok(/events\.agents\.work/.test(own.auth || '') && /agents\.tasks/.test(own.auth || ''), `${path}: own MCP server carries its worker auth`);
                    assert.strictEqual(mcp.body.agentCard, 'https://openvibe.events/.well-known/agent.json', `${path}: agent card stays on the site origin`);
                    assert.strictEqual(mcp.body.llms, 'https://openvibe.events/llms.txt', `${path}: llms stays on the site origin`);
                }
            } finally {
                await separate.stop();
            }
        });

        await check('llms.txt has one Command line block, agent links and Optional last; llms-full keeps recipes first', async () => {
            const r = await request(h.base, 'GET', '/llms.txt');
            assert.strictEqual(r.status, 200);
            const text = r.text;
            assert.strictEqual((text.match(/## Command line/g) || []).length, 1, 'one Command line section');
            assert.ok(text.includes('curl -fsS "https://openvibe.events/openapi.json" | jq \'.paths | keys | length\''), 'OpenAPI recipe');
            assert.ok(text.includes('curl -fsS "https://openvibe.events/release.json" | jq \'{service, release}\''), 'release recipe');
            assert.ok(text.includes('curl -fsS "https://openvibe.events/limits.json" | jq \'.limits | map(.id)\''), 'limits recipe');
            assert.ok(text.includes('curl -fsS -H "Accept: text/markdown" "https://openvibe.events/" | head -20'), 'Markdown recipe');
            assert.ok(text.includes('https://openvibe.events/.well-known/agent.json'), 'agent descriptor linked');
            assert.ok(text.includes('https://openvibe.events/.well-known/mcp.json'), 'MCP card linked');
            assert.ok(text.includes('https://openvibe.events/openapi.json'), 'OpenAPI linked');
            assert.ok(text.includes('https://openvibe.network/agents'), 'network front door linked');
            assert.ok(text.includes('Worker credential: the MCP task bridge at /mcp/agents authenticates workers independently'), 'worker credential documented separately');
            assert.ok(text.includes('events.agents.work') && text.includes('agents.tasks') && text.includes('events.agents.enqueue'), 'worker credential modes named');
            assert.ok(text.includes('```\n\n## Optional\n'), 'Command line ends before Optional');
            assert.ok(text.includes('\n## Optional\n') && text.lastIndexOf('\n## ') === text.indexOf('\n## Optional\n'), 'Optional remains last');
            assert.ok(!text.includes('https://openvibe.events/auth/') && !text.includes('https://openvibe.events/internal'), 'private paths absent');

            const full = await request(h.base, 'GET', '/llms-full.txt');
            assert.strictEqual(full.status, 200);
            assert.ok(Buffer.byteLength(full.text, 'utf8') <= 512 * 1024, 'within maxBytes');
            assert.strictEqual((full.text.match(/## Command line/g) || []).length, 1, 'one Command line section in full text');
            assert.ok(full.text.indexOf('## Command line') < full.text.indexOf('## Start here'), 'recipes come before page content');
            assert.ok(full.text.includes('curl -fsS "https://openvibe.events/limits.json" | jq \'.limits | map(.id)\''), 'full text carries recipes');
            assert.ok(full.text.includes('### Guide'), 'public guide page remains in full text');
        });
    } finally {
        await h.stop();
    }
    if (failures) { process.stdout.write(`\n${failures} failed\n`); process.exit(1); }
    process.stdout.write('\nall passed\n');
})().catch((e) => { console.error(e); process.exit(1); });
