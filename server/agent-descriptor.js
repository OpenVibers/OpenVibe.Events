'use strict';
// What openvibe.events tells an agent about itself (openvibe-shared/agent-layer): /.well-known/agent.json.
// Every field is something this host really serves: the product home and its update log on siteUrl, the JSON API
// under /api/v1, the public OpenAPI 3.1 document at /openapi.json and the MCP agent-task endpoint at /mcp/agents on
// baseUrl (split-origin deployments keep the API and MCP on the API origin), llms.txt and the sitemap. The API is
// called with an OpenVibe.Network service token or a developer-app token; the pages need no sign-in. The /mcp/agents
// bridge has its own worker auth: a service token with events.agents.work, or the dot OAuth token with agents.tasks.
module.exports = (config) => {
    const siteUrl = config.siteUrl;
    const baseUrl = config.baseUrl;
    return {
        id: 'events',
        name: 'OpenVibe.Events',
        purpose: 'The OpenVibe network\'s durable event bus: publish once and every subscriber gets a signed webhook (retried under the default at-least-once policy; permanent failures are not retried), services and apps with the read grant pull by cursor, and browsers follow authorized realtime streams that resume within retention, with dead-letter inspection and replay.',
        home: siteUrl,
        site: new URL(siteUrl).hostname,
        api: `${baseUrl}/api/v1`,
        openapi: `${baseUrl}/openapi.json`,
        mcp: {
            transport: 'streamable-http',
            url: `${baseUrl}/mcp/agents`,
            auth: 'OpenVibe.Network service token with events.agents.work, or OAuth token for client_id dot with scope agents.tasks (developer-app tokens are not accepted for workers)',
        },
        policy: {
            auth: ['none', 'Network service token', 'Network developer-app token'],
        },
    };
};
