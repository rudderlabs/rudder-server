<!-- HEADER -->
<p align="center">
  <a href="https://www.rudderstack.com/?utm_source=github&utm_medium=readme&utm_content=rudder-server-logo">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://www.rudderstack.com/brand/logo-wordmark-dark.svg">
      <img src="https://www.rudderstack.com/brand/logo-wordmark-light.svg" height="48" alt="RudderStack">
    </picture>
  </a>
</p>

<h3 align="center">Reliable, programmable customer event pipelines on your infra</h3>

<p align="center">
  <a href="https://www.rudderstack.com/join-rudderstack-slack-community/"><img src="https://www.rudderstack.com/brand/readme/slack-badge.svg" alt="Join the RudderStack Slack community"></a>
  <a href="https://github.com/rudderlabs/rudder-server/stargazers"><img src="https://img.shields.io/github/stars/rudderlabs/rudder-server?style=social" alt="GitHub stars"></a>
  <a href="https://hub.docker.com/r/rudderlabs/rudder-server"><img src="https://img.shields.io/docker/pulls/rudderlabs/rudder-server" alt="Docker pulls"></a>
  <a href="https://www.npmjs.com/package/@rudderstack/analytics-js"><img src="https://img.shields.io/npm/d18m/@rudderstack/analytics-js?label=JS&logo=javascript&logoColor=white" alt="JS SDK downloads"></a>
  <a href="https://www.npmjs.com/package/@rudderstack/rudder-sdk-node"><img src="https://img.shields.io/npm/d18m/@rudderstack/rudder-sdk-node?label=Node.js&logo=nodedotjs&logoColor=white" alt="Node.js SDK downloads"></a>
  <a href="https://pypi.org/project/rudder-sdk-python/"><img src="https://static.pepy.tech/personalized-badge/rudder-sdk-python?period=total&units=abbreviation&left_color=grey&right_color=brightgreen&left_text=Python" alt="Python SDK downloads"></a>
  <a href="https://www.npmjs.com/package/@rudderstack/rudder-sdk-react-native"><img src="https://img.shields.io/npm/d18m/@rudderstack/rudder-sdk-react-native?label=React%20Native&logo=react&logoColor=white" alt="React Native SDK downloads"></a>
  <a href="https://github.com/rudderlabs/rudder-server/actions/workflows/builds.yml"><img src="https://github.com/rudderlabs/rudder-server/actions/workflows/builds.yml/badge.svg" alt="Builds"></a>
</p>

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="resources/rudder-server-flow-dark.png">
    <img src="resources/rudder-server-flow-light.png" alt="RudderStack data plane (rudder-server): customer data events from website, mobile and server-side SDKs reach the Gateway, which stores them in PostgreSQL and sends an ACK. The Processor runs transformations, and the Router delivers events to warehouses like Snowflake, BigQuery and Databricks and to 200+ tools" width="100%">
  </picture>
</p>

<p align="center">
  Collect events from every app, enforce consent, transform them in flight, and deliver them to your warehouse and 200+ tools. Warehouse-native, agent-ready, Segment API compatible.
</p>

<p align="center">
  <b>
    <a href="https://www.rudderstack.com/?utm_source=github&utm_medium=readme&utm_content=rudder-server-nav">Website</a> ·
    <a href="https://www.rudderstack.com/docs/?utm_source=github&utm_medium=readme&utm_content=rudder-server-nav">Docs</a> ·
    <a href="https://github.com/rudderlabs/rudder-iac">CLI</a> ·
    <a href="https://github.com/rudderlabs/rudder-agent-skills">Agent Skills</a> ·
    <a href="https://github.com/rudderlabs/rudderstack-mcp">MCP</a> ·
    <a href="https://www.rudderstack.com/join-rudderstack-slack-community/">Slack</a> ·
    <a href="https://x.com/RudderStack">X</a>
  </b>
</p>

---

<p align="center">
  <a href="https://www.rudderstack.com/readme-announcement-header/?utm_source=github&utm_medium=readme&utm_content=rudder-server-announcement-header">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://www.rudderstack.com/brand/readme/announcement-header-dark.png">
      <img src="https://www.rudderstack.com/brand/readme/announcement-header-light.png" alt="Latest from RudderStack" width="100%">
    </picture>
  </a>
</p>

---
<!-- /HEADER -->

| Try **RudderStack Cloud Free**, a free tier of [**RudderStack Cloud**](https://www.rudderstack.com/cloud/?utm_source=github&utm_medium=readme&utm_content=rudder-server-cloud-free). Click [**here**](https://app.rudderstack.com/signup?type=freetrial&utm_source=github&utm_medium=readme&utm_content=rudder-server-cloud-free) to start building a smarter customer data pipeline today, with RudderStack Cloud. |
| :--- |

## Key features

- **Warehouse-first**: RudderStack treats your data warehouse as a first-class citizen among destinations, with advanced features and configurable, near real-time sync.

- **Developer-focused**: RudderStack is built API-first. It integrates with the tools developers already use and love, and works with AI agents through the [RudderStack MCP](#mcp) server.

- **High availability**: RudderStack is built for at least 99.99% uptime. A sophisticated error handling and retry system makes sure your data is delivered even during network partitions or destination downtime.

- **Privacy and security**: Collect and store your customer data without sending everything to a third-party vendor. You get fine-grained control over what data goes to which tool.

- **Unlimited events**: With self-hosted RudderStack, you run the data plane in your own infrastructure and collect as many events as it can process, with no event budget to manage.

- **Segment API-compatible**: RudderStack is fully compatible with the Segment API. You don't need to change your app if you use Segment; integrate the RudderStack SDKs and your events keep flowing to the same destinations, including data warehouses.

- **Production-ready**: Companies like Lovable, Grafana Labs, HP, Foot Locker, Allbirds, Crate & Barrel, Cars.com, Zoopla, Kajabi, Mattermost, IFTTT, 1mg and OnceHub use RudderStack to collect their events.

- **Seamless integration**: RudderStack supports 200+ [tool](https://www.rudderstack.com/docs/destinations/) and [warehouse](https://www.rudderstack.com/docs/destinations/warehouse-destinations/) destinations. Every event follows the [RudderStack Event Specification](https://www.rudderstack.com/docs/event-spec/standard-events/) (`identify`, `track`, `page`, `screen`, `group`, `alias`), so you instrument once and RudderStack transforms and routes each event to every destination.

- **User-specified transformations**: A JavaScript-based transformation framework lets you enrich or transform events by combining them with your other internal data. Because RudderStack can run inside your cloud or on-premise environment, you can join your production data with the event data.

## Get started

The easiest way to experience RudderStack is to [**sign up**](https://app.rudderstack.com/signup?type=freetrial&utm_source=github&utm_medium=readme&utm_content=rudder-server-get-started) for **RudderStack Cloud Free**, a completely free tier of [**RudderStack Cloud**](https://www.rudderstack.com/cloud/).

Or self-host it on your own infra in two steps:

### Step 1: Set up RudderStack

- [**Docker**](https://www.rudderstack.com/docs/get-started/rudderstack-open-source/data-plane-setup/docker/)
- [**Kubernetes**](https://www.rudderstack.com/docs/get-started/rudderstack-open-source/data-plane-setup/kubernetes/) (recommended for production: the Helm charts pick up bug fixes in our Docker images sooner than the GitHub repo)
- [**Developer machine setup**](https://www.rudderstack.com/docs/get-started/rudderstack-open-source/data-plane-setup/developer-machine-setup/)

### Step 2: Verify the installation

Once you have installed RudderStack, [**send test events**](https://www.rudderstack.com/docs/get-started/rudderstack-open-source/sending-test-events/) to verify the setup. For web apps, the [RudderStack Assistant](https://www.rudderstack.com/docs/sources/event-streams/sdks/rudderstack-javascript-sdk/events-tracking-assistant/) browser extension (Chrome and Firefox) shows each event your site sends, in real time, for quick debugging.

## Architecture

RudderStack runs as a Go server that uses PostgreSQL for its job queues and needs no other message broker. It calls the rudder-transformer service for transformations, and it reads workspace configuration from the control plane or a local file.

Wondering how far a Postgres-backed queue scales? Read [**Lessons from scaling PostgreSQL queues to 100K events per second**](https://www.rudderstack.com/blog/scaling-postgres-queue/?utm_source=github&utm_medium=readme&utm_content=rudder-server-postgres).

A high-level view of RudderStack's architecture is shown below:

![RudderStack architecture: control plane, data plane and destinations](resources/rudderstack-architecture.svg)

For more details on the various architectural components, refer to our [**documentation**](https://www.rudderstack.com/docs/get-started/rudderstack-open-source/rudderstack-architecture/).

## Build and debug with AI agents

### CLI

[rudder-cli](https://github.com/rudderlabs/rudder-iac) manages your RudderStack resources as code, from your terminal, CI or coding agent. [Docs](https://www.rudderstack.com/docs/rudder-cli/)

```sh
curl -fsSL https://github.com/rudderlabs/rudder-iac/releases/latest/download/install.sh | sh
```

### Agent Skills

[RudderStack Agent Skills](https://github.com/rudderlabs/rudder-agent-skills) teach Claude Code, Cursor and 40+ agents to instrument events, design tracking plans, write transformations, and drive the CLI and MCP.

```sh
npx skills add rudderlabs/rudder-agent-skills
```

### MCP

[RudderStack MCP](https://github.com/rudderlabs/rudderstack-mcp) connects Claude, ChatGPT, Cursor and other AI agents to your RudderStack workspace: debug event delivery, warehouse loads and tracking plans, and manage transformations and audiences. Hosted, OAuth sign-in, nothing to install. [Docs](https://www.rudderstack.com/docs/ai-features/rudderstack-mcp/)

One-click install:

[![Add to Claude](https://img.shields.io/badge/Claude-Add_connector-D97757?style=for-the-badge&logo=claude&logoColor=white)](https://claude.ai/directory/rudderstack) [![Add to Cursor](https://img.shields.io/badge/Cursor-Install-000000?style=for-the-badge&logo=cursor&logoColor=white)](https://cursor.com/install-mcp?name=RudderStack&config=eyJ1cmwiOiJodHRwczovL21jcC5ydWRkZXJzdGFjay5jb20vbWNwIn0%3D) [![Install in VS Code](https://img.shields.io/badge/VS_Code-Install-0098FF?style=for-the-badge)](https://insiders.vscode.dev/redirect/mcp/install?name=rudderstack&config=%7B%22type%22%3A%22http%22%2C%22url%22%3A%22https%3A%2F%2Fmcp.rudderstack.com%2Fmcp%22%7D) [![Add to ChatGPT and Codex](https://img.shields.io/badge/ChatGPT_·_Codex-Add_plugin-10A37F?style=for-the-badge)](https://chatgpt.com/plugins/plugin_asdk_app_6aebf323cd988191908f165b9d1aba1e)

Or add this URL to any MCP client:

```text
https://mcp.rudderstack.com/mcp
```

Try: *"Any delivery errors on my RudderStack destinations this week?"*

## The RudderStack open source ecosystem

rudder-server is one of 100+ public repos we actively maintain at [rudderlabs](https://github.com/rudderlabs), along with Profiles and dbt projects for your warehouse and connectors for Airflow, Kafka, Looker and PostHog. The ones you'll use alongside rudder-server:

| Area | How it relates to rudder-server | Key repos |
| --- | --- | --- |
| **Transformation** | The Processor and Router call it to map each event to every destination's API | [rudder-transformer](https://github.com/rudderlabs/rudder-transformer), [rudder-integrations-config](https://github.com/rudderlabs/rudder-integrations-config) |
| **SDKs** (19) | Send events to the Gateway from web, mobile and server apps | [rudder-sdk-js](https://github.com/rudderlabs/rudder-sdk-js), [rudder-sdk-swift](https://github.com/rudderlabs/rudder-sdk-swift), [rudder-sdk-kotlin](https://github.com/rudderlabs/rudder-sdk-kotlin) |
| **Device-mode integrations** (49) | Run destination SDKs like Braze, Firebase and Amplitude in your app, alongside the RudderStack SDK | [All integrations](https://github.com/orgs/rudderlabs/repositories?q=integration) |
| **Deploy and operate** | Run on Kubernetes, deduplicate events, load test | [rudderstack-helm](https://github.com/rudderlabs/rudderstack-helm), [keydb](https://github.com/rudderlabs/keydb), [rudder-load](https://github.com/rudderlabs/rudder-load) |
| **Agents and IaC** (11) | Manage and debug your pipelines from code, CI or an AI agent | [rudder-iac](https://github.com/rudderlabs/rudder-iac), [rudderstack-mcp](https://github.com/rudderlabs/rudderstack-mcp), [rudder-agent-skills](https://github.com/rudderlabs/rudder-agent-skills) |
| **Go libraries** (15) | Building blocks rudder-server is built on: warehouse clients, Parquet, shared utilities | [rudder-go-kit](https://github.com/rudderlabs/rudder-go-kit), [sqlconnect-go](https://github.com/rudderlabs/sqlconnect-go), [parquet-go](https://github.com/rudderlabs/parquet-go) |

## Also from RudderStack: Lookout

<p align="center">
  <a href="https://www.rudderstack.com/readme-announcement-footer/?utm_source=github&utm_medium=readme&utm_content=rudder-server-announcement-footer">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://www.rudderstack.com/brand/readme/announcement-footer-dark.png">
      <img src="https://www.rudderstack.com/brand/readme/announcement-footer-light.png" alt="Also from RudderStack" width="100%">
    </picture>
  </a>
</p>

**[Lookout](https://www.rudderstack.com/docs/activate/lookout/?utm_source=github&utm_medium=readme&utm_content=rudder-server-lookout-docs)** is a separate RudderStack product for marketing teams: describe a goal to an AI agent and get an audience built on your warehouse data and synced to your ad and engagement tools. **[Try the sandbox →](https://lookout.rudderstack.com/w/lookout-sandbox/join?utm_source=github&utm_medium=readme&utm_content=rudder-server-lookout)**

## Community and contributing

Thank you to the 250+ people who have contributed to RudderStack open source since 2019, across [rudder-server](https://github.com/rudderlabs/rudder-server/graphs/contributors), [rudder-transformer](https://github.com/rudderlabs/rudder-transformer/graphs/contributors), [rudder-sdk-js](https://github.com/rudderlabs/rudder-sdk-js/graphs/contributors) and the rest of [rudderlabs](https://github.com/rudderlabs).

We would love to see you contribute to RudderStack. Get more information on how to contribute [**here**](CONTRIBUTING.md).

- Questions and help: [Slack community](https://www.rudderstack.com/join-rudderstack-slack-community/)
- Bugs and feature requests: [GitHub issues](https://github.com/rudderlabs/rudder-server/issues)
- Security reports: [SECURITY.md](SECURITY.md)

If rudder-server is useful to you, a ⭐ helps more people find it.

## License

RudderStack server is released under the [**Elastic License 2.0**](LICENSE).
