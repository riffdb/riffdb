import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { defineConfig, passthroughImageService } from 'astro/config';
import starlight from '@astrojs/starlight';
import starlightLlmsTxt from 'starlight-llms-txt';
import starlightSidebarTopics from 'starlight-sidebar-topics';
import { topics } from './src/generated/topics.mjs';
import { siteMeta } from './src/generated/site-meta.mjs';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const riffGrammar = JSON.parse(
  fs.readFileSync(path.join(__dirname, 'src/grammars/riff.tmLanguage.json'), 'utf8')
);
const riffqlGrammar = JSON.parse(
  fs.readFileSync(path.join(__dirname, 'src/grammars/riffql.tmLanguage.json'), 'utf8')
);

export default defineConfig({
  site: 'https://docs.riffdb.com',
  outDir: '../target/handbook',
  image: {
    service: passthroughImageService(),
  },
  integrations: [
    starlight({
      title: 'RiffDB',
      description: 'Build and operate contract-first applications with RiffDB.',
      favicon: '/favicon.svg',
      customCss: ['./src/styles/custom.css'],
      social: [
        {
          icon: 'github',
          label: 'GitHub',
          href: 'https://github.com/riffdb/riffdb',
        },
      ],
      components: {
        Head: './src/components/Head.astro',
        PageTitle: './src/components/PageTitle.astro',
        SiteTitle: './src/components/SiteTitle.astro',
      },
      expressiveCode: {
        themes: ['github-dark-default', 'github-light-default'],
        defaultProps: {
          wrap: false,
          overridesByLang: {
            'bash,sh,shell,zsh,console,terminal,text': {
              wrap: true,
              preserveIndent: true,
            },
          },
        },
        shiki: {
          langs: [
            { ...riffGrammar, name: 'riff', aliases: ['riffr', 'riffm'] },
            { ...riffqlGrammar, name: 'riffql', aliases: ['riffq'] },
          ],
        },
      },
      plugins: [
        starlightSidebarTopics(topics, {
          exclude: ['/', '/404'],
        }),
        starlightLlmsTxt({
          projectName: 'RiffDB',
          description: siteMeta.llmsDescription,
          details: siteMeta.llmsDetails,
          promote: [
            'getting-started/what-is-riffdb',
            'getting-started/first-application',
            'getting-started/agent-database-quickstart',
            'reference/agent-skills',
            'sdks/index',
          ],
          customSets: [
            {
              label: 'Quickstarts & Concepts',
              description: 'Core mental model, installation, tutorials, and safety guarantees',
              paths: ['getting-started/**', 'tutorials/**', 'concepts/**', 'vision', 'installation', 'safety-by-construction'],
            },
            {
              label: 'Contract Language & RiffQL',
              description: 'Symbolic .riff contract language, .riffq bounded queries, and versioned grammar references',
              paths: ['contracts/**', 'riffql/**', `${siteMeta.shortSeries}/reference/**`],
            },
            {
              label: 'SDKs & MCP for Agents',
              description: 'Rust, TypeScript, Python, Go clients, MCP cookbook, and installable agent skills',
              paths: ['sdks/**', 'python-driver', 'mcp/**', 'reference/agent-skills'],
            },
            {
              label: 'Operations & Architecture',
              description: 'Deployment, Kubernetes Operator, Raft HA clustering, configuration, backup/restore, and security',
              paths: ['operations/**', 'architecture/**', 'configuration', 'backup-restore', 'security', 'compatibility'],
            },
          ],
          optionalLinks: [
            {
              label: 'Canonical Agent Skill (SKILL.md)',
              url: 'https://docs.riffdb.com/skills/riffdb/SKILL.md',
              description: 'Installable workflow skill identical to `riffdb agent init`',
            },
            {
              label: 'Contract & RiffQL Skill (SKILL.md)',
              url: 'https://docs.riffdb.com/skills/riffdb-contracts/SKILL.md',
              description: 'Authoring guardrails for .riff contracts and .riffq bounded queries',
            },
            {
              label: 'Operations Skill (SKILL.md)',
              url: 'https://docs.riffdb.com/skills/riffdb-operations/SKILL.md',
              description: 'Deployment, Kubernetes Operator, Raft HA, and backup/restore runbook',
            },
            {
              label: 'Agent Skills Discovery Index',
              url: 'https://docs.riffdb.com/skills/index.json',
              description: 'Machine-readable JSON manifest of published RiffDB skills',
            },
            {
              label: 'Rust Client API Docs (Rustdoc)',
              url: 'https://docs.riffdb.com/api/rust/riffdb_client_rust/index.html',
              description: 'Generated Rustdoc for the public riffdb-client-rust crate',
            },
          ],
        }),
      ],
    }),
  ],
});
