#!/usr/bin/env node
/**
 * Synchronize authoritative Markdown documentation from docs/ + docs/SUMMARY.md
 * into the Astro Starlight site (docs-site/src/content/docs/), while generating:
 *   - Starlight frontmatter and normalized links/fences
 *   - Developer-portal splash landing page and tabbed SDK/Agent hub
 *   - Raw Markdown twins (public/<slug>.md) for Copy/View Markdown & agent fetch
 *   - Installable agent skills (public/skills/<name>/SKILL.md + index.json)
 *   - Auto-generated version-specific Contract (.riff) and RiffQL (.riffq) references
 *   - Legacy mdBook .html URL redirects (preserving URL fragments)
 *   - Starlight sidebar-topics configuration derived from docs/SUMMARY.md
 */
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const siteRoot = path.resolve(__dirname, '..');
const repoRoot = path.resolve(siteRoot, '..');
const docsRoot = path.join(repoRoot, 'docs');
const contentRoot = path.join(siteRoot, 'src', 'content', 'docs');
const publicRoot = path.join(siteRoot, 'public');
const generatedRoot = path.join(siteRoot, 'src', 'generated');

function ensureDir(dir) {
  fs.mkdirSync(dir, { recursive: true });
}

function cleanDir(dir) {
  fs.rmSync(dir, { recursive: true, force: true });
  fs.mkdirSync(dir, { recursive: true });
}

function readJson(relPath) {
  return JSON.parse(fs.readFileSync(path.join(repoRoot, relPath), 'utf8'));
}

function yamlString(value) {
  return JSON.stringify(String(value));
}

function escapeHtmlAttr(value) {
  return String(value)
    .replace(/&/g, '&amp;')
    .replace(/"/g, '&quot;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;');
}

/**
 * Parse docs/SUMMARY.md into ordered sections and items.
 */
function parseSummary() {
  const raw = fs.readFileSync(path.join(docsRoot, 'SUMMARY.md'), 'utf8');
  const sections = [];
  let current = { heading: null, items: [] };

  for (const rawLine of raw.split(/\r?\n/)) {
    const line = rawLine.trim();
    if (!line || line === '# Summary') continue;
    const headingMatch = line.match(/^#\s+(.+)$/);
    if (headingMatch) {
      if (current.heading || current.items.length > 0) {
        sections.push(current);
      }
      current = { heading: headingMatch[1].trim(), items: [] };
      continue;
    }
    const itemMatch = line.match(/^-\s+\[([^\]]+)\]\(([^)#]+\.md)(?:#[^)]+)?\)$/);
    if (itemMatch) {
      const label = itemMatch[1].trim();
      const relPosix = path.posix.normalize(itemMatch[2].trim());
      current.items.push({ label, relPosix });
    }
  }
  if (current.heading || current.items.length > 0) {
    sections.push(current);
  }
  return sections;
}

/**
 * Convert a docs-relative Markdown path (e.g. getting-started/FIRST-APPLICATION.md)
 * into a canonical Starlight slug (e.g. getting-started/first-application) and content file path.
 */
function toStarlightRoute(relPosix) {
  if (relPosix === 'README.md') {
    return {
      slug: 'handbook',
      urlPath: '/handbook/',
      contentRel: 'handbook.md',
      rawMdRel: 'handbook.md',
    };
  }
  const lower = relPosix.toLowerCase();
  if (lower.endsWith('/readme.md')) {
    const dir = lower.slice(0, -'/readme.md'.length);
    return {
      slug: dir,
      urlPath: `/${dir}/`,
      contentRel: `${dir}/index.md`,
      rawMdRel: `${dir}.md`,
    };
  }
  const withoutExt = lower.replace(/\.md$/, '');
  return {
    slug: withoutExt,
    urlPath: `/${withoutExt}/`,
    contentRel: `${withoutExt}.md`,
    rawMdRel: `${withoutExt}.md`,
  };
}

/**
 * Extract the leading H1 (if present) and a concise first-paragraph description.
 */
function extractTitleAndDescription(markdown, fallbackTitle) {
  const lines = markdown.split(/\r?\n/);
  let title = fallbackTitle;
  let bodyStart = 0;

  // Skip leading HTML comments and blank lines
  while (bodyStart < lines.length) {
    const trimmed = lines[bodyStart].trim();
    if (!trimmed || /^<!--.*-->$/.test(trimmed)) {
      bodyStart += 1;
      continue;
    }
    break;
  }

  if (bodyStart < lines.length) {
    const h1 = lines[bodyStart].match(/^#\s+(.+)$/);
    if (h1) {
      title = h1[1].trim();
      bodyStart += 1;
      while (bodyStart < lines.length && lines[bodyStart].trim() === '') {
        bodyStart += 1;
      }
    }
  }

  // Gather first non-empty prose paragraph for description
  const paraLines = [];
  let inFence = false;
  for (let i = bodyStart; i < lines.length; i += 1) {
    const trimmed = lines[i].trim();
    if (trimmed.startsWith('```')) {
      inFence = !inFence;
      if (paraLines.length > 0) break;
      continue;
    }
    if (inFence) continue;
    if (!trimmed) {
      if (paraLines.length > 0) break;
      continue;
    }
    if (
      trimmed.startsWith('#') ||
      trimmed.startsWith('|') ||
      trimmed.startsWith('!') ||
      trimmed.startsWith('>') ||
      trimmed.startsWith('- ') ||
      trimmed.startsWith('* ') ||
      /^\d+\.\s/.test(trimmed) ||
      trimmed.startsWith('<!--')
    ) {
      if (paraLines.length > 0) break;
      continue;
    }
    paraLines.push(trimmed);
  }

  let description = paraLines
    .join(' ')
    .replace(/\[([^\]]+)\]\([^)]+\)/g, '$1')
    .replace(/`([^`]+)`/g, '$1')
    .replace(/\*\*([^*]+)\*\*/g, '$1')
    .replace(/\*([^*]+)\*/g, '$1')
    .replace(/\s+/g, ' ')
    .trim();

  if (description.length > 180) {
    description = description.slice(0, 177).replace(/\s+\S*$/, '') + '...';
  }
  if (!description) {
    description = `${title} — RiffDB documentation.`;
  }

  return {
    title,
    description,
    bodyWithoutH1: lines.slice(bodyStart).join('\n'),
  };
}

/**
 * Rewrite relative links, image URLs, and mdBook-style code fences while
 * leaving fenced code blocks and standalone inline code spans untouched.
 * Handles multi-line Markdown links and backtick code inside link labels
 * such as [`riffdb`](../reference/CLI.md).
 */
function transformMarkdown(markdown, sourceRelPosix, routeMap) {
  const sourceDir = path.posix.dirname(sourceRelPosix);
  const lines = markdown.split(/\r?\n/);
  const blocks = [];
  let proseBuf = [];
  let inFence = false;
  let fenceChar = '';
  let fenceLen = 0;

  const flushProse = () => {
    if (proseBuf.length > 0) {
      blocks.push(transformProseChunk(proseBuf.join('\n'), sourceDir, routeMap));
      proseBuf = [];
    }
  };

  for (const line of lines) {
    const fenceOpen = line.match(/^(\s*)(`{3,}|~{3,})(.*)$/);
    if (!inFence && fenceOpen) {
      flushProse();
      inFence = true;
      fenceChar = fenceOpen[2][0];
      fenceLen = fenceOpen[2].length;
      const info = fenceOpen[3].trim();
      const commaLang = info.match(/^([a-z0-9_+-]+)(?:,[\w-]+)+$/i);
      if (commaLang) {
        blocks.push(`${fenceOpen[1]}${fenceOpen[2]}${commaLang[1].toLowerCase()}`);
      } else if (info.toLowerCase() === 'lalrpop') {
        blocks.push(`${fenceOpen[1]}${fenceOpen[2]}txt`);
      } else {
        blocks.push(line);
      }
      continue;
    }
    if (inFence) {
      const fenceClose = line.match(/^(\s*)(`{3,}|~{3,})\s*$/);
      if (fenceClose && fenceClose[2][0] === fenceChar && fenceClose[2].length >= fenceLen) {
        inFence = false;
        fenceChar = '';
        fenceLen = 0;
      }
      blocks.push(line);
      continue;
    }
    proseBuf.push(line);
  }
  flushProse();

  return blocks.join('\n');
}

function rewriteLinkTarget(target, sourceDir, routeMap) {
  if (
    target.startsWith('http://') ||
    target.startsWith('https://') ||
    target.startsWith('mailto:') ||
    target.startsWith('#') ||
    target.startsWith('/')
  ) {
    return target;
  }
  const hashIdx = target.indexOf('#');
  const pathPart = hashIdx >= 0 ? target.slice(0, hashIdx) : target;
  const hashPart = hashIdx >= 0 ? target.slice(hashIdx) : '';
  if (!pathPart) return target;

  const resolved = path.posix.normalize(
    sourceDir === '.' ? pathPart : path.posix.join(sourceDir, pathPart)
  );

  if (resolved.startsWith('api/rust/')) {
    return `/${resolved}${hashPart}`;
  }
  if (resolved.startsWith('assets/')) {
    return `/${resolved}${hashPart}`;
  }
  if (resolved.endsWith('.md')) {
    const mapped = routeMap.get(resolved) || routeMap.get(resolved.toLowerCase());
    if (mapped) {
      return `${mapped.urlPath}${hashPart}`;
    }
  }
  // Directory links (e.g. ../contracts/ or examples/museum/)
  const cleanDir = resolved.replace(/\/+$/, '');
  const dirReadme = routeMap.get(`${cleanDir}/README.md`) || routeMap.get(`${cleanDir.toLowerCase()}/readme.md`);
  if (dirReadme) {
    return `${dirReadme.urlPath}${hashPart}`;
  }
  const absCandidate = path.join(docsRoot, cleanDir);
  if (fs.existsSync(absCandidate)) {
    const isDir = fs.statSync(absCandidate).isDirectory();
    return `/${cleanDir}${isDir ? '/' : ''}${hashPart}`;
  }
  return target;
}

function transformProseChunk(text, sourceDir, routeMap) {
  // Match either a standalone inline code span (`...`) OR a Markdown link/image
  // whose label may itself contain inline code spans (`...`) or newlines.
  const tokenRe =
    /(`+)([\s\S]*?)\1|(!?\[(?:`[^`]*`|\\.|[^\]\\])*\])\(([^)\s]+)([^)]*)\)/g;
  return text.replace(tokenRe, (full, backticks, _codeBody, label, target, rest) => {
    if (backticks) return full;
    const rewritten = rewriteLinkTarget(target, sourceDir, routeMap);
    return `${label}(${rewritten}${rest})`;
  });
}

function buildRedirectHtml(targetUrl, legacyPath) {
  const escaped = escapeHtmlAttr(targetUrl);
  return `<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <title>Redirecting to ${escaped}</title>
  <meta http-equiv="refresh" content="0; url=${escaped}">
  <link rel="canonical" href="https://docs.riffdb.com${escaped}">
  <meta name="robots" content="noindex">
  <script>
    (function () {
      var target = ${JSON.stringify(targetUrl)};
      if (window.location.hash) {
        target += window.location.hash;
      }
      window.location.replace(target);
    })();
  </script>
</head>
<body data-pagefind-ignore>
  <p>Moved permanently from <code>${escapeHtmlAttr(legacyPath)}</code> to <a href="${escaped}">${escaped}</a>.</p>
</body>
</html>
`;
}

function writeRawMd(relPath, content) {
  const fullPath = path.join(publicRoot, relPath);
  ensureDir(path.dirname(fullPath));
  fs.writeFileSync(fullPath, content.endsWith('\n') ? content : `${content}\n`, 'utf8');
}

function writeContentPage(relPath, content) {
  const fullPath = path.join(contentRoot, relPath);
  ensureDir(path.dirname(fullPath));
  fs.writeFileSync(fullPath, content.endsWith('\n') ? content : `${content}\n`, 'utf8');
}

function writeRedirect(relHtmlPath, targetUrl) {
  const fullPath = path.join(publicRoot, relHtmlPath);
  ensureDir(path.dirname(fullPath));
  fs.writeFileSync(fullPath, buildRedirectHtml(targetUrl, `/${relHtmlPath}`), 'utf8');
}

/**
 * Extract rule names from a Tree-sitter grammar.js for reference docs.
 */
function extractGrammarRules(relPath) {
  const src = fs.readFileSync(path.join(repoRoot, relPath), 'utf8');
  const rulesIdx = src.indexOf('rules:');
  if (rulesIdx < 0) return [];
  const body = src.slice(rulesIdx);
  const rules = [];
  for (const match of body.matchAll(/^\s{4}([a-z][a-z0-9_]*)\s*:\s*(?:\(?\$\)?|\(?_\)?)\s*=>/gm)) {
    rules.push(match[1]);
  }
  const unique = [...new Set(rules)];
  if (unique.length === 0) {
    throw new Error(`Failed to extract any grammar productions from ${relPath}`);
  }
  return unique;
}

function formatCodeChips(items) {
  return items.map((item) => `\`${item}\``).join(', ');
}

function generateVersionedLanguageReferences(version, series, shortSeries) {
  const riffKeywords = readJson('clients/editor/tree-sitter-riff/keywords.json');
  const riffqlKeywords = readJson('clients/editor/tree-sitter-riffql/keywords.json');
  const riffRules = extractGrammarRules('clients/editor/tree-sitter-riff/grammar.js');
  const riffqlRules = extractGrammarRules('clients/editor/tree-sitter-riffql/grammar.js');

  const riffTypes = [
    'bool',
    'bytes',
    'date',
    'decimal',
    'i64',
    'list',
    'money',
    'optional',
    'string',
    'timestamp',
    'u64',
    'uuid',
    'vector',
  ];
  const riffDeclarations = [
    'aggregate',
    'child',
    'columnar_projection',
    'command',
    'contract',
    'entity',
    'enum',
    'event',
    'field',
    'index',
    'input',
    'key',
    'measure',
    'module',
    'pattern_index',
    'policy',
    'projection',
    'query',
    'relationship',
    'role',
    'root',
    'saga',
    'service',
    'state_machine',
    'step',
    'text_index',
    'unique',
    'vector_field',
    'workflow',
  ];
  const riffTxKeywords = [
    'allow',
    'apply',
    'bulk',
    'checked_by',
    'claim',
    'compensate',
    'conflict_key',
    'create',
    'decide',
    'delete',
    'delete_policy',
    'else',
    'emit',
    'expire',
    'fence',
    'fencing_token',
    'for',
    'idempotency_key',
    'init_or_mutate',
    'initialize',
    'invariant',
    'mutate',
    'observe_or_initialize',
    'on',
    'overwrite',
    'partition_by',
    'reject',
    'release',
    'renew',
    'require',
    'return',
    'set',
    'transition',
    'when',
    'where',
  ];
  const riffOther = riffKeywords.filter(
    (k) =>
      !riffTypes.includes(k) &&
      !riffDeclarations.includes(k) &&
      !riffTxKeywords.includes(k) &&
      !['true', 'false', 'null'].includes(k)
  );

  const contractRefBody = `This version-specific reference is automatically generated from the RiffDB **${shortSeries}** (\`${version}\`) compiler and Tree-sitter grammar (\`clients/editor/tree-sitter-riff/\`). For narrative guides and authoring examples, see the [Contract Language Overview](/contracts/) and [Authoring Reference](/contracts/authoring/).

## Release Scope

| Property | Value |
|---|---|
| Release series | \`${series}\` (pinned build \`${version}\`) |
| File extensions | \`.riff\` (contracts), \`.riffr\` (reactive modules) |
| Reserved keyword count | **${riffKeywords.length}** |
| Lexical grammar productions | **${riffRules.length}** |

## Scalar & Generic Types

${formatCodeChips(riffTypes)}

## Declaration Keywords

${formatCodeChips(riffDeclarations)}

## Transaction, Concurrency & Policy Keywords

${formatCodeChips(riffTxKeywords)}

## Literals & Modifiers

- **Literals:** \`true\`, \`false\`, \`null\`
- **Additional keywords & options:** ${formatCodeChips(riffOther)}

## Canonical Transaction Example (\`${shortSeries}\`)

\`\`\`riff
contract BudgetControl version 1 {
  entity Account {
    key (org_id: string<64>, account_id: string<64>)
    field balance_cents: i64
    field status: string<16>
    delete_policy restrict
  }

  aggregate Accounts {
    root Account
    partition_by org_id
    conflict_key (org_id, account_id)
  }

  command DebitAccount {
    input request_id: string<128>
    input org_id: string<64>
    input account_id: string<64>
    input amount_cents: i64
    idempotency_key request_id

    mutate Account(org_id, account_id) as account else AccountMissing {}
    require positive_amount: amount_cents > 0 else InvalidAmount {}
    require sufficient_funds: account.balance_cents >= amount_cents else InsufficientFunds {
      available_cents: account.balance_cents
    }

    set account.balance_cents = account.balance_cents - amount_cents checked_by sufficient_funds
    return AccountDebited { remaining_cents: account.balance_cents }
  }
}
\`\`\`

## Lexical Grammar Productions

Generated directly from \`clients/editor/tree-sitter-riff/grammar.js\`:

${formatCodeChips(riffRules)}
`;

  const riffqlAggs = [
    'collect',
    'collect_distinct',
    'count',
    'count_distinct',
    'count_distinct_present',
    'count_present',
    'exact_count',
    'max',
    'mean',
    'median',
    'min',
    'p50',
    'p90',
    'p95',
    'p99',
    'stddev',
    'sum',
    'variance',
  ];
  const riffqlSearch = [
    'contains',
    'ends_with',
    'fuzzy',
    'hybrid_rrf_snippets_v1',
    'hybrid_rrf_v1',
    'ilike',
    'like',
    'matches_regex',
    'matching',
    'nearest',
    'not_ilike',
    'not_like',
    'phrase',
    'prefix',
    'proximity',
    'riff_bm25_snippets_v1',
    'riff_bm25_v1',
    'starts_with',
  ];
  const riffqlClauses = [
    'after',
    'as',
    'asc',
    'by',
    'causal',
    'desc',
    'else',
    'first',
    'for',
    'freshness',
    'from',
    'group',
    'having',
    'last',
    'many',
    'max_lag_ms',
    'max_wait_ms',
    'nulls',
    'offset',
    'one',
    'order',
    'outcomes',
    'projected',
    'query',
    'return',
    'source',
    'take',
    'using',
    'when',
    'where',
    'with',
    'within',
  ];
  const riffqlOther = riffqlKeywords.filter(
    (k) => !riffqlAggs.includes(k) && !riffqlSearch.includes(k) && !riffqlClauses.includes(k)
  );

  const riffqlRefBody = `This version-specific reference is automatically generated from the RiffDB **${shortSeries}** (\`${version}\`) RiffQL parser and Tree-sitter grammar (\`clients/editor/tree-sitter-riffql/\`). For full query authoring guidance, see [RiffQL Language](/riffql/language/) and [Planning and Bounds](/riffql/planning/).

## Release Scope

| Property | Value |
|---|---|
| Release series | \`${series}\` (pinned build \`${version}\`) |
| File extensions | \`.riffq\`, \`.riffql\` |
| Keyword & built-in count | **${riffqlKeywords.length}** |
| Lexical grammar productions | **${riffqlRules.length}** |

## Query Clauses & Freshness Qualifiers

${formatCodeChips(riffqlClauses)}

## Aggregates & Statistical Measures

${formatCodeChips(riffqlAggs)}

## Text, Pattern & Vector Search Functions

${formatCodeChips(riffqlSearch)}

## Types, Time Buckets & Additional Keywords

${formatCodeChips(riffqlOther)}

## Canonical Bounded Query Example (\`${shortSeries}\`)

\`\`\`riffql
query ListOpenTickets(
    $org_id: Ticket.org_id,
    $limit: Limit<25> = 25,
    $after: Cursor?,
) {
    many tickets from Ticket
        where org_id == $org_id
          && status == "open"
        order by updated_at desc, ticket_id asc
        take $limit after $after
        else IntegrityFailure

    return Found {
        tickets: tickets {
            ticket_id title priority updated_at
        }
    }
    outcomes Found | IntegrityFailure
}
\`\`\`

## Lexical Grammar Productions

Generated directly from \`clients/editor/tree-sitter-riffql/grammar.js\`:

${formatCodeChips(riffqlRules)}
`;

  const versionsBody = `RiffDB publishes version-scoped language, CLI, and Rust API references tied to each release series.

## Active Release Series

| Series | Pinned Build | Contract Language | RiffQL | CLI & Rust API | Status |
|---|---|---|---|---|---|
| **${shortSeries}** (\`${series}\`) | \`${version}\` | [${shortSeries} Contract Reference](/${shortSeries}/reference/contract-language/) | [${shortSeries} RiffQL Reference](/${shortSeries}/reference/riffql/) | [CLI Reference](/reference/cli/) · [Rust API](/reference/rust-api/) | Current |

## Versioning Policy

- All language grammar tables on versioned reference pages are generated directly from the checked-in Tree-sitter and compiler artifacts at build time.
- Breaking changes to contract syntax, RiffQL, wire envelopes, or storage formats are gated by the compatibility and retirement rules in [Compatibility](/compatibility/) and [Versioning and Retirement](/versioning-and-retirement/).
`;

  // Write Starlight content pages + raw Markdown twins
  const contractSlug = `${shortSeries}/reference/contract-language`;
  const riffqlSlug = `${shortSeries}/reference/riffql`;
  const contractRel = `${contractSlug}.md`;
  const riffqlRel = `${riffqlSlug}.md`;
  const versionsRel = 'reference/versions.md';

  writeContentPage(
    contractRel,
    `---\ntitle: ${yamlString(`Contract Language Reference (${shortSeries})`)}\nslug: ${yamlString(contractSlug)}\ndescription: ${yamlString(`Auto-generated ${shortSeries} (.riff) contract language types, keywords, transaction syntax, and grammar productions.`)}\nsidebar:\n  badge:\n    text: ${yamlString(shortSeries)}\n    variant: tip\n---\n\n${contractRefBody}`
  );
  writeRawMd(contractRel, `# Contract Language Reference (${shortSeries})\n\n${contractRefBody}`);

  writeContentPage(
    riffqlRel,
    `---\ntitle: ${yamlString(`RiffQL Reference (${shortSeries})`)}\nslug: ${yamlString(riffqlSlug)}\ndescription: ${yamlString(`Auto-generated ${shortSeries} (.riffq) query clauses, aggregates, search functions, and grammar productions.`)}\nsidebar:\n  badge:\n    text: ${yamlString(shortSeries)}\n    variant: tip\n---\n\n${riffqlRefBody}`
  );
  writeRawMd(riffqlRel, `# RiffQL Reference (${shortSeries})\n\n${riffqlRefBody}`);

  writeContentPage(
    versionsRel,
    `---\ntitle: "Versioned References"\ndescription: "Version-specific RiffDB language, CLI, and API references by release series."\n---\n\n${versionsBody}`
  );
  writeRawMd(versionsRel, `# Versioned References\n\n${versionsBody}`);
}

function generateAgentSkillsAndDocs(version, shortSeries) {
  const canonicalSkillPath = path.join(repoRoot, 'crates/riffdb-cli/assets/agent/SKILL.md');
  const canonicalSkill = fs.readFileSync(canonicalSkillPath, 'utf8');
  const riffKeywords = readJson('clients/editor/tree-sitter-riff/keywords.json');
  const riffqlKeywords = readJson('clients/editor/tree-sitter-riffql/keywords.json');

  const contractsSkill = `---
name: riffdb-contracts
description: Author safe, bounded RiffDB .riff contracts, invariants, migrations, and .riffq named queries for ${shortSeries}.
---

# RiffDB Contract & RiffQL Authoring Skill (${shortSeries})

## Non-negotiable authoring rules

1. Every write goes through a compiled \`command\` or \`bulk command\` with an explicit \`idempotency_key\`.
2. Every \`mutate\` field update must either be a same-field delta or carry \`checked_by <RequirementName>\` (use \`overwrite\` on \`init_or_mutate\` only for intentional unconditional replacement).
3. Every child entity of an \`aggregate\` must share the root entity's key prefix.
4. Every \`many\` query in \`.riffq\` must declare an explicit \`Limit<N>\`, \`order by\`, and cursor continuation (\`take $limit after $after\`).
5. Register every command and query in the target role(s) in \`riffdb.application.json\` before running \`riffdb generate\`.

## Verification loop

\`\`\`bash
riffdb application lock --write riffdb.application.json
riffdb application lock --check riffdb.application.json
riffdb dev --seed --run
\`\`\`

## ${shortSeries} Language Inventories

- **Contract keywords (${riffKeywords.length}):** ${formatCodeChips(riffKeywords.slice(0, 40))}, ... (full list: https://docs.riffdb.com/${shortSeries}/reference/contract-language.md)
- **RiffQL keywords (${riffqlKeywords.length}):** ${formatCodeChips(riffqlKeywords.slice(0, 40))}, ... (full list: https://docs.riffdb.com/${shortSeries}/reference/riffql.md)
`;

  const opsSkill = `---
name: riffdb-operations
description: Deploy, configure, monitor, back up, and operate RiffDB ${shortSeries} clusters (systemd, Helm, Kubernetes Operator, multi-DB, Raft HA).
---

# RiffDB Operations Skill (${shortSeries})

## Deployment topologies

- **Single-node systemd:** https://docs.riffdb.com/operations/production-deployment.md
- **Standalone Helm chart:** https://docs.riffdb.com/operations/helm-operations.md
- **HA Raft clusters & multi-DB pools (Kubernetes Operator):** https://docs.riffdb.com/operations/kubernetes-operator.md
- **Multi-database administration (1..=512 DBs):** https://docs.riffdb.com/operations/multiple-databases.md

## Operational safety invariants

- Listeners bind to loopback or verified TLS only; never embed credentials in URIs or source files.
- Always run \`riffdb application check\` and verify exact lock hashes before promoting an application rollout.
- Offline destructive restore rotates \`history_incarnation\` and invalidates prior cursors, locators, and idempotency records from the destroyed suffix.
- Consult https://docs.riffdb.com/backup-restore.md and https://docs.riffdb.com/security.md before executing failover or restore procedures.
`;

  const skillManifest = {
    schema: 'riffdb.agent-skills/v1',
    version,
    series: shortSeries,
    skills: [
      {
        name: 'riffdb',
        title: 'RiffDB Application Workflow (Canonical)',
        description: 'Safely author and operate a RiffDB project using generated SDKs, exact locks, and MCP.',
        url: 'https://docs.riffdb.com/skills/riffdb/SKILL.md',
        path: '/skills/riffdb/SKILL.md',
        cli_install: 'riffdb agent init',
      },
      {
        name: 'riffdb-contracts',
        title: 'RiffDB Contract & RiffQL Authoring',
        description: `Author safe, bounded .riff contracts, invariants, and .riffq named queries for ${shortSeries}.`,
        url: 'https://docs.riffdb.com/skills/riffdb-contracts/SKILL.md',
        path: '/skills/riffdb-contracts/SKILL.md',
      },
      {
        name: 'riffdb-operations',
        title: 'RiffDB Operations & Kubernetes HA',
        description: `Deploy, configure, back up, and operate RiffDB ${shortSeries} services and Raft clusters.`,
        url: 'https://docs.riffdb.com/skills/riffdb-operations/SKILL.md',
        path: '/skills/riffdb-operations/SKILL.md',
      },
    ],
  };

  // Publish raw skill artifacts into public/skills/
  writeRawMd('skills/riffdb/SKILL.md', canonicalSkill);
  writeRawMd('skills/riffdb-contracts/SKILL.md', contractsSkill);
  writeRawMd('skills/riffdb-operations/SKILL.md', opsSkill);
  const manifestPath = path.join(publicRoot, 'skills', 'index.json');
  ensureDir(path.dirname(manifestPath));
  fs.writeFileSync(manifestPath, JSON.stringify(skillManifest, null, 2) + '\n', 'utf8');

  // Generate interactive Starlight MDX page for Agent Skills
  const skillsMdx = `---
title: "Installable Agent Skills"
description: "Install canonical RiffDB SKILL.md packs into Claude Code, Codex, Cursor, or any Agent Skills-compatible coding agent."
sidebar:
  badge:
    text: "Agents"
    variant: "note"
---

import { Tabs, TabItem, Card, CardGrid } from '@astrojs/starlight/components';

RiffDB publishes machine-readable **Agent Skills** (\`SKILL.md\`) generated directly from the same bounded source as \`riffdb agent init\` and the compiler grammar inventories.

## Install into your agent

<Tabs syncKey="agent-tool">
  <TabItem label="RiffDB CLI (Recommended)">
    Initialize project-local rails (\`.agents/skills/riffdb/SKILL.md\`, managed \`AGENTS.md\` section, and \`.mcp.json\`) directly from a repository containing \`riffdb.toml\`:

    \`\`\`bash
    riffdb agent init
    \`\`\`
  </TabItem>
  <TabItem label="Claude Code">
    \`\`\`bash
    mkdir -p .claude/skills/riffdb
    curl -fsSL https://docs.riffdb.com/skills/riffdb/SKILL.md -o .claude/skills/riffdb/SKILL.md
    \`\`\`
  </TabItem>
  <TabItem label="Codex / Open Agents">
    \`\`\`bash
    mkdir -p .agents/skills/riffdb .agents/skills/riffdb-contracts
    curl -fsSL https://docs.riffdb.com/skills/riffdb/SKILL.md -o .agents/skills/riffdb/SKILL.md
    curl -fsSL https://docs.riffdb.com/skills/riffdb-contracts/SKILL.md -o .agents/skills/riffdb-contracts/SKILL.md
    \`\`\`
  </TabItem>
  <TabItem label="Cursor">
    \`\`\`bash
    mkdir -p .cursor/skills/riffdb
    curl -fsSL https://docs.riffdb.com/skills/riffdb/SKILL.md -o .cursor/skills/riffdb/SKILL.md
    \`\`\`
  </TabItem>
</Tabs>

## Published Skill Packs (\`${version}\`)

<CardGrid>
  <Card title="riffdb (Canonical)" icon="star">
    Core workflow rails, exact lock review, generated SDK usage, and uncertainty recovery — identical to \`riffdb agent init\`.

    [Download raw SKILL.md](/skills/riffdb/SKILL.md)
  </Card>
  <Card title="riffdb-contracts" icon="document">
    Authoring rules for \`.riff\` entities, invariants, bounded commands, and \`.riffq\` queries tied to the \`${shortSeries}\` compiler.

    [Download raw SKILL.md](/skills/riffdb-contracts/SKILL.md)
  </Card>
  <Card title="riffdb-operations" icon="rocket">
    Production systemd, Helm, Kubernetes Operator, multi-DB pools, Raft HA failover, and backup/restore safety checks.

    [Download raw SKILL.md](/skills/riffdb-operations/SKILL.md)
  </Card>
  <Card title="Machine Discovery Index" icon="setting">
    JSON manifest listing every skill pack, version, and canonical URL for automated installers.

    [View /skills/index.json](/skills/index.json)
  </Card>
</CardGrid>

## LLM Context Endpoints

Every documentation page on \`docs.riffdb.com\` also exposes:

- **\`/llms.txt\`** — structured site index with RiffDB's workflow and safety invariants ([open /llms.txt](/llms.txt))
- **\`/llms-full.txt\`** — complete compiled handbook in one Markdown document ([open /llms-full.txt](/llms-full.txt))
- **\`/llms-small.txt\`** — condensed core guide for tight context budgets ([open /llms-small.txt](/llms-small.txt))
- **Per-page raw Markdown** — click **Copy Markdown** or **View raw .md** at the top of any page, or append \`.md\` to its canonical path (and discoverable via \`<link rel="alternate" type="text/markdown">\`).
`;

  writeContentPage('reference/agent-skills.mdx', skillsMdx);
  writeRawMd(
    'reference/agent-skills.md',
    `# Installable Agent Skills\n\nInstall canonical RiffDB \`SKILL.md\` packs into Claude Code, Codex, Cursor, or any Agent Skills-compatible coding agent.\n\n## Recommended CLI install\n\n\`\`\`bash\nriffdb agent init\n\`\`\`\n\n## Published Skill Packs (${version})\n\n- **riffdb**: https://docs.riffdb.com/skills/riffdb/SKILL.md\n- **riffdb-contracts**: https://docs.riffdb.com/skills/riffdb-contracts/SKILL.md\n- **riffdb-operations**: https://docs.riffdb.com/skills/riffdb-operations/SKILL.md\n- **Skill Index JSON**: https://docs.riffdb.com/skills/index.json\n\n## LLM Context Endpoints\n\n- https://docs.riffdb.com/llms.txt\n- https://docs.riffdb.com/llms-full.txt\n- https://docs.riffdb.com/llms-small.txt\n`
  );
}

function generateSdksHub(version, shortSeries) {
  const sdksMdx = `---
title: "SDKs, CLI & MCP Overview"
description: "Connect to RiffDB from Rust, TypeScript, Python, Go, the CLI, or native MCP using one locked contract and shared Rust driver semantics."
---

import { Tabs, TabItem, LinkCard, CardGrid } from '@astrojs/starlight/components';

RiffDB generates typed application clients offline from a single locked contract (\`riffdb.application.lock.json\`). Every language runtime shares the same Rust driver boundary — TLS trust verification, bounded retries, idempotency keys, and causal freshness semantics are never reimplemented per language.

## Scaffold & Run by Language

<Tabs syncKey="lang">
  <TabItem label="Rust">
    \`\`\`bash
    riffdb new item-desk --language rust
    cd item-desk
    riffdb dev --seed --run
    \`\`\`

    \`\`\`rust
    let outcome = client
        .create_item(CreateItemInput {
            request_id: request_id.clone(),
            item_id,
            title: "Ship RiffDB docs".into(),
        })
        .await?;
    \`\`\`
  </TabItem>
  <TabItem label="TypeScript">
    \`\`\`bash
    riffdb new item-desk --language typescript
    cd item-desk
    npm ci
    riffdb dev --seed --run
    \`\`\`

    \`\`\`typescript
    const result = await client.createItem({
      requestId,
      itemId,
      title: 'Ship RiffDB docs',
    });
    \`\`\`
  </TabItem>
  <TabItem label="Python">
    \`\`\`bash
    riffdb new item-desk --language python
    cd item-desk
    riffdb dev --seed --run
    \`\`\`

    \`\`\`python
    result = client.create_item(
        CreateItemInput(
            request_id=request_id,
            item_id=item_id,
            title="Ship RiffDB docs",
        )
    )
    \`\`\`
  </TabItem>
  <TabItem label="Go">
    \`\`\`bash
    riffdb new item-desk --language go
    cd item-desk
    riffdb dev --seed --run
    \`\`\`

    \`\`\`go
    res, err := client.CreateItem(ctx, generated.CreateItemInput{
        RequestID: requestID,
        ItemID:    itemID,
        Title:     "Ship RiffDB docs",
    })
    \`\`\`
  </TabItem>
  <TabItem label="CLI">
    \`\`\`bash
    riffdb init item-desk --generator typescript --starter
    riffdb generate
    riffdb dev --exec 'riffdb --endpoint "$RIFFDB_ENDPOINT" \\
      --credential-file "$RIFFDB_CREDENTIAL_FILE" \\
      query run-named ItemPage --contract-lineage ItemDesk --contract-version 1 \\
      --param item_id=018f0f8b-7c6d-7e31-8a4f-2c2d37a52b10'
    \`\`\`
  </TabItem>
  <TabItem label="MCP">
    \`\`\`bash
    # Install project-local agent rails and MCP server entry
    riffdb agent init
    \`\`\`

    Agents discover the deployed, role-filtered tool catalog automatically and read \`riffdb://application/guide\` for live, authorization-scoped usage instructions — never raw storage access.
  </TabItem>
</Tabs>

## Deep-Dive Guides

<CardGrid>
  <LinkCard title="Rust Applications" description="First-party async Rust client (riffdb-client-rust) and generated typed facades." href="/sdks/rust/" />
  <LinkCard title="TypeScript Applications" description="Typed TypeScript SDK backed by @riffdb/client and the shared Rust driver host." href="/getting-started/typescript-applications/" />
  <LinkCard title="Python Applications" description="Native Python client (riffdb-application) with sync and async transports." href="/python-driver/" />
  <LinkCard title="Go Applications" description="Generated Go application package communicating over the verified driver host." href="/sdks/go/" />
  <LinkCard title="MCP for Agents" description="Expose compiled commands and bounded queries directly as policy-filtered MCP tools." href="/mcp/agent-cookbook/" />
  <LinkCard title="Driver & CLI Packages" description="npm, PyPI, crates.io, Go modules, and standalone release archives for ${version}." href="/getting-started/package-installation/" />
</CardGrid>

Looking for compiler-generated grammar tables? Jump to the [${shortSeries} Contract Language Reference](/${shortSeries}/reference/contract-language/) or [${shortSeries} RiffQL Reference](/${shortSeries}/reference/riffql/).
`;

  writeContentPage('sdks/index.mdx', sdksMdx);
  writeRawMd(
    'sdks.md',
    `# SDKs, CLI & MCP Overview\n\nRiffDB generates typed application clients offline from one locked contract (\`riffdb.application.lock.json\`) across Rust, TypeScript, Python, Go, CLI, and native MCP.\n\n- Rust: https://docs.riffdb.com/sdks/rust/\n- TypeScript: https://docs.riffdb.com/getting-started/typescript-applications/\n- Python: https://docs.riffdb.com/python-driver/\n- Go: https://docs.riffdb.com/sdks/go/\n- MCP: https://docs.riffdb.com/mcp/agent-cookbook/\n- Packages (${version}): https://docs.riffdb.com/getting-started/package-installation/\n`
  );
}

function generateSplashHome(version, series, shortSeries, routeMap) {
  const homeMdx = `---
title: "RiffDB Documentation"
description: "Contract-first operational database platform with compiled transactions, bounded queries, native MCP, and safe-by-construction SDKs."
template: splash
hero:
  title: "RiffDB Developer Portal"
  tagline: "A fast, standalone operational database where your schema, transactions, queries, and agent tools are compiled together."
  image:
    file: ../../assets/riffdb-mark.svg
    alt: "RiffDB logo mark"
  actions:
    - text: "Get Started"
      link: /getting-started/first-application/
      icon: right-arrow
      variant: primary
    - text: "Agent Quickstart & Skills"
      link: /reference/agent-skills/
      icon: star
      variant: secondary
    - text: "Languages & SDKs"
      link: /sdks/
      icon: laptop
      variant: minimal
---

import { Card, CardGrid, LinkCard, Tabs, TabItem } from '@astrojs/starlight/components';

## One Contract, Every Runtime

Define your data model, state transitions, and queries once. RiffDB compiles them into a single locked schema and generates typed clients for **Rust**, **TypeScript**, **Python**, **Go**, **CLI**, and **MCP** — so concurrency checks, retries, and permissions live in the database instead of hand-written boilerplate.

<Tabs syncKey="lang">
  <TabItem label="Contract (.riff)">
    \`\`\`riff
    contract TaskTracker version 1 {
      entity Task {
        key (workspace: string<64>, task_id: uuid)
        field title: string<200>
        field completed: bool
        delete_policy restrict
      }

      aggregate Tasks {
        root Task
        partition_by workspace
        conflict_key (workspace, task_id)
      }

      command CompleteTask {
        input request_id: string<128>
        input workspace: string<64>
        input task_id: uuid
        idempotency_key request_id

        mutate Task(workspace, task_id) as task else TaskMissing {}
        require still_open: !task.completed else AlreadyCompleted {}
        set task.completed = true checked_by still_open
        return TaskCompleted { task_id: task.task_id }
      }
    }
    \`\`\`
  </TabItem>
  <TabItem label="Query (.riffq)">
    \`\`\`riffql
    query ListOpenTasks(
        $workspace: Task.workspace,
        $limit: Limit<25> = 25,
        $after: Cursor?,
    ) {
        many tasks from Task
            where workspace == $workspace && completed == false
            order by task_id asc
            take $limit after $after
            else IntegrityFailure

        return Found {
            tasks: tasks { task_id title completed }
        }
        outcomes Found | IntegrityFailure
    }
    \`\`\`
  </TabItem>
  <TabItem label="Rust">
    \`\`\`bash
    riffdb new task-tracker --language rust && cd task-tracker
    riffdb dev --seed --run
    \`\`\`
  </TabItem>
  <TabItem label="TypeScript">
    \`\`\`bash
    riffdb new task-tracker --language typescript && cd task-tracker
    npm ci && riffdb dev --seed --run
    \`\`\`
  </TabItem>
  <TabItem label="Python">
    \`\`\`bash
    riffdb new task-tracker --language python && cd task-tracker
    riffdb dev --seed --run
    \`\`\`
  </TabItem>
  <TabItem label="Go">
    \`\`\`bash
    riffdb new task-tracker --language go && cd task-tracker
    riffdb dev --seed --run
    \`\`\`
  </TabItem>
  <TabItem label="CLI & MCP">
    \`\`\`bash
    # Install project-local agent rails (.agents/skills/riffdb/SKILL.md + .mcp.json)
    riffdb agent init
    # Verify lock and run ephemeral local dev environment
    riffdb generate && riffdb dev --seed --run
    \`\`\`
  </TabItem>
</Tabs>

## Why Teams & Agents Build on RiffDB (${series})

<CardGrid>
  <Card title="Compiled Transactions & Invariants" icon="approve-check-circle">
    Business invariants are checked inside the commit coordinator under concurrency. Retries keep one idempotency key and recover the exact committed outcome.
  </Card>
  <Card title="Bounded Queries & Projections" icon="magnifier">
    Every RiffQL query executes against one authoritative snapshot with compiler-proven scan bounds, plus explicit causal freshness over columnar, text, and vector projections.
  </Card>
  <Card title="Native Agent-First Boundary" icon="puzzle">
    Policy-filtered MCP tools, live \`riffdb://application/guide\`, installable \`SKILL.md\` packs, \`llms.txt\`, and raw Markdown endpoints on every doc page.
  </Card>
  <Card title="HA Clustering & Kubernetes Operator" icon="rocket">
    Single-node or 3-/5-voter Raft HA clusters, up to 512 isolated databases per daemon with idle hibernation, S3 backups/PITR, and a first-party Rust Kubernetes Operator.
  </Card>
</CardGrid>

## The Application Boundary

![RiffDB application boundary](/assets/application-boundary.svg)

CLI, generated clients, gRPC, and MCP all enter the same application service and authorization boundary. MCP is never a privileged storage bypass.

## Explore the Portal

<CardGrid>
  <LinkCard title="What RiffDB Is" description="Understand contract-first state, atomic commits, and safety by construction." href="/getting-started/what-is-riffdb/" />
  <LinkCard title="Installation & Packages" description="Install riffdb, riffdbd, and typed SDKs for Rust, TypeScript, Python, and Go." href="/installation/" />
  <LinkCard title="Your First Application" description="Step-by-step tutorial building a locked contract, queries, and typed client." href="/getting-started/first-application/" />
  <LinkCard title="${shortSeries} Language References" description="Auto-generated .riff contract and .riffq query syntax, types, and grammar tables." href="/${shortSeries}/reference/contract-language/" />
  <LinkCard title="Kubernetes Operator & HA" description="Run multi-database pools, Raft consensus clusters, and automated backups." href="/operations/kubernetes-operator/" />
  <LinkCard title="PostgreSQL Safety Comparison" description="Side-by-side comparison of concurrency, idempotency, and agent guardrails." href="/tutorials/postgresql-comparison/" />
  <LinkCard title="Installable Agent Skills & llms.txt" description="Add RiffDB SKILL.md packs to Claude Code, Codex, or Cursor, or fetch /llms-full.txt." href="/reference/agent-skills/" />
  <LinkCard title="CLI & Rust API Reference" description="Generated command tree for riffdb (${version}) and public riffdb-client-rust Rustdoc." href="/reference/cli/" />
</CardGrid>
`;

  writeContentPage('index.mdx', homeMdx);
  const docsReadme = fs.readFileSync(path.join(docsRoot, 'README.md'), 'utf8');
  writeRawMd('index.md', transformMarkdown(docsReadme, 'README.md', routeMap));
}

/**
 * Build starlight-sidebar-topics array automatically from parsed docs/SUMMARY.md.
 */
function buildTopicsConfig(sections, routeMap, shortSeries) {
  const byHeading = new Map();
  for (const sec of sections) {
    if (sec.heading) {
      byHeading.set(sec.heading, sec.items);
    }
  }

  const toSidebarItems = (items) =>
    items.map(({ label, relPosix }) => {
      const route = routeMap.get(relPosix);
      return { label, link: route.urlPath };
    });

  // Partition "Build Applications" into core app building vs language SDKs/MCP
  const buildAll = byHeading.get('Build Applications') || [];
  const sdkPaths = new Set([
    'sdks/RUST.md',
    'sdks/DRIVER-HOST.md',
    'sdks/GO.md',
    'getting-started/TYPESCRIPT-APPLICATIONS.md',
    'python-driver.md',
    'mcp/agent-cookbook.md',
  ]);
  const buildCore = buildAll.filter((item) => !sdkPaths.has(item.relPosix));
  const buildSdks = buildAll.filter((item) => sdkPaths.has(item.relPosix));

  return [
    {
      label: 'Guides',
      id: 'guides',
      link: '/getting-started/what-is-riffdb/',
      icon: 'open-book',
      items: [
        {
          label: 'Start Here',
          items: [
            { label: 'Handbook Overview', link: '/handbook/' },
            ...toSidebarItems(byHeading.get('Start Here') || []),
          ],
        },
        {
          label: 'Tutorials',
          items: toSidebarItems(byHeading.get('Tutorials') || []),
        },
        {
          label: 'Core Concepts',
          items: toSidebarItems(byHeading.get('Core Concepts') || []),
        },
        {
          label: 'Build Applications',
          collapsed: false,
          items: toSidebarItems(buildCore),
        },
      ],
    },
    {
      label: 'Languages & SDKs',
      id: 'languages',
      link: '/sdks/',
      icon: 'laptop',
      items: [
        {
          label: 'SDKs & Agents',
          items: [{ label: 'SDKs, CLI & MCP Overview', link: '/sdks/' }, ...toSidebarItems(buildSdks)],
        },
        {
          label: 'Contract Language (.riff)',
          items: [
            ...toSidebarItems(byHeading.get('Contract Language') || []),
            {
              label: `Generated Grammar (${shortSeries})`,
              link: `/${shortSeries}/reference/contract-language/`,
              badge: { text: shortSeries, variant: 'tip' },
            },
          ],
        },
        {
          label: 'RiffQL (.riffq)',
          items: [
            ...toSidebarItems(byHeading.get('RiffQL') || []),
            {
              label: `Generated Grammar (${shortSeries})`,
              link: `/${shortSeries}/reference/riffql/`,
              badge: { text: shortSeries, variant: 'tip' },
            },
          ],
        },
      ],
    },
    {
      label: 'Operations',
      id: 'operations',
      link: '/operations/production-deployment/',
      icon: 'rocket',
      items: [
        {
          label: 'Operate RiffDB',
          items: toSidebarItems(byHeading.get('Operate RiffDB') || []),
        },
        {
          label: 'Architecture',
          items: toSidebarItems(byHeading.get('Architecture') || []),
        },
      ],
    },
    {
      label: 'Reference',
      id: 'reference',
      link: '/reference/cli/',
      icon: 'document',
      items: [
        {
          label: 'Platform Reference',
          items: toSidebarItems(byHeading.get('Reference') || []),
        },
        {
          label: 'Agent Integration',
          items: [
            {
              label: 'Installable Agent Skills',
              link: '/reference/agent-skills/',
              badge: { text: 'SKILL.md', variant: 'note' },
            },
            { label: 'llms.txt (Index)', link: '/llms.txt' },
            { label: 'llms-full.txt (Full Handbook)', link: '/llms-full.txt' },
          ],
        },
        {
          label: `Versioned Reference (${shortSeries})`,
          items: [
            { label: 'All Versions', link: '/reference/versions/' },
            {
              label: `Contract Language (${shortSeries})`,
              link: `/${shortSeries}/reference/contract-language/`,
            },
            {
              label: `RiffQL (${shortSeries})`,
              link: `/${shortSeries}/reference/riffql/`,
            },
          ],
        },
      ],
    },
  ];
}

function main() {
  const topology = readJson('release/version-topology-v1.json');
  const version = String(topology.release || '0.3.0');
  const [major, minor] = version.split('.');
  const series = `${major}.${minor}.x`;
  const shortSeries = `v${major}.${minor}`;

  const agentGuidance = readJson('fixtures/agent-guidance/v1.json');
  const sections = parseSummary();

  // Build route map for every page referenced in SUMMARY.md
  const routeMap = new Map();
  const allItems = [];
  for (const section of sections) {
    for (const item of section.items) {
      if (routeMap.has(item.relPosix)) continue;
      const route = toStarlightRoute(item.relPosix);
      routeMap.set(item.relPosix, route);
      routeMap.set(item.relPosix.toLowerCase(), route);
      allItems.push(item);
    }
  }

  cleanDir(contentRoot);
  cleanDir(publicRoot);
  ensureDir(generatedRoot);

  // Copy static assets (CNAME, SVG diagrams, brand mark)
  fs.copyFileSync(path.join(docsRoot, 'CNAME'), path.join(publicRoot, 'CNAME'));
  ensureDir(path.join(publicRoot, 'assets'));
  for (const entry of fs.readdirSync(path.join(docsRoot, 'assets'))) {
    const src = path.join(docsRoot, 'assets', entry);
    if (fs.statSync(src).isFile()) {
      fs.copyFileSync(src, path.join(publicRoot, 'assets', entry));
    }
  }
  fs.copyFileSync(
    path.join(repoRoot, 'assets', 'riffdb-mark.svg'),
    path.join(publicRoot, 'favicon.svg')
  );

  // Copy non-Markdown public static fixtures referenced from docs/ (schemas, example contracts)
  const staticSchemaSrc = path.join(docsRoot, 'getting-started', 'application-source-v1.schema.json');
  if (fs.existsSync(staticSchemaSrc)) {
    const dest = path.join(publicRoot, 'getting-started', 'application-source-v1.schema.json');
    ensureDir(path.dirname(dest));
    fs.copyFileSync(staticSchemaSrc, dest);
  }
  const museumSrcDir = path.join(docsRoot, 'contracts', 'examples', 'museum');
  if (fs.existsSync(museumSrcDir)) {
    const museumDestDir = path.join(publicRoot, 'contracts', 'examples', 'museum');
    ensureDir(museumDestDir);
    const museumFiles = fs.readdirSync(museumSrcDir).sort();
    for (const fname of museumFiles) {
      const fsrc = path.join(museumSrcDir, fname);
      if (fs.statSync(fsrc).isFile()) {
        fs.copyFileSync(fsrc, path.join(museumDestDir, fname));
      }
    }
    fs.writeFileSync(
      path.join(museumDestDir, 'index.html'),
      `<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <title>Museum Example Files — RiffDB</title>
</head>
<body data-pagefind-ignore>
  <h1>Museum Contract Example</h1>
  <ul>
${museumFiles.map((f) => `    <li><a href="/contracts/examples/museum/${escapeHtmlAttr(f)}">${escapeHtmlAttr(f)}</a></li>`).join('\n')}
  </ul>
  <p><a href="/contracts/">Back to Contract Language Overview</a></p>
</body>
</html>
`,
      'utf8'
    );
  }

  // Sync all public Markdown pages from docs/
  let syncedCount = 0;
  let redirectCount = 0;
  for (const { label, relPosix } of allItems) {
    const sourcePath = path.join(docsRoot, relPosix);
    if (!fs.existsSync(sourcePath)) {
      throw new Error(`SUMMARY.md references missing file: docs/${relPosix}`);
    }
    const rawSource = fs.readFileSync(sourcePath, 'utf8');
    const route = routeMap.get(relPosix);
    const { title, description, bodyWithoutH1 } = extractTitleAndDescription(rawSource, label);
    const transformedBody = transformMarkdown(bodyWithoutH1, relPosix, routeMap);

    const starlightDoc = `---\ntitle: ${yamlString(title)}\ndescription: ${yamlString(description)}\n---\n\n${transformedBody}`;
    writeContentPage(route.contentRel, starlightDoc);

    // Emit raw Markdown twin for Copy/View Markdown & direct agent fetch
    const rawTwin = `# ${title}\n\n${transformedBody}`;
    writeRawMd(route.rawMdRel, rawTwin);
    syncedCount += 1;

    // Emit legacy mdBook .html redirects (exact case + lowercase if distinct)
    if (relPosix === 'README.md') {
      writeRedirect('README.html', '/');
      redirectCount += 1;
    } else {
      const legacyHtml = relPosix.replace(/\.md$/, '.html');
      writeRedirect(legacyHtml, route.urlPath);
      redirectCount += 1;
      const lowerLegacyHtml = legacyHtml.toLowerCase();
      if (lowerLegacyHtml !== legacyHtml) {
        writeRedirect(lowerLegacyHtml, route.urlPath);
        redirectCount += 1;
      }
      if (relPosix.toLowerCase().endsWith('/readme.md')) {
        const dir = path.posix.dirname(relPosix);
        // mdBook rendered contracts/README.md at contracts/index.html; Starlight already renders contracts/index.html
        const readmeHtml = `${dir}/README.html`;
        writeRedirect(readmeHtml, route.urlPath);
        redirectCount += 1;
      }
    }
  }

  // Generate custom 404 page from docs/404.md
  const raw404 = fs.readFileSync(path.join(docsRoot, '404.md'), 'utf8');
  const parsed404 = extractTitleAndDescription(raw404, 'Page Not Found');
  writeContentPage(
    '404.md',
    `---\ntitle: ${yamlString(parsed404.title)}\ntemplate: splash\neditUrl: false\nhero:\n  title: "404"\n  tagline: ${yamlString(parsed404.description)}\n  actions:\n    - text: "Back to RiffDB Docs"\n      link: /\n      icon: left-arrow\n---\n`
  );

  // Generate bespoke portal pages, skills, and versioned language references
  generateSplashHome(version, series, shortSeries, routeMap);
  generateSdksHub(version, shortSeries);
  generateAgentSkillsAndDocs(version, shortSeries);
  generateVersionedLanguageReferences(version, series, shortSeries);

  // Emit convenience redirects for unversioned grammar links
  writeRedirect('reference/contract-grammar.html', `/${shortSeries}/reference/contract-language/`);
  writeRedirect('reference/riffql-grammar.html', `/${shortSeries}/reference/riffql/`);

  // Write generated Starlight topics and site metadata modules
  const topics = buildTopicsConfig(sections, routeMap, shortSeries);
  fs.writeFileSync(
    path.join(generatedRoot, 'topics.mjs'),
    `// Generated by docs-site/scripts/sync-docs.mjs from docs/SUMMARY.md.\nexport const topics = ${JSON.stringify(topics, null, 2)};\n`,
    'utf8'
  );

  const siteMeta = {
    version,
    series,
    shortSeries,
    llmsDescription: `${agentGuidance.title} (${series}) — Contract-first operational database with compiled transactions, bounded RiffQL queries, least-authority MCP tools, and generated Rust, TypeScript, Python, and Go SDKs.`,
    llmsDetails: [
      '**Project workflow:**',
      ...agentGuidance.loop.map((step, i) => `${i + 1}. ${step}`),
      '',
      '**Safety invariants:**',
      ...agentGuidance.principles.map((p) => `- ${p}`),
      '',
      '**Installable Agent Skills:**',
      '- Canonical workflow skill: https://docs.riffdb.com/skills/riffdb/SKILL.md (or run `riffdb agent init`)',
      '- Contract & RiffQL skill: https://docs.riffdb.com/skills/riffdb-contracts/SKILL.md',
      '- Operations skill: https://docs.riffdb.com/skills/riffdb-operations/SKILL.md',
      '- Machine skill manifest: https://docs.riffdb.com/skills/index.json',
      '',
      agentGuidance.limitations,
    ].join('\n'),
  };
  fs.writeFileSync(
    path.join(generatedRoot, 'site-meta.mjs'),
    `// Generated by docs-site/scripts/sync-docs.mjs.\nexport const siteMeta = ${JSON.stringify(siteMeta, null, 2)};\n`,
    'utf8'
  );

  console.log(
    `Synced ${syncedCount} handbook pages, generated ${redirectCount} legacy redirects, published 3 agent skills, and generated ${shortSeries} language references.`
  );
}

main();
