#!/usr/bin/env node
/**
 * Generate Shiki/TextMate grammars for RiffDB contract (.riff / .riffr) and
 * RiffQL (.riffq / .riffql) directly from the authoritative Tree-sitter
 * keyword inventories in clients/editor/.
 */
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const siteRoot = path.resolve(__dirname, '..');
const repoRoot = path.resolve(siteRoot, '..');
const outDir = path.join(siteRoot, 'src', 'grammars');

function readKeywords(relPath) {
  const fullPath = path.join(repoRoot, relPath);
  return JSON.parse(fs.readFileSync(fullPath, 'utf8'));
}

function escapeRe(str) {
  return str.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
}

function wordAlternation(words) {
  const sorted = [...new Set(words)].sort((a, b) => b.length - a.length || a.localeCompare(b));
  return `\\b(${sorted.map(escapeRe).join('|')})\\b`;
}

function buildRiffGrammar() {
  const allKeywords = readKeywords('clients/editor/tree-sitter-riff/keywords.json');
  const literals = new Set(['true', 'false', 'null']);
  const types = new Set([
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
  ]);
  const declarations = new Set([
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
  ]);
  const txControl = new Set([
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
  ]);

  const otherKeywords = allKeywords.filter(
    (kw) => !literals.has(kw) && !types.has(kw) && !declarations.has(kw) && !txControl.has(kw)
  );

  return {
    $schema: 'https://raw.githubusercontent.com/martinring/tmlanguage/master/tmlanguage.json',
    name: 'riff',
    displayName: 'Riff Contract',
    scopeName: 'source.riff',
    fileTypes: ['riff', 'riffr'],
    patterns: [
      { include: '#comments' },
      { include: '#strings' },
      { include: '#declarations' },
      { include: '#literals' },
      { include: '#types' },
      { include: '#tx-control' },
      { include: '#other-keywords' },
      { include: '#numbers' },
      { include: '#operators' },
      { include: '#pascal-types' },
    ],
    repository: {
      comments: {
        patterns: [
          {
            name: 'comment.line.double-slash.riff',
            match: '//.*$',
          },
          {
            name: 'comment.block.riff',
            begin: '/\\*',
            end: '\\*/',
          },
        ],
      },
      strings: {
        patterns: [
          {
            name: 'string.quoted.double.riff',
            begin: '"',
            end: '"',
            patterns: [
              {
                name: 'constant.character.escape.riff',
                match: '\\\\.',
              },
            ],
          },
        ],
      },
      declarations: {
        patterns: [
          {
            match:
              '\\b(contract|entity|aggregate|command|event|projection|columnar_projection|enum|workflow|state_machine|saga|policy|role|module)\\b\\s+([A-Za-z_][A-Za-z0-9_]*)',
            captures: {
              1: { name: 'storage.type.declaration.riff' },
              2: { name: 'entity.name.type.riff' },
            },
          },
          {
            name: 'storage.type.declaration.riff',
            match: wordAlternation([...declarations]),
          },
        ],
      },
      literals: {
        patterns: [
          {
            name: 'constant.language.riff',
            match: wordAlternation([...literals]),
          },
        ],
      },
      types: {
        patterns: [
          {
            name: 'support.type.primitive.riff',
            match: wordAlternation([...types]),
          },
        ],
      },
      'tx-control': {
        patterns: [
          {
            name: 'keyword.control.transaction.riff',
            match: wordAlternation([...txControl]),
          },
        ],
      },
      'other-keywords': {
        patterns: [
          {
            name: 'keyword.other.riff',
            match: wordAlternation(otherKeywords),
          },
        ],
      },
      numbers: {
        patterns: [
          {
            name: 'constant.numeric.riff',
            match: '\\b[0-9]+(?:\\.[0-9]+|\\.\\.[0-9]+)?\\b',
          },
        ],
      },
      operators: {
        patterns: [
          {
            name: 'keyword.operator.riff',
            match: '(->|<=|>=|==|!=|&&|\\|\\||\\.\\.|[=+\\-*/<>!?:])',
          },
        ],
      },
      'pascal-types': {
        patterns: [
          {
            name: 'entity.name.type.riff',
            match: '\\b[A-Z][A-Za-z0-9_]*\\b',
          },
        ],
      },
    },
  };
}

function buildRiffqlGrammar() {
  const allKeywords = readKeywords('clients/editor/tree-sitter-riffql/keywords.json');
  const literals = new Set(['true', 'false', 'null']);
  const types = new Set(['Cursor', 'Limit', 'Set', 'string']);
  const queryClauses = new Set([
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
    'matching',
    'nearest',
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
  ]);
  const functions = new Set([
    'collect',
    'collect_distinct',
    'contains',
    'count',
    'count_distinct',
    'count_distinct_present',
    'count_present',
    'day',
    'ends_with',
    'exact_count',
    'exists',
    'fuzzy',
    'hour',
    'matches_regex',
    'max',
    'mean',
    'median',
    'min',
    'month',
    'p50',
    'p90',
    'p95',
    'p99',
    'phrase',
    'prefix',
    'proximity',
    'starts_with',
    'stddev',
    'sum',
    'variance',
    'week',
    'year',
  ]);

  const otherKeywords = allKeywords.filter(
    (kw) => !literals.has(kw) && !types.has(kw) && !queryClauses.has(kw) && !functions.has(kw)
  );

  return {
    $schema: 'https://raw.githubusercontent.com/martinring/tmlanguage/master/tmlanguage.json',
    name: 'riffql',
    displayName: 'RiffQL',
    scopeName: 'source.riffql',
    fileTypes: ['riffq', 'riffql'],
    patterns: [
      { include: '#comments' },
      { include: '#strings' },
      { include: '#parameters' },
      { include: '#query-decl' },
      { include: '#literals' },
      { include: '#types' },
      { include: '#clauses' },
      { include: '#functions' },
      { include: '#other-keywords' },
      { include: '#numbers' },
      { include: '#operators' },
      { include: '#pascal-types' },
    ],
    repository: {
      comments: {
        patterns: [
          {
            name: 'comment.line.double-slash.riffql',
            match: '//.*$',
          },
          {
            name: 'comment.block.riffql',
            begin: '/\\*',
            end: '\\*/',
          },
        ],
      },
      strings: {
        patterns: [
          {
            name: 'string.quoted.double.riffql',
            begin: '"',
            end: '"',
            patterns: [
              {
                name: 'constant.character.escape.riffql',
                match: '\\\\.',
              },
            ],
          },
        ],
      },
      parameters: {
        patterns: [
          {
            name: 'variable.parameter.riffql',
            match: '\\$[A-Za-z_][A-Za-z0-9_]*',
          },
        ],
      },
      'query-decl': {
        patterns: [
          {
            match: '\\b(query)\\b\\s+([A-Za-z_][A-Za-z0-9_]*)',
            captures: {
              1: { name: 'storage.type.declaration.riffql' },
              2: { name: 'entity.name.function.riffql' },
            },
          },
        ],
      },
      literals: {
        patterns: [
          {
            name: 'constant.language.riffql',
            match: wordAlternation([...literals]),
          },
        ],
      },
      types: {
        patterns: [
          {
            name: 'support.type.primitive.riffql',
            match: wordAlternation([...types]),
          },
        ],
      },
      clauses: {
        patterns: [
          {
            name: 'keyword.control.query.riffql',
            match: wordAlternation([...queryClauses]),
          },
        ],
      },
      functions: {
        patterns: [
          {
            name: 'support.function.builtin.riffql',
            match: wordAlternation([...functions]),
          },
        ],
      },
      'other-keywords': {
        patterns: [
          {
            name: 'keyword.other.riffql',
            match: wordAlternation(otherKeywords),
          },
        ],
      },
      numbers: {
        patterns: [
          {
            name: 'constant.numeric.riffql',
            match: '\\b[0-9]+(?:\\.[0-9]+|\\.\\.[0-9]+)?\\b',
          },
        ],
      },
      operators: {
        patterns: [
          {
            name: 'keyword.operator.riffql',
            match: '(->|<=|>=|==|!=|&&|\\|\\||\\.\\.|[=+\\-*/<>!?:|])',
          },
        ],
      },
      'pascal-types': {
        patterns: [
          {
            name: 'entity.name.type.riffql',
            match: '\\b[A-Z][A-Za-z0-9_]*\\b',
          },
        ],
      },
    },
  };
}

fs.mkdirSync(outDir, { recursive: true });
fs.writeFileSync(
  path.join(outDir, 'riff.tmLanguage.json'),
  JSON.stringify(buildRiffGrammar(), null, 2) + '\n',
  'utf8'
);
fs.writeFileSync(
  path.join(outDir, 'riffql.tmLanguage.json'),
  JSON.stringify(buildRiffqlGrammar(), null, 2) + '\n',
  'utf8'
);
console.log('Generated Shiki grammars: riff.tmLanguage.json, riffql.tmLanguage.json');
