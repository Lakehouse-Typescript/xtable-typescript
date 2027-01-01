#!/usr/bin/env node
import { parseArgs } from 'node:util';
import { readFile } from 'node:fs/promises';
import process from 'node:process';
import { catalogTable, deltaTable, deltaTableOf, hudiTable } from './cli-tables.js';
import { syncDeltaToIceberg } from './delta-to-iceberg/sync.js';
import { XTableError, countOf, errorMessage, getXTableErrorCode } from './errors.js';
import { openMirrorPair, type MirrorPin } from './mirror-pair.js';
import { syncHudiToIceberg } from './hudi-to-iceberg.js';
import { syncIcebergToDelta } from './iceberg-to-delta/sync.js';
import type { FileChanges, IcebergLocation, SyncOptions, SyncStatus } from './types.js';

const invokedName = process.argv[1]?.split(/[\\/]/).pop();
const cliName = invokedName === 'xtable-ts' || invokedName === 'xtable-typescript' ? invokedName : 'xtable';

const usage = `Usage: ${cliName} delta-to-iceberg <delta table> [options]
       ${cliName} hudi-to-iceberg <Copy-on-Write table> [options]
       ${cliName} iceberg-to-delta <iceberg table> [options]
       ${cliName} match <delta table> <iceberg table> [--delta-version <n> | --pin <file>] [--json]

Delta and Hudi tables use local directories or s3:// locations. An Iceberg table
is a local directory or a name such as sales.orders together with --rest.
Local Iceberg mirrors default to the _iceberg subfolder.

Options:
  --target <table>        Destination for the other format
  --rest <url>            Iceberg REST catalog. Its token comes from ICEBERG_REST_TOKEN
  --warehouse <name>      Warehouse of the REST catalog
  --format-version <2|3>  Iceberg format version for delta-to-iceberg
  --rebuild               Rebuild a Delta-to-Iceberg or Iceberg-to-Delta mirror
  --dry-run               Validate and report planned changes in a read-only preview
  --hudi-instant <id>     Sync the exact source instant from a Hudi preview
  --delta-version <n>     Match an exact Delta version in either sync direction
  --pin <file>            Reopen the publication saved by match --json
  --json                  Print the result as JSON
  --version               Print the installed version
  -h, --help              Show this help

Example:
  ${cliName} delta-to-iceberg ./orders --dry-run --json
`;

const settings = {
  'delta-version': { type: 'string' },
  'hudi-instant': { type: 'string' },
  pin: { type: 'string' },
  target: { type: 'string' },
  rest: { type: 'string' },
  warehouse: { type: 'string' },
  'format-version': { type: 'string' },
  rebuild: { type: 'boolean', default: false },
  'dry-run': { type: 'boolean', default: false },
  json: { type: 'boolean', default: false },
  version: { type: 'boolean', default: false },
  help: { type: 'boolean', short: 'h', default: false },
} as const;

type Values = ReturnType<typeof readArguments>['values'];

interface Report extends FileChanges {
  readonly status: SyncStatus;
}

const commands: Readonly<Record<string, (source: string, values: Values) => Promise<Report>>> = {
  async 'hudi-to-iceberg'(source, values) {
    if (values.rebuild || values['format-version'] !== undefined) {
      throw new XTableError('INVALID_ARGUMENT', 'Hudi sync refreshes an Iceberg v2 mirror incrementally');
    }
    if (values.warehouse !== undefined && values.rest === undefined) {
      throw new XTableError('INVALID_ARGUMENT', 'Supply --rest with --warehouse');
    }
    const target = await icebergTarget(values);
    return syncHudiToIceberg(await hudiTable(source), {
      dryRun: values['dry-run'],
      ...(values['hudi-instant'] !== undefined && { sourceInstant: values['hudi-instant'] }),
      signal: interrupt.signal,
      ...(target !== undefined && { target }),
    });
  },
  async 'delta-to-iceberg'(source, values) {
    const version = values['format-version'];
    if (version !== undefined && version !== '2' && version !== '3') {
      throw new XTableError('INVALID_ARGUMENT', '--format-version must be 2 or 3');
    }
    const target = await icebergTarget(values);
    return syncDeltaToIceberg(await deltaTable(source), {
      ...syncOptions(values),
      ...(target !== undefined && { target }),
      ...(version !== undefined && { formatVersion: version === '2' ? 2 : 3 }),
    });
  },
  async 'iceberg-to-delta'(source, values) {
    const { rest, warehouse, target } = values;
    if (values['format-version'] !== undefined) {
      throw new XTableError('INVALID_ARGUMENT', '--format-version belongs to delta-to-iceberg');
    }
    if (rest === undefined) {
      return syncIcebergToDelta(source, {
        ...syncOptions(values),
        ...(target !== undefined && { target: await deltaTable(target) }),
      });
    }
    const table = await catalogTable(source, { rest, warehouse });
    return syncIcebergToDelta(table, {
      ...syncOptions(values),
      target: await (target === undefined ? deltaTableOf(table) : deltaTable(target)),
    });
  },
};

async function icebergTarget({ target, rest, warehouse }: Values): Promise<IcebergLocation | undefined> {
  if (rest === undefined) {
    return target;
  }
  if (target === undefined) {
    throw new XTableError('INVALID_ARGUMENT', 'Name the Iceberg table with --target, such as sales.orders');
  }
  return catalogTable(target, { rest, warehouse });
}

function readArguments(args: readonly string[]) {
  try {
    return parseArgs({ args: [...args], options: settings, allowPositionals: true });
  } catch (cause) {
    const message = errorMessage(cause).split('. To specify a positional argument')[0];
    throw new XTableError('INVALID_ARGUMENT', `${message}\nRun ${cliName} --help for usage.`, { cause });
  }
}

const interrupt = new AbortController();

function syncOptions({ rebuild, 'dry-run': dryRun }: Values): SyncOptions {
  return { rebuild, dryRun, signal: interrupt.signal };
}

async function packageVersion(): Promise<string> {
  const text = await readFile(new URL('../package.json', import.meta.url), 'utf8');
  const { version }: { version: string } = JSON.parse(text);
  return version;
}

function describe(report: Report, dryRun: boolean): string {
  const { status, filesAdded, filesRemoved, deletesUpdated, schemaChanged, warnings } = report;
  if (status === 'up-to-date') {
    return ['Up to date', ...warnings].join('\n');
  }
  const changes = [
    `${countOf(filesAdded, 'file')} added`,
    ...(filesRemoved > 0 ? [`${countOf(filesRemoved, 'file')} removed`] : []),
    ...(deletesUpdated > 0 ? [`deleted rows changed in ${countOf(deletesUpdated, 'file')}`] : []),
    ...(schemaChanged ? ['new schema'] : []),
  ];
  const title = { created: 'Created', updated: 'Updated' }[status];
  return [`${dryRun ? 'Dry run: ' : ''}${title}, ${changes.join(', ')}`, ...warnings].join('\n');
}

async function match(delta: string, iceberg: string, values: Values): Promise<string> {
  const { rest, warehouse, 'delta-version': version, pin } = values;
  if (
    values.rebuild ||
    (pin !== undefined && version !== undefined) ||
    values.target !== undefined ||
    values['dry-run'] ||
    values['format-version'] !== undefined ||
    (warehouse !== undefined && rest === undefined)
  ) {
    throw new XTableError(
      'INVALID_ARGUMENT',
      'Use match with two tables and optional --rest, --warehouse, --delta-version, --pin or --json',
    );
  }
  if (version !== undefined && !/^(?:0|[1-9]\d{0,18})$/.test(version)) {
    throw new XTableError('INVALID_ARGUMENT', '--delta-version requires a nonnegative integer');
  }
  let selector: { pin: MirrorPin } | { deltaVersion: bigint } | undefined;
  if (version !== undefined) {
    selector = { deltaVersion: BigInt(version) };
  } else if (pin !== undefined) {
    try {
      selector = { pin: JSON.parse(await readFile(pin, 'utf8')) as MirrorPin };
    } catch (cause) {
      throw new XTableError('INVALID_ARGUMENT', `Cannot read mirror pin from ${pin}`, { cause });
    }
  }
  const pair = await openMirrorPair({
    delta: await deltaTable(delta),
    iceberg: rest === undefined ? iceberg : await catalogTable(iceberg, { rest, warehouse }),
    ...selector,
    signal: interrupt.signal,
  });
  const p = pair.pin;
  return values.json
    ? JSON.stringify(p, null, 2) + '\n'
    : `Delta version ${p.deltaVersion}, Iceberg snapshot ${p.icebergSnapshotId ?? 'empty'}, schema ${p.icebergSchemaId}\n`;
}

async function main(args: readonly string[]): Promise<string> {
  const { values, positionals } = readArguments(args);
  if (values.help) {
    return usage;
  }
  if (values.version) {
    return `${await packageVersion()}\n`;
  }
  const [command = '', source, ...others] = positionals;
  if (values['hudi-instant'] !== undefined && command !== 'hudi-to-iceberg') {
    throw new XTableError('INVALID_ARGUMENT', '--hudi-instant belongs to hudi-to-iceberg');
  }
  if (command === 'match') {
    if (source === undefined || others.length !== 1 || others[0] === undefined) {
      throw new XTableError('INVALID_ARGUMENT', 'Pass a Delta table and an Iceberg table to match');
    }
    return match(source, others[0], values);
  }
  if (values.pin !== undefined || values['delta-version'] !== undefined) {
    throw new XTableError('INVALID_ARGUMENT', '--pin and --delta-version belong to match');
  }
  const run = Object.hasOwn(commands, command) ? commands[command] : undefined;
  if (!run || source === undefined || others.length > 0) {
    throw new XTableError('INVALID_ARGUMENT', `Pass a command and one table. See ${cliName} --help`);
  }
  const report = await run(source, values);
  return values.json
    ? `${JSON.stringify(report, (_key, value: unknown) => (typeof value === 'bigint' ? String(value) : value), 2)}\n`
    : `${describe(report, values['dry-run'])}\n`;
}

process.once('SIGINT', () => interrupt.abort(new Error('Interrupted')));
try {
  process.stdout.write(await main(process.argv.slice(2)));
} catch (error) {
  const code = getXTableErrorCode(error);
  process.stderr.write(`${code === undefined ? '' : `${code}: `}${errorMessage(error).trimEnd()}\n`);
  process.exitCode = interrupt.signal.aborted ? 130 : 1;
}
