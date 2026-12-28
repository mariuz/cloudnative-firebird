import { describe, it, expect, beforeEach } from 'vitest';
import { spawnSync } from 'child_process';
import { chmodSync, existsSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, writeFileSync } from 'fs';
import { tmpdir } from 'os';
import { join } from 'path';

/**
 * major-upgrade.sh run for real, with gbak, gstat, chown and the agent replaced: a backup copies
 * the file, a restore writes the new ODS into the copy's header, so which files were converted,
 * kept, discarded and given their replication sequence can be read off the directory.
 */
const SCRIPT = join(__dirname, '..', 'src', 'replication', 'major-upgrade.sh');

/** A database file of `ods` (the header page's u16 at 18, with the 0x8000 flag) */
function database(path: string, ods: number, size = 4096): void {
  const bytes = Buffer.alloc(size);
  bytes.writeUInt16LE(ods | 0x8000, 18);
  writeFileSync(path, bytes);
}
const odsOf = (path: string) => readFileSync(path).readUInt16LE(18) & 0x7fff;

describe('major-upgrade.sh', () => {
  let root: string;
  let data: string;
  let repl: string;
  let bin: string;
  let agentLog: string;

  beforeEach(() => {
    root = mkdtempSync(join(tmpdir(), 'major-upgrade-'));
    data = join(root, 'data');
    repl = join(data, 'replication');
    bin = join(root, 'bin');
    agentLog = join(root, 'agent.log');
    mkdirSync(join(data, 'system'), { recursive: true });
    mkdirSync(bin);
    const tool = (name: string, body: string) => {
      writeFileSync(join(bin, name), `#!/bin/sh\n${body}\n`);
      chmodSync(join(bin, name), 0o755);
    };
    // gbak -b -g <db> <backup> | gbak -c <backup> <db>: the restore writes ODS 14
    tool('gbak', 'if [ "$1" = -b ]; then cp "$3" "$4"; else cp "$2" "$3"; printf "\\016\\200" | dd of="$3" bs=1 seek=18 conv=notrunc 2>/dev/null; fi');
    tool('gstat', 'echo "        Replication sequence:   7"');
    tool('chown', 'exit 0');
    tool('agent', `echo "$*" >> "${agentLog}"`);
    database(join(data, 'system', 'security.fdb'), 13);
  });

  const run = (role: string, replication: boolean) => {
    const env: Record<string, string> = {
      PATH: `${bin}:${process.env.PATH}`,
      ROLE: role,
      TARGET_ODS: '14',
      DATA_DIR: data,
      DATABASE_PATH: join(data, 'mydb.fdb'),
      SECURITY_DB: join(data, 'system', 'security.fdb'),
      FB_AGENT: join(bin, 'agent'),
      ...(replication
        ? {
            REPLICATION_DIR: repl,
            JOURNAL_DIR: join(repl, 'journal'),
            ARCHIVE_DIR: join(repl, 'archive'),
            SOURCE_DIR: join(repl, 'source'),
            STATE_FILE: join(repl, '.last-pulled'),
          }
        : {}),
    };
    for (const mode of ['backup', 'restore']) {
      const res = spawnSync('sh', [SCRIPT], { env: { ...env, MODE: mode }, encoding: 'utf8' });
      expect(res.status, `${mode}: ${res.stdout}${res.stderr}`).toBe(0);
    }
  };

  /** The cluster's replication state, a replicated declarative database (orders) and a restored file */
  const layout = (seedOds = 13) => {
    database(join(data, 'mydb.fdb'), 13);
    database(join(data, 'orders.fdb'), 13);
    database(join(data, 'restore-nightly.fdb'), 13);
    writeFileSync(join(data, 'notes.fdb'), 'not a database');
    for (const dir of ['journal', 'archive', 'source']) mkdirSync(join(repl, dir), { recursive: true });
    writeFileSync(join(repl, 'journal', 'segment.1'), 'x');
    database(join(repl, 'bootstrap-seed.fdb'), seedOds);
    const tree = join(repl, 'databases', 'orders.fdb');
    mkdirSync(join(tree, 'journal'), { recursive: true });
    writeFileSync(join(tree, 'journal', 'segment.1'), 'x');
    database(join(tree, 'bootstrap-seed.fdb'), seedOds);
    writeFileSync(join(tree, '.last-pulled'), '3');
    return tree;
  };

  it('converts every database on the primary, carries the replicated ones\' sequence and discards their replication state', () => {
    const tree = layout();
    run('primary', true);
    for (const file of ['mydb.fdb', 'orders.fdb', 'restore-nightly.fdb', 'system/security.fdb']) expect(odsOf(join(data, file)), file).toBe(14);
    expect(readFileSync(join(data, 'notes.fdb'), 'utf8')).toBe('not a database');
    const work = join(data, '.major-upgrade');
    expect(readdirSync(work).sort()).toEqual(['data-orders.ods13.fdb', 'data-restore-nightly.ods13.fdb', 'database.ods13.fdb', 'security.ods13.fdb']);
    // the converted files carry the old sequence: the cluster database and the replicated one
    const seq = readFileSync(agentLog, 'utf8').trim().split('\n').map((l) => l.replace(work, 'W'));
    expect(seq.sort()).toEqual(['set-repl-seq W/data-orders.fdb.tmp 7', 'set-repl-seq W/database.fdb.tmp 7']);
    expect(existsSync(join(repl, 'bootstrap-seed.fdb'))).toBe(false);
    expect(readdirSync(join(repl, 'journal'))).toEqual([]);
    expect(readdirSync(tree)).toEqual([]);
  });

  it('on a replica, discards its database and its replicated copies, and converts the rest', () => {
    const tree = layout();
    run('replica', true);
    expect(existsSync(join(data, 'mydb.fdb'))).toBe(false);
    expect(existsSync(join(data, 'orders.fdb'))).toBe(false);
    expect(readdirSync(tree)).toEqual([]);
    expect(odsOf(join(data, 'restore-nightly.fdb'))).toBe(14);
    expect(odsOf(join(data, 'system', 'security.fdb'))).toBe(14);
    expect(existsSync(agentLog)).toBe(false);
  });

  it('without replication, converts every database of the instance', () => {
    database(join(data, 'mydb.fdb'), 13);
    database(join(data, 'orders.fdb'), 13);
    run('standalone', false);
    expect(odsOf(join(data, 'mydb.fdb'))).toBe(14);
    expect(odsOf(join(data, 'orders.fdb'))).toBe(14);
    expect(existsSync(agentLog)).toBe(false);
  });

  it('resumes a conversion interrupted after the old file was moved aside, and leaves converted files alone', () => {
    database(join(data, 'mydb.fdb'), 14);
    database(join(data, 'system', 'security.fdb'), 14);
    const work = join(data, '.major-upgrade');
    mkdirSync(work);
    database(join(work, 'data-orders.fdb'), 14);
    database(join(work, 'data-orders.ods13.fdb'), 13);
    run('standalone', false);
    expect(odsOf(join(data, 'orders.fdb'))).toBe(14);
    expect(readdirSync(work)).toEqual(['data-orders.ods13.fdb']);
    expect(odsOf(join(data, 'mydb.fdb'))).toBe(14);
  });
});
