import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { spawnSync } from 'child_process';
import { chmodSync, existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'fs';
import { tmpdir } from 'os';
import { join } from 'path';

/**
 * nbackup-chain.sh as a physical backup's restore drill runs it: the newest file of the series and
 * the files it builds on, found by the GUIDs in them. The files have the layout nbackup writes
 * (checked against Firebird 5.0.1): "NBAK", version, level, GUID, base's GUID.
 */
const script = readFileSync(join(__dirname, '../src/replication/nbackup-chain.sh'), 'utf8');

/** A GUID of 16 equal bytes, in the file and as printed */
const bytes = (n: number) => Buffer.alloc(16, n);
const increment = (level: number, own: Buffer, base: Buffer) => {
  const head = Buffer.alloc(8);
  head.write('NBAK', 'latin1');
  head.writeUInt16LE(2, 4);
  head.writeUInt16LE(level, 6);
  return Buffer.concat([head, own, base, Buffer.alloc(20)]);
};
/** A level 0 is a database: the fake gstat prints the GUID the file names */
const full = (guid: string) => Buffer.from(`GUID ${guid}\n`);
const printed = (n: number) => {
  const h = n.toString(16).padStart(2, '0').toUpperCase();
  return `{${h.repeat(4)}-${h.repeat(2)}-${h.repeat(2)}-${h.repeat(2)}-${h.repeat(6)}}`;
};

describe('nbackup-chain.sh', () => {
  let dir: string;
  let store: string;

  beforeEach(() => {
    dir = mkdtempSync(join(tmpdir(), 'nbackup-chain-'));
    store = join(dir, 'store');
    for (const d of ['store', 'bin', 'work']) mkdirSync(join(dir, d));
    writeFileSync(
      join(dir, 'bin/gstat'),
      `#!/bin/sh\nsed -n 's/^GUID \\(.*\\)/Variable header data:\\n\\tDatabase backup GUID:\\t\\1\\n\\tDatabase GUID:\\t{0}/p' "$2"\n`,
    );
    chmodSync(join(dir, 'bin/gstat'), 0o755);
  });
  afterEach(() => rmSync(dir, { recursive: true, force: true }));

  const put = (name: string, content: Buffer) => writeFileSync(join(store, name), content);
  const run = (level: number, env: Record<string, string> = {}) => {
    const r = spawnSync(
      'sh',
      ['-c', `set -eu\nlist_backups() { ls "$STORE"; }\nget_backup() { cp "$STORE/$1" "$2"; }\n${script}`],
      {
        encoding: 'utf8',
        env: {
          PATH: `${join(dir, 'bin')}:${process.env.PATH}`,
          STORE: store,
          WORK_DIR: join(dir, 'work'),
          TERMINATION_LOG: join(dir, 'termination'),
          SERIES: 'inc',
          LEVEL: String(level),
          WHERE: 's3://bkt/fb/',
          SERIES_KNOWN: 'base db',
          FILES_KNOWN: '',
          ...env,
        },
      },
    );
    const read = (p: string) => (existsSync(join(dir, p)) ? readFileSync(join(dir, p), 'utf8') : undefined);
    return {
      status: r.status,
      out: r.stdout + r.stderr,
      name: read('work/.name')?.trim(),
      names: read('work/chain/names')?.trim(),
      reason: read('termination'),
      file: (n: number) => readFileSync(join(dir, `work/chain/${n}.nbk`)),
    };
  };

  it('takes a level 0 as it is, the newest of the series', () => {
    put('nbackup-l0-inc-20260301T020000Z.nbk', full(printed(1)));
    put('nbackup-l0-inc-20260302T020000Z.nbk', full(printed(2)));
    // other series, one with the schedule's name as its start; an on-demand backup; a replica's position
    put('nbackup-l0-inc-b-20260309T020000Z.nbk', full(printed(3)));
    put('nbackup-l0-inc.nbk', full(printed(4)));
    put('nbackup-l0-inc-20260302T020000Z.nbk.ctl', Buffer.from('x'));
    const r = run(0);
    expect(r.out).toContain('restore drill: nbackup-l0-inc-20260302T020000Z.nbk');
    expect(r).toMatchObject({ status: 0, name: 'nbackup-l0-inc-20260302T020000Z.nbk', names: '', reason: undefined });
    expect(r.file(0)).toEqual(full(printed(2)));
  });

  it('finds the bases by their GUID, not the newest earlier ones', () => {
    // after a failover: the new primary's history had the older level 0
    put('nbackup-l0-base-20260301T000000Z.nbk', full(printed(1)));
    put('nbackup-l0-base-20260302T000000Z.nbk', full(printed(2)));
    put('nbackup-l0-base-20260309T000000Z.nbk', full(printed(9)));
    put('nbackup-l1-day-20260303T000000Z.nbk', increment(1, bytes(0x11), bytes(1)));
    put('nbackup-l2-inc-20260303T060000Z.nbk', increment(2, bytes(0x22), bytes(0x11)));
    const r = run(2, { SERIES_KNOWN: 'base day db' });
    expect(r.out).toContain('nbackup-l1-day-20260303T000000Z.nbk was not taken on nbackup-l0-base-20260302T000000Z.nbk');
    // nothing taken after the file built on it is even fetched
    expect(r.out).not.toContain('20260309');
    expect(r.status).toBe(0);
    expect(r.name).toBe('nbackup-l2-inc-20260303T060000Z.nbk');
    expect(r.names).toBe('nbackup-l0-base-20260301T000000Z.nbk,nbackup-l1-day-20260303T000000Z.nbk');
    expect(r.file(0)).toEqual(full(printed(1)));
    expect(r.file(2)).toEqual(increment(2, bytes(0x22), bytes(0x11)));
  });

  it("tries the cluster's own files first, on-demand ones by the time the operator gives", () => {
    put('nbackup-l0-other-20260302T000000Z.nbk', full(printed(7)));
    put('nbackup-l0-before-upgrade.nbk', full(printed(5)));
    put('nbackup-l0-later.nbk', full(printed(6)));
    put('nbackup-l1-inc-20260303T000000Z.nbk', increment(1, bytes(0x11), bytes(5)));
    const known = run(1, { FILES_KNOWN: 'nbackup-l0-before-upgrade.nbk@20260301T000000Z nbackup-l0-later.nbk@20260304T000000Z' });
    expect(known).toMatchObject({ status: 0, names: 'nbackup-l0-before-upgrade.nbk' });
    expect(known.out).not.toContain('other');
    expect(known.out).not.toContain('later');
    // unknown to the operator (its FirebirdBackup deleted): still found, after the others
    expect(run(1)).toMatchObject({ status: 0, names: 'nbackup-l0-before-upgrade.nbk' });
  });

  it('formats a GUID as Firebird prints it', () => {
    // the bytes of a level 1 file, and RDB$GUID of its base in RDB$BACKUP_HISTORY
    const base = Buffer.from('b306070ff929684895a4e07c8fe735b5', 'hex');
    put('nbackup-l0-base-20260301T000000Z.nbk', full('{0F0706B3-29F9-4868-95A4-E07C8FE735B5}'));
    put('nbackup-l1-inc-20260303T000000Z.nbk', increment(1, bytes(0x11), base));
    const r = run(1);
    expect(r).toMatchObject({ status: 0, names: 'nbackup-l0-base-20260301T000000Z.nbk' });
    expect(r.out).not.toContain('cannot compare');
  });

  it('leaves the verdict to nbackup when a GUID cannot be read', () => {
    put('nbackup-l0-base-20260301T000000Z.nbk', Buffer.from('no header'));
    put('nbackup-l1-inc-20260303T000000Z.nbk', increment(1, bytes(0x11), bytes(1)));
    const r = run(1);
    expect(r).toMatchObject({ status: 0, names: 'nbackup-l0-base-20260301T000000Z.nbk' });
    expect(r.out).toContain('cannot compare the backup GUIDs');
  });

  it('fails when there is no backup, or its base is gone, and says so', () => {
    expect(run(1)).toMatchObject({ status: 1, reason: 'failed - no level 1 backup of inc in s3://bkt/fb/' });
    put('nbackup-l0-base-20260301T000000Z.nbk', full(printed(1)));
    put('nbackup-l1-inc-20260303T000000Z.nbk', increment(1, bytes(0x11), bytes(8)));
    expect(run(1)).toMatchObject({
      status: 1,
      reason: `failed nbackup-l1-inc-20260303T000000Z.nbk its level 0 base ${printed(8)} is not in s3://bkt/fb/ (1 file(s) compared)`,
    });
    expect(run(1, { STORE: join(dir, 'nowhere') })).toMatchObject({ status: 1, reason: 'failed - cannot list s3://bkt/fb/' });
  });
});
