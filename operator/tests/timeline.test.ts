import { describe, it, expect } from 'vitest';
import { execFileSync, spawnSync } from 'child_process';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'fs';
import { tmpdir } from 'os';
import { join } from 'path';
import { REPLICATION_SCRIPTS } from '../src/utils/replication';
import { agentBin } from './helpers/implementations';

/**
 * Timelines (the agent's timeline.rs): every promotion appends `<id> <branch>` to the history in
 * the replication directory, before the new primary's journal writes a segment; a new seed drops
 * the history it replaces. The puller's check is in puller-conformance.test.ts, the operator's
 * re-seed in replication-lag.test.ts.
 */
const init = REPLICATION_SCRIPTS['init-instance.sh'];

describe('the offline promotion (init-instance.sh)', () => {
  const choose = init.slice(init.indexOf('if [ ! -f "$REPLICATION_DIR/.promote-seq" ]; then'), init.indexOf('seq=$(cat "$REPLICATION_DIR/.promote-seq")'));
  const promote = init.slice(init.indexOf('promoting this replica to primary'), init.indexOf('echo "promoted to primary"'));

  it("branches after the last segment the replica had, not after the archive's", () => {
    const timeline = choose.indexOf('echo "$POD_NAME-$(date +%s) $seq" > "$REPLICATION_DIR/.promote-timeline"');
    expect(timeline).toBeGreaterThan(0);
    // after the synchronous standby's position, before the archive raises the journal's sequence
    expect(timeline).toBeGreaterThan(choose.indexOf('then seq=$seen; fi'));
    expect(timeline).toBeLessThan(choose.indexOf('seq=$archived'));
  });

  it('records the timeline before the database goes into place, once, and clears its note', () => {
    const record = promote.indexOf('"$FB_AGENT" timeline-promoted "$REPLICATION_DIR" $(cat "$REPLICATION_DIR/.promote-timeline")');
    expect(record).toBeGreaterThan(promote.indexOf('wipe_replication_state'));
    expect(record).toBeLessThan(promote.indexOf('mv "$sw" "$DATABASE_PATH"'));
    expect(promote).toContain('own firebird:firebird "$REPLICATION_DIR/timeline"');
    expect(init).toContain('rm -f "$REPLICATION_DIR/.promote-seq" "$REPLICATION_DIR/.promote-lineage" "$REPLICATION_DIR/.promote-timeline"');
    // the replication state a promotion wipes keeps the history
    const wipe = init.slice(init.indexOf('wipe_replication_state() {'), init.indexOf('# offline copy of a database'));
    expect(wipe).not.toContain('timeline');
  });

  it("drops the history of the database a new seed replaces, and the divergence with it", () => {
    const seeded = init.slice(init.indexOf('mv "$SOURCE_DIR/.control.tmp" "$SOURCE_DIR/$guid"\n# a new seed'));
    expect(seeded).toContain('rm -f "$REPLICATION_DIR/timeline" "$REPLICATION_DIR/diverged"');
    expect(seeded.indexOf('rm -f "$REPLICATION_DIR/timeline"')).toBeLessThan(seeded.indexOf('mv "$work" "$DATABASE_PATH"'));
  });

  it.skipIf(!agentBin)('fb-agent timeline-promoted appends a promotion once, and refuses an id with white space', () => {
    const dir = mkdtempSync(join(tmpdir(), 'timeline-'));
    try {
      writeFileSync(join(dir, 'timeline'), 'db-0-100 0\ndb-1-200 40\n');
      // a replica that had not reached the last timeline branches off the one before
      execFileSync(agentBin!, ['timeline-promoted', dir, 'db-2-300', '30'], { stdio: 'pipe' });
      expect(readFileSync(join(dir, 'timeline'), 'utf8')).toBe('db-0-100 0\ndb-2-300 30\n');
      execFileSync(agentBin!, ['timeline-promoted', dir, 'db-2-300', '30'], { stdio: 'pipe' });
      execFileSync(agentBin!, ['timeline-promoted', dir, 'db-1-400', '57'], { stdio: 'pipe' });
      expect(readFileSync(join(dir, 'timeline'), 'utf8')).toBe('db-0-100 0\ndb-2-300 30\ndb-1-400 57\n');
      const refused = spawnSync(agentBin!, ['timeline-promoted', dir, 'bad id', '1']);
      expect(refused.status).not.toBe(0);
      expect(refused.stderr.toString()).toContain('invalid timeline id');
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });
});

describe("the in-place promotion (the agent's PROMOTE, agent/fb-agent/src/promote.rs)", () => {
  const source = readFileSync(join(__dirname, '..', 'agent', 'fb-agent', 'src', 'promote.rs'), 'utf8');

  it("records the timeline in the full shutdown, before the journal can write a segment of it", () => {
    const record = source.indexOf('timeline::promoted(&files.base, &timeline_id, branch)');
    expect(record).toBeGreaterThan(source.indexOf('set_header_sequence(&files.database, sequence)'));
    expect(record).toBeLessThan(source.indexOf('database.bring_online().map_err'));
    expect(record).toBeLessThan(source.indexOf('"ALTER DATABASE ENABLE PUBLICATION"'));
    // branched after what it had, before the archive raises the sequence
    expect(source.indexOf('let branch = sequence;')).toBeLessThan(source.indexOf('sequence = archived;'));
  });

  it('puts the history back when the promotion fails', () => {
    expect(source).toContain('let history = fs::read_to_string(files.base.join(timeline::HISTORY)).ok();');
    const failed = source.slice(source.indexOf('if let Err(error) = &done {'));
    expect(failed.indexOf('let _ = write_file(&path, text);')).toBeGreaterThan(0);
    expect(failed.indexOf('let _ = fs::remove_file(&path);')).toBeGreaterThan(0);
  });
});
