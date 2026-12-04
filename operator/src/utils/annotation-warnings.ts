import { RECONCILIATION_DISABLED_ANNOTATION } from '../types';
import { AGENT_ANNOTATION } from './agent';
import { RECONCILIATION_LOOP_ANNOTATION } from './suspension';

/**
 * Annotation values the operator would ignore without a word (CloudNativePG #11968): a cluster
 * someone believes paused by `reconciliationLoop: off` is still changed. The webhook warns about
 * them when they are set or changed, on an update that changes nothing else too; it never refuses
 * them, as the operator acts the same either way.
 */

/** The values each annotation takes, by the kinds that read it; compared trimmed and in lower case */
const KNOWN: Array<{ annotation: string; kinds: string[] | 'all'; values: string[]; meaning: string }> = [
  {
    annotation: RECONCILIATION_DISABLED_ANNOTATION,
    kinds: 'all',
    values: ['true', 'false'],
    meaning: 'only "true" pauses the reconciliation',
  },
  {
    annotation: RECONCILIATION_LOOP_ANNOTATION,
    kinds: ['FirebirdCluster'],
    values: ['disabled', 'enabled'],
    meaning: 'only "disabled" pauses the reconciliation (kubectl firebird reconcile off)',
  },
  {
    annotation: AGENT_ANNOTATION,
    kinds: ['FirebirdCluster'],
    values: ['rust', 'perl'],
    meaning: 'the agent always runs since v0.170.0; "rust" and "perl" are accepted and ignored',
  },
];

/** Warnings for the annotations of `kind` set or changed (against `before`) to a value the operator ignores */
export function annotationWarnings(
  kind: string,
  annotations: Record<string, string> | undefined,
  before: Record<string, string> | undefined,
): string[] {
  const warnings: string[] = [];
  for (const { annotation, kinds, values, meaning } of KNOWN) {
    if (kinds !== 'all' && !kinds.includes(kind)) continue;
    const value = annotations?.[annotation];
    if (value === undefined || value === before?.[annotation]) continue;
    if (!values.includes(value.trim().toLowerCase())) {
      warnings.push(`annotation ${annotation}: "${value}" is ignored: ${meaning}`);
    }
  }
  return warnings;
}
