import { V1Secret } from '@kubernetes/client-node';
import { API_GROUP, FirebirdCluster } from '../types';
import { azureBlobStore, gcsStore, ObjectStoreConfiguration, storeKind } from './object-store-fields';

/**
 * The object stores a backup, a schedule or a restore names itself (CloudNativePG #12010, since
 * v0.206.0). A FirebirdBackup's, a FirebirdScheduledBackup's or a FirebirdRestore's own `s3`,
 * `azureBlob` or `gcs` (and a restore's `pointInTime.journal*`) sends the backup, and an Azure SAS
 * token, an SSE-C key or a GCS access token from the Secrets it names, to the endpoint it names,
 * with the cluster's service account, whoever wrote the resource (README, "Write Access for Users").
 *
 * Such an override is allowed as it is when it stays on the cluster's own stores: an endpoint the
 * cluster's spec uses for a store of the same kind (its backups, journal archive, replica source,
 * bootstrap), with Secrets that store names too. The bucket, container and prefix are free: the
 * credentials decide where they may write. Anything else needs an opt-in on each Secret it names,
 * the label `firebird.cloudnative-firebird.io/object-store-override: allowed`: whoever may label a
 * Secret may read it already. An override that names no Secret sends the pods' own credentials
 * (workload identity tokens) to its endpoint, so off the cluster's endpoints it has no opt-in.
 *
 * OBJECT_STORE_OVERRIDES on the operator: "warn" (the default in v0.206.0, a deprecation window)
 * gives webhook warnings and ObjectStoreOverride events and runs the backup; "refuse" refuses
 * the resource in the webhook and fails (or, a schedule, suspends) it in the operator. A later
 * release makes "refuse" the default.
 */

/** The opt-in label on a Secret an override names, and its value */
export const OBJECT_STORE_OVERRIDE_LABEL = `${API_GROUP}/object-store-override`;
export const OBJECT_STORE_OVERRIDE_ALLOWED = 'allowed';

export type ObjectStoreOverridePolicy = 'warn' | 'refuse';

/** OBJECT_STORE_OVERRIDES: "refuse", else "warn" */
export function objectStoreOverridePolicy(env: NodeJS.ProcessEnv = process.env): ObjectStoreOverridePolicy {
  return (env.OBJECT_STORE_OVERRIDES ?? '').trim().toLowerCase() === 'refuse' ? 'refuse' : 'warn';
}

/** A store configured at a path of a spec */
export interface StoreAt {
  path: string;
  store: ObjectStoreConfiguration;
}

/** The kind of store a field holds, by its name: s3 / journalS3 / journalArchiveS3, and so on */
function fieldKind(key: string): 's3' | 'azure' | 'gcs' | undefined {
  if (key === 's3' || /S3$/.test(key)) return 's3';
  if (key === 'azureBlob' || /AzureBlob$/.test(key)) return 'azure';
  if (key === 'gcs' || /GCS$/.test(key)) return 'gcs';
  return undefined;
}

/** Every store configured anywhere in a spec, by path (e.g. spec.pointInTime.journalS3) */
export function storesIn(spec: unknown, path = 'spec'): StoreAt[] {
  if (!spec || typeof spec !== 'object') return [];
  if (Array.isArray(spec)) return spec.flatMap((v, i) => storesIn(v, `${path}[${i}]`));
  const found: StoreAt[] = [];
  for (const [key, value] of Object.entries(spec as Record<string, unknown>)) {
    const at = `${path}.${key}`;
    const kind = fieldKind(key);
    const v = value as Record<string, unknown> | null;
    if (kind && v && typeof v === 'object' && !Array.isArray(v)) {
      if (kind === 's3' && typeof v.bucket === 'string') found.push({ path: at, store: v as unknown as ObjectStoreConfiguration });
      else if (kind === 'azure' && typeof v.container === 'string') found.push({ path: at, store: azureBlobStore(v as never) });
      else if (kind === 'gcs' && typeof v.bucket === 'string') found.push({ path: at, store: gcsStore(v as never) });
      else found.push(...storesIn(value, at));
    } else found.push(...storesIn(value, at));
  }
  return found;
}

/**
 * Where a store's requests go: its endpoint (scheme and host in lower case, no trailing slash), or
 * the service's own: S3's AWS (signed, the region aside), the storage account's Blob endpoint,
 * GCS's API
 */
export function storeEndpoint(store: ObjectStoreConfiguration): string {
  const own = (store.endpoint ?? '').trim().replace(/\/+$/, '');
  if (own) {
    const m = /^([a-z][a-z0-9+.-]*:\/\/[^/]+)(.*)$/i.exec(own);
    return m ? m[1].toLowerCase() + m[2] : own.toLowerCase();
  }
  switch (storeKind(store)) {
    case 'azure':
      return `https://${(store.storageAccount ?? '').toLowerCase()}.blob.core.windows.net`;
    case 'gcs':
      return 'https://storage.googleapis.com';
    default:
      return 'aws';
  }
}

/** The Secrets a store names: its credentials, and an SSE-C key */
export function storeSecrets(store: ObjectStoreConfiguration): string[] {
  return [...new Set([store.secretRef?.name, store.sseCustomerKey?.name].filter((n): n is string => Boolean(n)))].sort();
}

/** Whether a Secret carries the opt-in label */
export function secretAllowsOverride(secret: V1Secret | undefined): boolean {
  return (secret?.metadata?.labels?.[OBJECT_STORE_OVERRIDE_LABEL] ?? '').trim().toLowerCase() === OBJECT_STORE_OVERRIDE_ALLOWED;
}

/**
 * What is not allowed in the stores a backup, schedule or restore names itself, one line for each
 * such store (none: allowed). `secret` looks a Secret of the namespace up (undefined: missing).
 */
export async function objectStoreOverrideFindings(
  spec: unknown,
  cluster: FirebirdCluster,
  secret: (name: string) => Promise<V1Secret | undefined>,
): Promise<string[]> {
  const own = storesIn(cluster.spec).map((s) => s.store);
  const findings: string[] = [];
  for (const { path, store } of storesIn(spec)) {
    const kind = storeKind(store);
    const endpoint = storeEndpoint(store);
    const same = own.filter((c) => storeKind(c) === kind && storeEndpoint(c) === endpoint);
    const known = new Set(same.flatMap(storeSecrets));
    const names = storeSecrets(store).filter((n) => !known.has(n));
    const label = `${OBJECT_STORE_OVERRIDE_LABEL}=${OBJECT_STORE_OVERRIDE_ALLOWED}`;
    if (!same.length && !storeSecrets(store).length) {
      findings.push(
        `${path}: endpoint ${endpoint} is not one of cluster ${cluster.metadata.name}'s stores, and the override names no Secret: ` +
          `its requests would carry the pods' own credentials there (use one of the cluster's endpoints, or a Secret labelled ${label})`,
      );
      continue;
    }
    const unlabelled: string[] = [];
    for (const name of names) if (!secretAllowsOverride(await secret(name))) unlabelled.push(name);
    if (!unlabelled.length) continue;
    const where = same.length ? `Secret${unlabelled.length > 1 ? 's' : ''} ${unlabelled.join(', ')} not named by cluster ${cluster.metadata.name}'s stores`
      : `endpoint ${endpoint} is not one of cluster ${cluster.metadata.name}'s stores, and Secret${unlabelled.length > 1 ? 's' : ''} ${unlabelled.join(', ')}`;
    findings.push(`${path}: ${where} ${unlabelled.length > 1 ? 'are' : 'is'} not labelled ${label}`);
  }
  return findings;
}

/** What the webhook and the events say, by policy */
export function objectStoreOverrideMessage(findings: string[], policy: ObjectStoreOverridePolicy): string {
  const tail =
    policy === 'refuse'
      ? 'refused (OBJECT_STORE_OVERRIDES=refuse; README, "Write Access for Users")'
      : 'allowed for now: a later release refuses it (OBJECT_STORE_OVERRIDES=refuse does now; README, "Write Access for Users")';
  return `${findings.join('; ')}: ${tail}`;
}
