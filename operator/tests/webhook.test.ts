import { describe, it, expect, vi, Mock } from 'vitest';
import { createServer, request } from 'https';
import { connect } from 'tls';
import { X509Certificate } from 'crypto';
import { KubeConfig, V1Secret, V1ValidatingWebhookConfiguration } from '@kubernetes/client-node';
import { createWebhookCertificates, daysUntilExpiry, servingCertificateMatches } from '../src/utils/certificates';
import { review, webhookDnsNames, WebhookServer, WEBHOOK_SECRET } from '../src/utils/webhook';
import { createAdmissionValidator, AdmissionLookups, secretRefNames } from '../src/utils/admission';
import { AdmissionRequest } from '../src/utils/webhook';
import { makeCluster } from './helpers/factories';
import { FENCED_INSTANCES_ANNOTATION } from '../src/utils/fencing';

const names = webhookDnsNames('cnf-system');

describe('webhook certificates', () => {
  it('are accepted by a TLS client that trusts only the CA, for the Service names', async () => {
    const certs = createWebhookCertificates(names);
    expect(new X509Certificate(certs.caCert).ca).toBe(true);
    expect(new X509Certificate(certs.tlsCert).ca).toBe(false);
    expect(servingCertificateMatches(certs.tlsCert, certs.caCert, names)).toBe(true);
    expect(Math.round(daysUntilExpiry(certs.tlsCert)!)).toBe(365);
    const server = createServer({ cert: certs.tlsCert, key: certs.tlsKey }, (_req, res) => res.end('ok'));
    await new Promise<void>((r) => server.listen(0, '127.0.0.1', r));
    const port = (server.address() as { port: number }).port;
    const handshake = (servername: string, ca: string) =>
      new Promise<boolean>((resolve) => {
        const socket = connect({ host: '127.0.0.1', port, servername, ca }, () => {
          resolve(socket.authorized);
          socket.end();
        });
        socket.on('error', () => resolve(false));
      });
    try {
      expect(await handshake(names[0], certs.caCert)).toBe(true);
      expect(await handshake(names[1], certs.caCert)).toBe(true);
      expect(await handshake('other.cnf-system.svc', certs.caCert)).toBe(false);
      expect(await handshake(names[0], createWebhookCertificates(names).caCert)).toBe(false);
    } finally {
      server.close();
    }
  });

  it('renews the serving certificate with the same CA', () => {
    const first = createWebhookCertificates(names);
    const renewed = createWebhookCertificates(names, new Date(), { cert: first.caCert, key: first.caKey });
    expect(renewed.caCert).toBe(first.caCert);
    expect(renewed.tlsCert).not.toBe(first.tlsCert);
    expect(servingCertificateMatches(renewed.tlsCert, first.caCert, names)).toBe(true);
    expect(servingCertificateMatches(renewed.tlsCert, first.caCert, ['other.svc'])).toBe(false);
  });

  it('uses GeneralizedTime from 2050', () => {
    const certs = createWebhookCertificates(names, new Date('2049-12-01T00:00:00Z'));
    expect(new X509Certificate(certs.tlsCert).validTo).toMatch(/2050/);
  });
});

describe('webhook certificate Secret and caBundle', () => {
  function setup(secret?: V1Secret, config: V1ValidatingWebhookConfiguration | null = { webhooks: [{ name: 'w', clientConfig: {}, sideEffects: 'None', admissionReviewVersions: ['v1'] }] }) {
    const notFound = Object.assign(new Error('Not Found'), { code: 404 });
    const api: Record<string, Mock> = {
      readNamespacedSecret: secret ? vi.fn().mockResolvedValue(secret) : vi.fn().mockRejectedValue(notFound),
      createNamespacedSecret: vi.fn().mockResolvedValue({}),
      replaceNamespacedSecret: vi.fn().mockResolvedValue({}),
      readValidatingWebhookConfiguration: config ? vi.fn().mockResolvedValue(config) : vi.fn().mockRejectedValue(notFound),
      replaceValidatingWebhookConfiguration: vi.fn().mockResolvedValue({}),
    };
    const kubeConfig = new KubeConfig();
    vi.spyOn(kubeConfig, 'makeApiClient').mockReturnValue(new Proxy({}, { get: (_t, p: string) => api[p] }) as never);
    return { server: new WebhookServer(kubeConfig, 'cnf-system', async () => ({})), api };
  }
  const asSecret = (c: ReturnType<typeof createWebhookCertificates>): V1Secret => ({
    metadata: { name: WEBHOOK_SECRET, resourceVersion: '7' },
    data: {
      'ca.crt': Buffer.from(c.caCert).toString('base64'),
      'ca.key': Buffer.from(c.caKey).toString('base64'),
      'tls.crt': Buffer.from(c.tlsCert).toString('base64'),
      'tls.key': Buffer.from(c.tlsKey).toString('base64'),
    },
  });

  it('creates the Secret and fills in the caBundle', async () => {
    const s = setup();
    const certs = await s.server.ensureCertificates();
    const body = s.api.createNamespacedSecret.mock.calls[0][0].body as V1Secret;
    expect(body.metadata?.name).toBe(WEBHOOK_SECRET);
    expect(Buffer.from(body.data!['tls.crt'], 'base64').toString()).toBe(certs.tlsCert);
    const config = s.api.replaceValidatingWebhookConfiguration.mock.calls[0][0].body as V1ValidatingWebhookConfiguration;
    expect(config.webhooks![0].clientConfig.caBundle).toBe(Buffer.from(certs.caCert).toString('base64'));
  });

  it('keeps valid certificates, and renews a serving certificate close to expiry with the same CA', async () => {
    const certs = createWebhookCertificates(names);
    const bundle = Buffer.from(certs.caCert).toString('base64');
    const s = setup(asSecret(certs), { webhooks: [{ name: 'w', clientConfig: { caBundle: bundle }, sideEffects: 'None', admissionReviewVersions: ['v1'] }] });
    expect((await s.server.ensureCertificates()).tlsCert).toBe(certs.tlsCert);
    expect(s.api.replaceNamespacedSecret).not.toHaveBeenCalled();
    expect(s.api.replaceValidatingWebhookConfiguration).not.toHaveBeenCalled();

    const later = await s.server.ensureCertificates(new Date(Date.now() + 340 * 86_400_000));
    expect(later.caCert).toBe(certs.caCert);
    expect(later.tlsCert).not.toBe(certs.tlsCert);
    expect(s.api.replaceNamespacedSecret.mock.calls[0][0].body.metadata.resourceVersion).toBe('7');
  });

  it('uses the certificates another operator pod wrote at the same time', async () => {
    const theirs = createWebhookCertificates(names);
    const s = setup();
    s.api.readNamespacedSecret
      .mockRejectedValueOnce(Object.assign(new Error('Not Found'), { code: 404 }))
      .mockResolvedValueOnce(asSecret(theirs));
    s.api.createNamespacedSecret.mockRejectedValueOnce(Object.assign(new Error('AlreadyExists'), { code: 409 }));
    const certs = await s.server.ensureCertificates();
    expect(certs.tlsCert).toBe(theirs.tlsCert);
    expect(s.api.createNamespacedSecret).toHaveBeenCalledTimes(1);
    expect(s.api.replaceNamespacedSecret).not.toHaveBeenCalled();
    // other errors are not retried
    const failing = setup();
    failing.api.createNamespacedSecret.mockRejectedValue(Object.assign(new Error('Forbidden'), { code: 403 }));
    await expect(failing.server.ensureCertificates()).rejects.toThrow('Forbidden');
    expect(failing.api.createNamespacedSecret).toHaveBeenCalledTimes(1);
  });

  it('replaces certificates for other names, and works without the webhook configuration', async () => {
    const s = setup(asSecret(createWebhookCertificates(['old.svc'])), null);
    await s.server.ensureCertificates();
    expect(s.api.replaceNamespacedSecret).toHaveBeenCalled();
  });
});

const lookups = (objects: { clusters?: object[]; backups?: object[]; secrets?: Record<string, Record<string, string>> }): AdmissionLookups => ({
  cluster: async (_ns, name) => objects.clusters?.find((c) => (c as { metadata: { name: string } }).metadata.name === name) as never,
  backup: async (_ns, name) => objects.backups?.find((b) => (b as { metadata: { name: string } }).metadata.name === name) as never,
  secret: async (_ns, name) => (objects.secrets?.[name] ? { data: objects.secrets[name] } : undefined),
});

const req = (kind: string, object: object, operation: AdmissionRequest['operation'] = 'CREATE', oldObject?: object): AdmissionRequest => ({
  uid: 'u1',
  kind: { group: 'firebird.cloudnative-firebird.io', version: 'v1', kind },
  operation,
  namespace: 'default',
  object: object as Record<string, unknown>,
  oldObject: oldObject as Record<string, unknown>,
});

describe('admission checks', () => {
  const cluster = { ...makeCluster(), metadata: { name: 'db', namespace: 'default' } };
  const backup = (name: string, phase: string, type = 'logical', extra: object = {}) => ({
    metadata: { name },
    spec: { clusterName: 'db', type },
    status: { phase, backupFileName: phase === 'Completed' ? `${name}.fbk` : undefined, ...extra },
  });

  it('refuses the removed aws client (client: aws, clientImage), wherever an S3 configuration names it', async () => {
    const validate = createAdmissionValidator(lookups({ clusters: [cluster] }));
    const out = await validate(
      req('FirebirdBackup', { metadata: { name: 'b', namespace: 'default' }, spec: { clusterName: 'db', s3: { bucket: 'b', client: 'aws' } } }),
    );
    expect(out.denied).toMatch(/^spec.s3.client: the aws CLI \(client aws, clientImage\) was removed in v0.193.0/);
    const replicated = {
      ...cluster,
      spec: { ...cluster.spec, replication: { enabled: true, journalArchiveS3: { bucket: 'j', clientImage: 'x/aws:1' } }, backup: { enabled: true, s3: { bucket: 'b', client: 'aws' } } },
    };
    expect((await validate(req('FirebirdCluster', replicated))).denied).toMatch(/^spec.replication.journalArchiveS3.clientImage, spec.backup.s3.client: /);
    // the agent, named or not, is accepted
    for (const s3 of [{ bucket: 'b' }, { bucket: 'b', client: 'agent' }]) {
      const ok = await validate(req('FirebirdBackup', { metadata: { name: 'b', namespace: 'default' }, spec: { clusterName: 'db', s3 } }));
      expect(ok.denied).toBeUndefined();
    }
    // a change that keeps the stored spec as it was is not refused (only a create or a spec change is checked)
    const stored = { metadata: { name: 'b', namespace: 'default' }, spec: { clusterName: 'db', s3: { bucket: 'b', client: 'aws' } } };
    expect((await validate(req('FirebirdBackup', stored, 'UPDATE', stored))).denied).toBeUndefined();
  });

  it('refuses restores the operator would fail for good', async () => {
    const validate = createAdmissionValidator(
      lookups({ clusters: [cluster], backups: [backup('ok', 'Completed'), backup('bad', 'Failed'), backup('phys', 'Completed', 'physical')] }),
    );
    const restore = (spec: object) => ({ metadata: { name: 'r', namespace: 'default' }, spec: { clusterName: 'db', ...spec } });
    expect(await validate(req('FirebirdRestore', restore({ backupName: 'ok' })))).toEqual({});
    expect((await validate(req('FirebirdRestore', restore({ backupName: 'ok', targetDatabase: 'mydb.fdb' })))).denied).toMatch(/is the cluster database/);
    expect((await validate(req('FirebirdRestore', restore({ backupName: 'missing' })))).denied).toMatch(/FirebirdBackup missing not found/);
    expect((await validate(req('FirebirdRestore', restore({ backupName: 'bad' })))).denied).toBe('FirebirdBackup bad failed');
    expect((await validate(req('FirebirdRestore', restore({ backupName: 'ok', restoreType: 'physical' })))).denied).toMatch(/does not match the logical backup/);
    expect((await validate(req('FirebirdRestore', restore({ backupName: 'phys', pointInTime: { targetTime: '2026-01-01T00:00:00Z' } })))).denied).toMatch(
      /needs a journal archive/,
    );
  });

  it('refuses a new restore whose target already exists on the primary', async () => {
    const asked: string[] = [];
    const files = ['old.fdb'];
    const validate = createAdmissionValidator({
      ...lookups({ clusters: [cluster], backups: [backup('ok', 'Completed')] }),
      restoreTarget: async (_cluster, target) => {
        asked.push(target);
        return target === 'unknown.fdb' ? undefined : { pod: 'db-1', exists: files.includes(target) };
      },
    });
    const restore = (spec: object) => ({ metadata: { name: 'r', namespace: 'default' }, spec: { clusterName: 'db', backupName: 'ok', ...spec } });
    expect((await validate(req('FirebirdRestore', restore({ targetDatabase: 'old.fdb' })))).denied).toBe(
      'targetDatabase old.fdb already exists on db-1; restores never overwrite a database (choose another targetDatabase, or drop that database first)',
    );
    expect(await validate(req('FirebirdRestore', restore({ targetDatabase: 'new.fdb' })))).toEqual({});
    // no answer from the segment server: admitted, the operator checks again before the Job
    expect(await validate(req('FirebirdRestore', restore({ targetDatabase: 'unknown.fdb' })))).toEqual({});
    // an update (its own restore created the target) and other refusals do not ask
    const existing = restore({ targetDatabase: 'old.fdb' });
    expect(await validate(req('FirebirdRestore', { ...existing, spec: { ...existing.spec, s3: undefined } }, 'UPDATE', { ...existing, spec: { ...existing.spec, x: 1 } }))).toEqual({});
    expect((await validate(req('FirebirdRestore', restore({ targetDatabase: 'mydb.fdb' })))).denied).toMatch(/is the cluster database/);
    expect(asked).toEqual(['old.fdb', 'new.fdb', 'unknown.fdb']);
  });

  it('warns about what a restore waits for', async () => {
    const validate = createAdmissionValidator(lookups({ backups: [backup('running', 'Running')] }));
    const verdict = await validate(req('FirebirdRestore', { metadata: { name: 'r' }, spec: { clusterName: 'db', backupName: 'running' } }));
    expect(verdict.denied).toBeUndefined();
    expect(verdict.warnings).toEqual([
      'FirebirdCluster db does not exist (yet) in namespace default',
      'FirebirdBackup running has not completed yet: the restore waits for it',
    ]);
  });

  it('warns about annotation values the operator would ignore, when they are set or changed', async () => {
    const validate = createAdmissionValidator(lookups({}));
    const annotated = (annotations: Record<string, string>) => ({ ...cluster, metadata: { ...cluster.metadata, annotations } });
    const loop = 'firebird.cloudnative-firebird.io/reconciliationLoop';
    const disabled = 'firebird.cloudnative-firebird.io/reconciliationDisabled';
    const agent = 'firebird.cloudnative-firebird.io/agent';
    // an annotation-only update: admitted, with the warning
    const off = await validate(req('FirebirdCluster', annotated({ [loop]: 'off' }), 'UPDATE', cluster));
    expect(off.denied).toBeUndefined();
    expect(off.warnings).toEqual([`annotation ${loop}: "off" is ignored: only "disabled" pauses the reconciliation (kubectl firebird reconcile off)`]);
    expect((await validate(req('FirebirdCluster', annotated({ [disabled]: 'yes' }), 'UPDATE', cluster))).warnings).toEqual([
      `annotation ${disabled}: "yes" is ignored: only "true" pauses the reconciliation`,
    ]);
    expect((await validate(req('FirebirdCluster', annotated({ [agent]: 'go' }), 'UPDATE', cluster))).warnings?.[0]).toContain(`annotation ${agent}: "go" is ignored`);
    // the values it acts on, in any case and spacing, say nothing
    for (const value of [{ [loop]: ' Disabled ' }, { [loop]: 'enabled' }, { [disabled]: 'TRUE' }, { [disabled]: 'false' }, { [agent]: 'rust' }]) {
      expect((await validate(req('FirebirdCluster', annotated(value), 'UPDATE', cluster))).warnings ?? [], JSON.stringify(value)).toEqual([]);
    }
    // an unchanged value is not warned about again, on any later update
    const stored = annotated({ [loop]: 'off' });
    expect(await validate(req('FirebirdCluster', { ...stored, metadata: { ...stored.metadata, labels: { a: 'b' } } }, 'UPDATE', stored))).toEqual({});
    // the other kinds read reconciliationDisabled too
    const backup = { metadata: { name: 'b', namespace: 'default', annotations: { [disabled]: '1' } }, spec: { clusterName: 'db' } };
    const plain = { ...backup, metadata: { name: 'b', namespace: 'default' } };
    expect((await validate(req('FirebirdBackup', backup, 'UPDATE', plain))).warnings).toEqual([
      `annotation ${disabled}: "1" is ignored: only "true" pauses the reconciliation`,
    ]);
  });

  it('warns about asynchronous replication across several instances, on a create or a change of it', async () => {
    const validate = createAdmissionValidator(lookups({}));
    const db = (replication: object, instances = 3) => ({ ...cluster, spec: { ...cluster.spec, instances, replication } });
    const asyncDb = db({ enabled: true });
    const warned = (await validate(req('FirebirdCluster', asyncDb))).warnings ?? [];
    expect(warned).toEqual([expect.stringMatching(/^spec.replication: asynchronous replication across 3 instances: .* lost on failover; set replication.mode: sync/)]);
    // synchronous, a single instance, or no replication: nothing to say
    for (const quiet of [db({ enabled: true, mode: 'sync' }), db({ enabled: true }, 1), db({ enabled: false })]) {
      expect((await validate(req('FirebirdCluster', quiet))).warnings ?? []).toEqual([]);
    }
    // an update that leaves instances and replication alone is not warned again
    const relabelled = { ...asyncDb, spec: { ...asyncDb.spec, description: 'new' } };
    expect((await validate(req('FirebirdCluster', relabelled, 'UPDATE', asyncDb))).warnings ?? []).toEqual([]);
    expect((await validate(req('FirebirdCluster', db({ enabled: true }, 4), 'UPDATE', asyncDb))).warnings ?? []).toHaveLength(1);
  });

  it('refuses specs the operator rejects, and warns about missing Secrets and clone sources', async () => {
    const validate = createAdmissionValidator(lookups({ secrets: { su: { password: 'eA==' } } }));
    expect((await validate(req('FirebirdCluster', { ...cluster, spec: { ...cluster.spec, instances: 0 } }))).denied).toMatch(/instances/i);
    const verdict = await validate(
      req('FirebirdCluster', {
        ...cluster,
        spec: {
          ...cluster.spec,
          superuserSecret: { name: 'su' },
          backup: { s3: { bucket: 'b', secretRef: { name: 's3-creds' } } },
          bootstrap: { clone: { sourceCluster: 'prod', namespace: 'other' } },
        },
      }),
    );
    expect(verdict).toEqual({
      warnings: ['Secret s3-creds does not exist (yet) in namespace default', 'clone source FirebirdCluster prod does not exist in namespace other'],
    });
  });

  it('checks users\' password Secrets and their key', async () => {
    const validate = createAdmissionValidator(lookups({ clusters: [cluster], secrets: { pw: { other: 'eA==' } } }));
    const user = (secret: string) => ({ metadata: { name: 'app' }, spec: { clusterName: 'db', passwordSecret: { name: secret } } });
    expect((await validate(req('FirebirdUser', user('pw')))).warnings).toEqual(['Secret pw has no key "password"']);
    expect((await validate(req('FirebirdUser', user('none')))).warnings).toEqual(['Secret none does not exist (yet) in namespace default']);
    // a generated password: no Secret needed, but one of that name the user does not own is never written
    const generated = (secretName?: string) => ({
      metadata: { name: 'app' },
      spec: { clusterName: 'db', password: { mode: 'generate', ...(secretName ? { secretName } : {}) } },
    });
    expect((await validate(req('FirebirdUser', generated()))).warnings ?? []).toEqual([]);
    expect((await validate(req('FirebirdUser', generated('pw')))).warnings).toEqual([
      'Secret pw exists and is not owned by this FirebirdUser: no password is generated into it (set password.secretName)',
    ]);
    // both or neither: refused
    expect((await validate(req('FirebirdUser', { metadata: { name: 'app' }, spec: { clusterName: 'db' } }))).denied).toMatch(/passwordSecret.name or password/);
  });

  it('refuses volume snapshots and replica clusters around replicated declarative databases', async () => {
    const archive = { bucket: 'arch', prefix: 'src/', secretRef: { name: 's' } };
    const multi = {
      ...cluster,
      metadata: { name: 'multi', namespace: 'default' },
      spec: { ...cluster.spec, replication: { enabled: true, journalArchiveS3: archive } },
      status: { replicatedDatabases: ['sales.fdb'] },
    };
    const validate = createAdmissionValidator({ ...lookups({ clusters: [cluster, multi] }), clusters: async () => [cluster, multi] as never });
    const snapshot = (clusterName: string) => ({ metadata: { name: 'snap' }, spec: { clusterName, type: 'volumeSnapshot' } });
    expect((await validate(req('FirebirdBackup', snapshot('multi')))).denied).toMatch(/replicates declarative databases \(sales\.fdb\): a volume snapshot is refused/);
    expect((await validate(req('FirebirdBackup', snapshot('db')))).denied).toBeUndefined();
    const scheduled = { metadata: { name: 'nightly' }, spec: { clusterName: 'multi', type: 'volumeSnapshot', schedule: '0 2 * * *' } };
    expect((await validate(req('FirebirdScheduledBackup', scheduled))).denied).toMatch(/a volume snapshot is refused/);
    // the cluster itself becoming a replica cluster: refused while it replicates them
    const asReplica = { ...multi, spec: { ...multi.spec, replica: { enabled: true, journalS3: { bucket: 'other' } } }, status: undefined };
    expect((await validate(req('FirebirdCluster', asReplica, 'UPDATE', multi))).denied).toMatch(/cannot become a replica cluster/);
    // a new replica cluster following its archive (same bucket and prefix): refused; another archive is not
    const follower = (prefix: string) => ({
      ...cluster,
      metadata: { name: 'dr', namespace: 'default' },
      spec: {
        ...cluster.spec,
        instances: 1,
        replication: { enabled: true },
        bootstrap: { recovery: { sourcePath: 'nbackup-l0.nbk', s3: { bucket: 'arch', prefix: 'backups', secretRef: { name: 's' } } } },
        replica: { enabled: true, journalS3: { bucket: 'arch', prefix, secretRef: { name: 's' } } },
      },
    });
    expect((await validate(req('FirebirdCluster', follower('src')))).denied).toMatch(/replicates declarative databases \(sales\.fdb\) into the journal archive/);
    expect((await validate(req('FirebirdCluster', follower('elsewhere')))).denied).toBeUndefined();
  });

  it('accepts databases on replicated clusters, refuses them on replica clusters, and checks their specs', async () => {
    const replicated = { ...cluster, metadata: { name: 'repl', namespace: 'default' }, spec: { ...cluster.spec, replication: { enabled: true } } };
    const replica = {
      ...cluster,
      metadata: { name: 'dr', namespace: 'default' },
      spec: { ...cluster.spec, replication: { enabled: true }, replica: { enabled: true, journalS3: { bucket: 'arch', secretRef: { name: 's' } } } },
    };
    const validate = createAdmissionValidator(lookups({ clusters: [cluster, replicated, replica] }));
    const database = (spec: object) => ({ metadata: { name: 'sales' }, spec: { clusterName: 'db', ...spec } });
    expect(await validate(req('FirebirdDatabase', database({})))).toEqual({});
    expect(await validate(req('FirebirdDatabase', database({ clusterName: 'repl' })))).toEqual({});
    expect((await validate(req('FirebirdDatabase', database({ clusterName: 'dr' })))).denied).toMatch(/is a replica cluster/);
    expect((await validate(req('FirebirdDatabase', database({ databaseName: 'mydb.fdb' })))).denied).toMatch(/is the cluster database/);
    expect((await validate(req('FirebirdDatabase', database({ pageSize: 1000 })))).denied).toMatch(/pageSize/);
    expect((await validate(req('FirebirdDatabase', database({ clusterName: 'later' })))).warnings).toEqual([
      'FirebirdCluster later does not exist (yet) in namespace default',
    ]);
  });

  it('only checks updates that change the spec (the operator\'s own updates pass), and never deletions', async () => {
    const lookup = vi.fn();
    const validate = createAdmissionValidator({ cluster: lookup, backup: lookup, secret: lookup });
    const invalid = { ...cluster, spec: { ...cluster.spec, instances: 0 } };
    const withFinalizer = { ...invalid, metadata: { ...invalid.metadata, finalizers: ['x'] } };
    expect(await validate(req('FirebirdCluster', withFinalizer, 'UPDATE', invalid))).toEqual({});
    expect(await validate(req('FirebirdCluster', { ...invalid, metadata: { ...invalid.metadata, deletionTimestamp: 'now' } }, 'UPDATE', cluster))).toEqual({});
    expect(await validate(req('FirebirdCluster', invalid, 'DELETE'))).toEqual({});
    expect(lookup).not.toHaveBeenCalled();
    // the fencing annotation is checked when it changes
    const fenced = { ...cluster, metadata: { ...cluster.metadata, annotations: { [FENCED_INSTANCES_ANNOTATION]: '["other-0"]' } } };
    expect((await validate(req('FirebirdCluster', fenced, 'UPDATE', cluster))).denied).toMatch(/another cluster/);
  });

  it('finds secretRef names anywhere in a spec', () => {
    expect(secretRefNames({ a: { secretRef: { name: 'x' } }, b: [{ s3: { secretRef: { name: 'y' } } }], c: { secretRef: {} } })).toEqual(['x', 'y']);
  });
});

describe('AdmissionReview', () => {
  it('answers with the verdict, and admits the object when the check itself fails', async () => {
    const body = { apiVersion: 'admission.k8s.io/v1', kind: 'AdmissionReview', request: req('FirebirdRestore', {}) };
    expect(await review(body, async () => ({ denied: 'no', warnings: ['w'] }))).toEqual({
      apiVersion: 'admission.k8s.io/v1',
      kind: 'AdmissionReview',
      response: { uid: 'u1', allowed: false, status: { code: 422, reason: 'Invalid', message: 'no' }, warnings: ['w'] },
    });
    expect(await review(body, async () => ({}))).toMatchObject({ response: { uid: 'u1', allowed: true } });
    const failing = await review(body, async () => {
      throw new Error('API down');
    });
    expect(failing).toMatchObject({ response: { allowed: true, warnings: ['cloudnative-firebird could not check this object: API down'] } });
    await expect(review({}, async () => ({}))).rejects.toThrow();
  });

  it('is served over HTTPS at /validate', async () => {
    const certs = createWebhookCertificates(names);
    const secret: V1Secret = {
      metadata: { name: WEBHOOK_SECRET },
      data: Object.fromEntries(
        Object.entries({ 'ca.crt': certs.caCert, 'ca.key': certs.caKey, 'tls.crt': certs.tlsCert, 'tls.key': certs.tlsKey }).map(([k, v]) => [k, Buffer.from(v).toString('base64')]),
      ),
    };
    const kubeConfig = new KubeConfig();
    const api = {
      readNamespacedSecret: vi.fn().mockResolvedValue(secret),
      readValidatingWebhookConfiguration: vi.fn().mockRejectedValue(Object.assign(new Error('nf'), { code: 404 })),
    };
    vi.spyOn(kubeConfig, 'makeApiClient').mockReturnValue(api as never);
    const server = new WebhookServer(kubeConfig, 'cnf-system', async (r) => (r.kind.kind === 'FirebirdRestore' ? { denied: 'refused' } : {}), 0);
    await server.start();
    const port = ((server as unknown as { server: { address(): { port: number } } }).server.address()).port;
    const post = (path: string, payload: object) =>
      new Promise<{ status: number; body: string }>((resolve, reject) => {
        const r = request(
          { host: '127.0.0.1', port, path, method: 'POST', ca: certs.caCert, servername: names[0], headers: { 'Content-Type': 'application/json' } },
          (res) => {
            let body = '';
            res.on('data', (d) => (body += d));
            res.on('end', () => resolve({ status: res.statusCode!, body }));
          },
        );
        r.on('error', reject);
        r.end(JSON.stringify(payload));
      });
    try {
      const answer = await post('/validate', { request: req('FirebirdRestore', {}) });
      expect(answer.status).toBe(200);
      expect(JSON.parse(answer.body).response).toMatchObject({ uid: 'u1', allowed: false, status: { message: 'refused' } });
      expect((await post('/validate', { nothing: true })).status).toBe(400);
      expect((await post('/other', {})).status).toBe(404);
    } finally {
      server.stop();
    }
  });
});
