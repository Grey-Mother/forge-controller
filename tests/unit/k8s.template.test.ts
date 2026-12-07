import { loadJobTemplate } from '../../src/integrations/k8s/k8s.template';
import { mkdtempSync, writeFileSync } from 'fs';
import { tmpdir } from 'os';
import { join } from 'path';

function write(content: string): string {
  const path: string = join(mkdtempSync(join(tmpdir(), 'job-template-')), 'job.yaml');
  writeFileSync(path, content);

  return path;
}

describe('loadJobTemplate', function () {
  it('should load the repo template', function () {
    const template = loadJobTemplate(join(__dirname, '../../deploy/worker-job-template.yaml'));

    expect(template.kind).toBe('Job');
    expect(template.spec?.template.spec?.containers[0].name).toBe('worker');
  });

  it('should reject a manifest that is not a batch/v1 Job', function () {
    const path: string = write('apiVersion: v1\nkind: Pod\nspec: {}\n');

    expect(() => loadJobTemplate(path)).toThrow('must be a batch/v1 Job');
  });

  it('should reject a Job without a pod spec', function () {
    const path: string = write('apiVersion: batch/v1\nkind: Job\nspec: {}\n');

    expect(() => loadJobTemplate(path)).toThrow('has no spec.template.spec');
  });

  it('should fail on a missing file', function () {
    expect(() => loadJobTemplate('/nonexistent/job.yaml')).toThrow('Cannot read');
  });
});
