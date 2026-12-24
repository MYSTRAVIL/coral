import { describe, it, expect, beforeEach, afterEach } from 'vitest';
import { mkdtempSync, mkdirSync, writeFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { HermesProfiles, extractYamlDescription } from '../src/daemon/hermes-profiles.js';

describe('extractYamlDescription', () => {
  it('reads a plain scalar description', () => {
    expect(extractYamlDescription('description: Travel persona.\ndescription_auto: false\n'))
      .toBe('Travel persona.');
  });

  it('folds an indented continuation into one line', () => {
    const yaml =
      'description: Coral-style server operator for SSH-based administration,\n' +
      '  monitoring, deployments, and incident response.\n' +
      'description_auto: false\n';
    expect(extractYamlDescription(yaml))
      .toBe('Coral-style server operator for SSH-based administration, monitoring, deployments, and incident response.');
  });

  it('unwraps a single-quoted scalar and its escaped quotes', () => {
    expect(extractYamlDescription("description: 'Captain Hermes'' crew'\n")).toBe("Captain Hermes' crew");
  });

  it('returns undefined when absent or empty', () => {
    expect(extractYamlDescription('description_auto: false\n')).toBeUndefined();
    expect(extractYamlDescription('description:   \n')).toBeUndefined();
  });
});

describe('HermesProfiles.rescan', () => {
  let home: string;

  beforeEach(() => {
    home = mkdtempSync(join(tmpdir(), 'hermes-home-'));
  });
  afterEach(() => {
    rmSync(home, { recursive: true, force: true });
  });

  const profile = (name: string, desc?: string) => {
    const dir = join(home, 'profiles', name);
    mkdirSync(dir, { recursive: true });
    if (desc !== undefined) writeFileSync(join(dir, 'profile.yaml'), `description: ${desc}\ndescription_auto: false\n`);
    return dir;
  };

  it('always lists the default profile rooted at the home dir', () => {
    const entries = new HermesProfiles(home).rescan();
    expect(entries).toEqual([{ name: 'default', path: home, description: undefined }]);
  });

  it('reads default description from <home>/profile.yaml', () => {
    writeFileSync(join(home, 'profile.yaml'), 'description: Base Hermes assistant.\n');
    const entries = new HermesProfiles(home).rescan();
    expect(entries[0]).toEqual({ name: 'default', path: home, description: 'Base Hermes assistant.' });
  });

  it('lists named profiles sorted, with descriptions, after default', () => {
    profile('wayfinder', 'Travel persona.');
    profile('bastion', 'Server operator.');
    const entries = new HermesProfiles(home).rescan();
    expect(entries.map(e => e.name)).toEqual(['default', 'bastion', 'wayfinder']);
    expect(entries.find(e => e.name === 'bastion')?.description).toBe('Server operator.');
  });

  it('skips dot-directories such as .deleted tombstones', () => {
    profile('cook', 'Kitchen persona.');
    mkdirSync(join(home, 'profiles', '.deleted', 'old'), { recursive: true });
    const entries = new HermesProfiles(home).rescan();
    expect(entries.map(e => e.name)).toEqual(['default', 'cook']);
  });

  it('leaves description undefined when a profile has no profile.yaml', () => {
    profile('travel');
    const entries = new HermesProfiles(home).rescan();
    expect(entries.find(e => e.name === 'travel')?.description).toBeUndefined();
  });
});
