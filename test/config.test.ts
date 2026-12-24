import { describe, it, expect } from 'vitest';
import { parseEnvFile, isStringArray, validatePort, loadConfig } from '../src/config.js';

describe('parseEnvFile', () => {
  it('parses KEY=value lines, ignores comments and blanks', () => {
    expect(parseEnvFile('# c\nCORAL_MACHINE=desktop\n\nX=a=b\n'))
      .toEqual({ CORAL_MACHINE: 'desktop', X: 'a=b' });
  });
});

describe('isStringArray', () => {
  it('returns true for array of strings', () => {
    expect(isStringArray(['a', 'b', 'c'])).toBe(true);
  });
  it('returns false for array with non-strings', () => {
    expect(isStringArray(['a', 1, 'c'])).toBe(false);
  });
  it('returns false for non-array', () => {
    expect(isStringArray('not an array')).toBe(false);
    expect(isStringArray(123)).toBe(false);
    expect(isStringArray(null)).toBe(false);
  });
});

describe('validatePort', () => {
  it('accepts valid ports', () => {
    expect(() => validatePort(1)).not.toThrow();
    expect(() => validatePort(7370)).not.toThrow();
    expect(() => validatePort(65535)).not.toThrow();
  });
  it('rejects NaN', () => {
    expect(() => validatePort(NaN)).toThrow(/Invalid HTTP port/);
  });
  it('rejects ports out of range', () => {
    expect(() => validatePort(0)).toThrow(/Invalid HTTP port/);
    expect(() => validatePort(65536)).toThrow(/Invalid HTTP port/);
    expect(() => validatePort(-1)).toThrow(/Invalid HTTP port/);
  });
  it('rejects non-integers', () => {
    expect(() => validatePort(7370.5)).toThrow(/Invalid HTTP port/);
  });
});

describe('loadConfig', () => {
  it('loads config from repo .env file', () => {
    const cfg = loadConfig();
    expect(cfg.machine).toBeTruthy();
    expect(typeof cfg.machine).toBe('string');
    expect(cfg.brokerUrl).toBeTruthy();
    expect(typeof cfg.brokerUrl).toBe('string');
    expect(cfg.machine.length > 0).toBe(true);
  });

  it('parses CORAL_OMP_CMD into argv and provides omp defaults', () => {
    const prevCmd = process.env.CORAL_OMP_CMD;
    process.env.CORAL_OMP_CMD = 'C:\\omp\\omp.exe';
    try {
      const cfg = loadConfig();
      expect(cfg.ompCmd).toEqual(['C:\\omp\\omp.exe']);
      expect(cfg.ompModel === undefined || cfg.ompModel.length > 0).toBe(true);
      expect(typeof cfg.personaRuntimeTimeoutMs).toBe('number');
      expect(cfg.personaRuntimeTimeoutMs).toBeGreaterThan(0);
    } finally {
      if (prevCmd === undefined) delete process.env.CORAL_OMP_CMD;
      else process.env.CORAL_OMP_CMD = prevCmd;
    }
  });

  it('loads daemon-owned lifecycle deadlines from environment variables', () => {
    const names = [
      'CORAL_REQUEST_RECEIPT_TIMEOUT_MS',
      'CORAL_REQUEST_ACCEPTANCE_TIMEOUT_MS',
      'CORAL_SESSION_REQUEST_COMPLETION_TIMEOUT_MS',
      'CORAL_PERSONA_REQUEST_COMPLETION_TIMEOUT_MS',
      'CORAL_PERSONA_RUNTIME_TIMEOUT_MS',
    ] as const;
    const previous = names.map(name => process.env[name]);
    const values = ['11', '22', '33', '44', '55'];
    names.forEach((name, index) => { process.env[name] = values[index]; });
    try {
      expect(loadConfig()).toMatchObject({
        requestReceiptTimeoutMs: 11,
        requestAcceptanceTimeoutMs: 22,
        sessionRequestCompletionTimeoutMs: 33,
        personaRequestCompletionTimeoutMs: 44,
        personaRuntimeTimeoutMs: 55,
      });
    } finally {
      names.forEach((name, index) => {
        if (previous[index] === undefined) delete process.env[name];
        else process.env[name] = previous[index];
      });
    }
  });
});
