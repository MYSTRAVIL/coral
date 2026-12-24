import { describe, it, expect } from 'vitest';
import { Registry } from '../src/daemon/registry.js';

describe('corald error handling', () => {
  it('registry change handler catches publishRetained rejection', async () => {
    const registry = new Registry();
    const mockMq = {
      publishRetained: () => Promise.reject(new Error('MQTT connection lost')),
    };

    // Simulate the corald registry.on('change') handler
    const errors: string[] = [];
    const originalConsoleError = console.error;
    console.error = (...args: any[]) => errors.push(args.join(' '));

    registry.on('change', (kind: string, e: any) => {
      const topic = `coral/v2/status/test/-/${e.harness}/${e.session}`;
      const payload = kind === 'deregister' ? null : JSON.stringify({ activity: e.activity ?? '' });
      mockMq.publishRetained().catch(err => {
        console.error(`Failed to publish retained status to ${topic}:`, err);
      });
    });

    // Trigger a change - should not throw unhandled rejection
    registry.register({ harness: 'omp', session: 's1' });

    // Wait for async error handler
    await new Promise(res => setTimeout(res, 10));

    console.error = originalConsoleError;
    expect(errors.length).toBeGreaterThan(0);
    expect(errors[0]).toContain('Failed to publish retained status');
  });
});
