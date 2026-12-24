import { describe, it, expect } from 'vitest';
import {
  PROTOCOL_TOPIC_PREFIX,
  PROTOCOL_VERSION,
  dirTopic,
  eventTopic,
  formatAddress,
  msgTopic,
  parseAddress,
  presenceTopic,
  richTopic,
  statusTopic,
  topicSegment,
} from '../src/types.js';
import { topicMatches } from '../src/mqtt/client.js';

describe('parseAddress', () => {
  it('parses a code session (scope-first)', () => {
    expect(parseAddress('desktop/coral/omp/@ab12cd34')).toEqual(
      { machine: 'desktop', harness: 'omp', scope: 'coral', session: 'ab12cd34' });
  });
  it('rejects the retired Claude Code harness', () => {
    expect(() => parseAddress('desktop/website/claude')).toThrow(/harness/);
  });
  it('parses a project-less session', () => {
    expect(parseAddress('desktop/omp/@s1')).toEqual(
      { machine: 'desktop', harness: 'omp', session: 's1' });
  });
  it('parses a hermes profile persona (harness-first exception)', () => {
    expect(parseAddress('moriya/hermes/bastion')).toEqual(
      { machine: 'moriya', harness: 'hermes', scope: 'bastion' });
  });
  it('parses a hermes session', () => {
    expect(parseAddress('moriya/hermes/bastion/@sid')).toEqual(
      { machine: 'moriya', harness: 'hermes', scope: 'bastion', session: 'sid' });
  });
  it('parses a bare persona', () => {
    expect(parseAddress('moriya/hermes')).toEqual({ machine: 'moriya', harness: 'hermes' });
  });
  it('parses a service session', () => {
    expect(parseAddress('desktop/service/@fleet-viewer')).toEqual(
      { machine: 'desktop', harness: 'service', session: 'fleet-viewer' });
  });
  it('rejects unknown harness', () => {
    expect(() => parseAddress('m/xyz/@s')).toThrow(/harness/);
  });
  it('round-trips through formatAddress', () => {
    for (const s of ['a/coral/omp/@sess', 'a/omp/@s', 'a/hermes', 'a/hermes/bastion', 'a/hermes/bastion/@id', 'a/service/@fleet-viewer']) {
      expect(formatAddress(parseAddress(s))).toBe(s);
    }
  });
});

describe('protocol topics', () => {
  it('exports protocol version 2 and builds every topic from its prefix', () => {
    expect(PROTOCOL_VERSION).toBe(2);
    expect(PROTOCOL_TOPIC_PREFIX).toBe('coral/v2');
    expect(statusTopic('m', 'omp', 'proj', 's1')).toBe(`${PROTOCOL_TOPIC_PREFIX}/status/m/proj/omp/s1`);
    expect(statusTopic('m', 'omp', undefined, 's1')).toBe(`${PROTOCOL_TOPIC_PREFIX}/status/m/-/omp/s1`);
    expect(statusTopic('m', 'hermes', 'bastion', 'id')).toBe(`${PROTOCOL_TOPIC_PREFIX}/status/m/hermes/bastion/id`);
    expect(presenceTopic('m')).toBe(`${PROTOCOL_TOPIC_PREFIX}/presence/m`);
    expect(dirTopic('m', 'project', 'coral')).toBe(`${PROTOCOL_TOPIC_PREFIX}/dir/m/project/coral`);
    expect(msgTopic('m', 'p')).toBe(`${PROTOCOL_TOPIC_PREFIX}/msg/m/p`);
    expect(eventTopic('m', 'request1', 'p')).toBe(`${PROTOCOL_TOPIC_PREFIX}/event/m/request1/p`);
    expect(richTopic('m')).toBe(`${PROTOCOL_TOPIC_PREFIX}/rich/m`);
  });

  it('accepts only names that can be one topic level', () => {
    for (const ok of ['m', 'coral', 'fleet-viewer', 'C_tools.v2', 'a'.repeat(128), 'café', 'Größe', '日本語', 'a b', 'a🙂b']) {
      expect(topicSegment(ok)).toBe(true);
    }
    // Mosquitto rejects noncharacters and surrogates as malformed UTF-8 and drops the publisher.
    const malformed = ['r\uFFFF', 'r\uFDD0', 'r\uFDEF', 'r\u{1FFFE}', 'lone\uD800', 'lone\uDC00'];
    for (const bad of ['', 'c++', 'C#-tools', 'team#1', 'a/b', 'evil/#', 'nul\u0000', 'tab\t', 'del\u007f', 'c1\u0085', ...malformed, 'a'.repeat(129), undefined, null, 7]) {
      expect(topicSegment(bad)).toBe(false);
    }
  });

  it('refuses to build a topic from a name that is not one level', () => {
    expect(() => statusTopic('m', 'omp', 'c++', 's1')).toThrow(/topic segment/);
    expect(() => statusTopic('m', 'omp', 'proj', '')).toThrow(/topic segment/);
    expect(() => presenceTopic('a/b')).toThrow(/topic segment/);
    expect(() => dirTopic('m', 'project', 'C#-tools')).toThrow(/topic segment/);
    expect(() => msgTopic('team#1', 'p')).toThrow(/topic segment/);
    expect(() => msgTopic('m', 'evil/#')).toThrow(/topic segment/);
    expect(() => eventTopic('m', 'r+1', 'p')).toThrow(/topic segment/);
    expect(() => richTopic('')).toThrow(/topic segment/);
  });
});

describe('topicMatches', () => {
  it('exact match', () => {
    expect(topicMatches('coral/test/msg', 'coral/test/msg')).toBe(true);
  });
  it('mid-level wildcard +', () => {
    expect(topicMatches('coral/+/msg', 'coral/test/msg')).toBe(true);
  });
  it('tail wildcard #', () => {
    expect(topicMatches('coral/#', 'coral/test/msg')).toBe(true);
  });
  it('length mismatch', () => {
    expect(topicMatches('coral/test', 'coral/test/msg')).toBe(false);
  });
});
