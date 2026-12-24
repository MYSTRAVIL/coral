import { describe, it, expect } from 'vitest';
import { pathKey } from '../src/daemon/path-key.js';

describe('pathKey', () => {
  it('gives every Windows spelling of one folder the same key', () => {
    const key = pathKey('C:\\Users\\Me\\Projects\\coral', 'win32');
    for (const spelling of [
      'c:\\Users\\Me\\Projects\\coral',
      'c:\\users\\me\\projects\\CORAL',
      'C:/Users/Me/Projects/coral',
      'C:\\Users\\Me\\Projects\\coral\\',
      'c:/Users/Me/Projects/coral//',
      'C:\\Users\\Me\\Projects\\memory\\..\\coral',
    ]) expect(pathKey(spelling, 'win32'), spelling).toBe(key);
    expect(pathKey('C:\\Users\\Me\\Projects\\coral2', 'win32')).not.toBe(key);
  });

  it('keeps case apart on POSIX, where it names different folders', () => {
    expect(pathKey('/home/me/coral/', 'linux')).toBe(pathKey('/home/me/coral', 'linux'));
    expect(pathKey('/home/me/Coral', 'linux')).not.toBe(pathKey('/home/me/coral', 'linux'));
  });
});
