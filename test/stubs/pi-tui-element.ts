// Test stub for the host-provided `@oh-my-pi/pi-tui/element`, which only resolves inside the omp
// runtime. The vitest alias maps it here. omp's `jsx` builds a pi-tui node; this one returns the
// kind and props it was given, children included, for tests to compare.
export function jsx(kind: string, props: Record<string, unknown>): { kind: string; props: Record<string, unknown> } {
  return { kind, props };
}
