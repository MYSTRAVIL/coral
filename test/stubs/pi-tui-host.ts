// Test stub for the host-provided `@oh-my-pi/pi-tui/host`, which only resolves inside the omp
// runtime. The vitest alias maps it here. omp's `nativeRendering` is true while Tern draws the
// session; here it is false until a test says otherwise.
export let nativeRendering: (() => boolean) | undefined = () => false;

// A boolean answers that, a function stands in for it (one that throws, say), and `undefined`
// removes the export, as on an omp without it.
export function setNativeRenderingForTest(next: boolean | (() => boolean) | undefined): void {
  nativeRendering = typeof next === 'boolean' ? () => next : next;
}
