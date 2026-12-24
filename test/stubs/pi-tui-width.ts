// Test stub for the host-provided `@oh-my-pi/pi-tui/text/width`, which only resolves inside the
// omp runtime. The vitest alias maps it here so importing the coral omp hook resolves in tests.
// A plain hard wrap, unlike the host's word wrap. Like the host it counts an SGR escape as no
// width and never splits one, so a card row keeps its colors whole.
const SGR = /\x1b\[[0-9;]*m/y;

export function wrap(text: string, width: number): string[] {
  if (width <= 0) return [];
  const rows: string[] = [];
  for (const line of text.split('\n')) {
    let row = '';
    let cells = 0;
    for (let index = 0; index < line.length;) {
      SGR.lastIndex = index;
      const escape = SGR.exec(line);
      if (escape) {
        row += escape[0];
        index += escape[0].length;
        continue;
      }
      if (cells === width) {
        rows.push(row);
        row = '';
        cells = 0;
      }
      row += line[index];
      cells++;
      index++;
    }
    rows.push(row);
  }
  return rows;
}
